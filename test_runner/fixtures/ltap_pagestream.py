"""Bounded pagestream v3 client for two isolated, trust-only test Pageservers."""

from __future__ import annotations

import socket
from contextlib import contextmanager
from struct import pack, unpack
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator
    from typing import BinaryIO

    from fixtures.common_types import TenantId, TimelineId


def owner(rel: int, block: int) -> int:
    # libs/pageserver_api/src/shard.rs, only stripe size one and two owners.
    def mix(n: int) -> int:
        n = (n ^ (n >> 16)) * 0x85EBCA6B & 0xFFFFFFFF
        n = (n ^ (n >> 13)) * 0xC2B2AE35 & 0xFFFFFFFF
        return n ^ (n >> 16)

    a = mix(rel)
    return (a ^ (mix(block) + 0x9E3779B9 + (a << 6) + (a >> 2))) % 2


def _frame(data: bytes) -> bytes:
    return pack("!I", 4 + len(data)) + data


def _read(stream: BinaryIO) -> tuple[bytes, bytes]:
    header = stream.read(5)
    if len(header) != 5:
        raise EOFError("missing pagestream frame")
    tag, size = unpack("!cI", header)
    if not 4 <= size <= 512 * 1024:
        raise ValueError("invalid pagestream frame length")
    data = stream.read(size - 4)
    if len(data) != size - 4 or tag == b"E":
        raise ValueError(f"pagestream protocol error {data[:240]!r}")
    return tag, data


@contextmanager
def connect(port: int, tenant: TenantId, timeline: TimelineId, cut: int) -> Iterator[Pages]:
    with (
        socket.create_connection(("127.0.0.1", port), timeout=5) as sock,
        sock.makefile("rb") as stream,
    ):
        sock.sendall(_frame(pack("!I", 196608) + b"user\0ltap\0database\0postgres\0\0"))
        while True:
            tag, data = _read(stream)
            if tag == b"Z":
                break
            if tag not in (b"R", b"S", b"K", b"N") or (tag == b"R" and data != bytes(4)):
                raise ValueError("unexpected startup response")
        sock.sendall(b"Q" + _frame(f"pagestream_v3 {tenant} {timeline}\0".encode()))
        if _read(stream)[0] != b"W":
            raise ValueError("expected COPY BOTH")
        yield Pages(sock, stream, cut)


class Pages:
    def __init__(self, sock: socket.socket, stream: BinaryIO, cut: int):
        self.sock = sock
        self.stream = stream
        self.cut = cut
        self.serial = 0
        self.batch_size = 0
        self.fetched = 0

    def _batch(self, op: int, keys: list[bytes]) -> list[bytes]:
        requests = []
        for key in keys:
            self.serial += 1
            requests.append(pack("!BQQQ", op, self.serial, self.cut, self.cut) + key)
        self.sock.sendall(b"".join(b"d" + _frame(req) for req in requests))
        replies = []
        for req in requests:
            tag, body = _read(self.stream)
            success = 105 if op == 4 else op + 100
            if tag != b"d" or not body.startswith(bytes([success]) + req[1:]):
                raise ValueError(f"wrong pagestream response {body[:200]!r}")
            replies.append(body[len(req) :])
        return replies

    def size(self, db: int, rel: int) -> int:
        (body,) = self._batch(1, [pack("!IIIB", 1663, db, rel, 0)])
        return int(unpack("!I", body)[0])

    def clog(self, segment: int) -> bytes:
        (body,) = self._batch(4, [pack("!BI", 0, segment)])
        (pages,) = unpack("!I", body[:4])
        if not 1 <= pages <= 32 or len(body) != 4 + 8192 * pages:
            raise ValueError("invalid CLOG segment")
        return body[4:]

    def fetch(self, db: int, rel: int, blocks: list[int]) -> dict[int, bytes]:
        pages = {}
        for pos in range(0, len(blocks), 32):
            batch = blocks[pos : pos + 32]
            self.batch_size = max(self.batch_size, len(batch))
            keys = [pack("!IIIBI", 1663, db, rel, 0, b) for b in batch]
            for b, data in zip(batch, self._batch(2, keys), strict=True):
                if len(data) != 8192 or not any(data):
                    raise ValueError("short or uninitialized heap page")
                pages[b] = data
                self.fetched += 1
        return pages
