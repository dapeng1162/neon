"""Reversible PG17 heap blocks for the isolated two-column storage experiments."""

from __future__ import annotations

import hashlib
import io
import struct
import sys
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Iterator

BLOCK = 8192
FORMAT = b"ltap-pg17-le-8192-int4-text-v1"


def _items(page: bytes) -> Iterator[tuple[int, int, int]]:
    """Yield normal line pointers in physical byte order, including dead versions."""
    if sys.byteorder != "little" or len(page) != BLOCK:
        raise ValueError("unsupported page size or byte order")
    if page == bytes(BLOCK):
        return  # PageIsNew
    lower, upper, special, version = struct.unpack_from("<HHHH", page, 12)
    if not (24 <= lower <= upper <= special == BLOCK and version == BLOCK + 4) or lower % 4:
        raise ValueError("invalid heap page header")

    items = []
    for slot, (word,) in enumerate(struct.iter_unpack("<I", page[24:lower]), 1):
        start, flags, size = word & 0x7FFF, (word >> 15) & 3, word >> 17
        if flags != 1:
            if size:
                raise ValueError("unsupported line pointer with storage")
            continue
        if start % 8 or size < 29 or start + size > BLOCK:
            raise ValueError("invalid tuple range")
        items.append((start, start + size, slot))
    for start, end, slot in sorted(items):
        if start < upper:
            raise ValueError("overlapping tuples")
        upper = end
        mask2, mask, hoff = struct.unpack_from("<HHB", page, start + 18)
        # HEAP_HASVARWIDTH, no NULL bitmap, no legacy OID. Storage may
        # preserve HEAP_HASEXTERNAL bytes even though analytics cannot read them.
        if mask2 & 0x7FF != 2 or mask & 0xB != 2 or hoff != 24:
            raise ValueError("unsupported tuple layout")
        yield start, end, slot


def tuples(page: bytes) -> list[tuple[int, int, int, int, int, str]]:
    """Project only supported inline values. Visibility belongs to the caller."""
    result = []
    for start, end, _ in _items(page):
        xmin, xmax, mask2, mask, key = struct.unpack_from("<II10xHH2xi", page, start)
        raw = page[start + 28 : end]
        if mask & 4 or raw[0] == 1:
            raise ValueError("external text")
        if raw[0] & 1:
            size, header = raw[0] >> 1, 1
        elif len(raw) >= 4 and raw[0] & 3 == 0:
            size, header = int.from_bytes(raw[:4], "little") >> 2, 4
        else:
            raise ValueError("compressed or malformed text")
        if size != len(raw):
            raise ValueError("invalid varlena length")
        result.append((xmin, xmax, mask, mask2, key, raw[header:].decode("utf-8")))
    return result


def _schema() -> Any:
    import pyarrow as pa

    return pa.schema(
        [
            ("slot", pa.uint16()),
            ("residual", pa.binary()),
            ("tuple_header", pa.binary()),
            ("id", pa.int32()),
            ("value", pa.binary()),
        ]
    )


def _split(page: bytes) -> list[dict[str, Any]]:
    rows = []
    cursor = 0
    for start, end, slot in _items(page):
        rows.append(
            dict(
                slot=slot,
                residual=page[cursor:start],
                tuple_header=page[start : start + 24],
                id=struct.unpack_from("<i", page, start + 24)[0],
                value=page[start + 28 : end],
            )
        )
        cursor = end
    # Slot zero terminates the block, even on an empty page. Residual
    # bytes include the page header, line pointers, free space and padding.
    rows.append(dict(slot=0, residual=page[cursor:], tuple_header=None, id=None, value=None))
    return rows


def _address(source: str, block: int) -> dict[bytes, bytes]:
    if not source or not 0 <= block < 0xFFFFFFFF:
        raise ValueError("invalid heap address")
    return {b"format": FORMAT, b"source": source.encode(), b"block": str(block).encode()}


def encode(page: bytes, source: str, block: int) -> bytes:
    import pyarrow as pa
    import pyarrow.parquet as pq

    metadata = _address(source, block)
    metadata[b"sha256"] = hashlib.sha256(page).digest()
    table = pa.Table.from_pylist(_split(page), schema=_schema().with_metadata(metadata))
    out = io.BytesIO()
    pq.write_table(table, out, compression="zstd")
    return out.getvalue()


def decode(data: bytes, source: str, block: int) -> bytes:
    import pyarrow.parquet as pq

    try:
        table = pq.ParquetFile(io.BytesIO(data)).read()
        metadata = table.schema.metadata or {}
        if table.schema != _schema() or any(
            metadata.get(k) != v for k, v in _address(source, block).items()
        ):
            raise ValueError("wrong format or heap address")
        rows = table.to_pylist()
        buf = bytearray()
        for row in rows:
            buf.extend(row["residual"])
            if row["slot"] != 0:
                buf.extend(row["tuple_header"])
                buf.extend(struct.pack("<i", row["id"]))
                buf.extend(row["value"])
        page = bytes(buf)
        if metadata.get(b"sha256") != hashlib.sha256(page).digest() or _split(page) != rows:
            raise ValueError("invalid page digest or layout")
        return page
    except (OSError, TypeError, struct.error) as exc:
        raise ValueError("invalid physical group") from exc
