"""Differential visibility probe for immutable PG17 Static Compute images."""

from __future__ import annotations

import sys
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from fixtures.common_types import Lsn
from fixtures.log_helper import log
from fixtures.ltap_incremental import _checkpoint, _lease

if TYPE_CHECKING:
    from collections.abc import Callable

    from psycopg2.extensions import cursor

    from fixtures.neon_fixtures import NeonEnv

# PG17 htup_details.h, for fresh heaps only (no pre-9.3 lock encodings).
EXTERNAL = 0x0004
LOCK_ONLY = 0x0080
XMIN_INVALID = 0x0200
FROZEN = 0x0300
XMAX_INVALID = 0x0800
MULTI = 0x1000
HOT_UPDATED = 0x4000
HEAP_ONLY = 0x8000


def clog_status(xid: int, anchor: int, data: bytes) -> int:
    # A low word can only be interpreted in the known recent half epoch.
    age = (anchor - xid) % (1 << 32)
    if xid < 3 or not 0 < age < 1 << 31 or age > anchor:
        raise ValueError("ambiguous XID")
    if len(data) != 1:
        raise ValueError("missing transaction status")
    status = (data[0] >> (2 * (xid % 4))) & 3
    if status == 3:
        raise ValueError("unresolved subcommit")
    return status


@dataclass
class Probe:
    anchor: int
    statuses: dict[int, int] = field(default_factory=dict)
    observed: set[str] = field(default_factory=set)

    def committed(self, cur: cursor, xid: int) -> bool:
        if xid not in self.statuses:
            # clog.c packs four XIDs per byte. Each SLRU segment has 32 pages.
            segment, offset = divmod(xid // 4, 32 * 8192)
            cur.execute(
                "SELECT pg_read_binary_file(%s,%s,1,true)", (f"pg_xact/{segment:04X}", offset)
            )
            data = cur.fetchall()[0][0]
            self.statuses[xid] = clog_status(xid, self.anchor, bytes(data or b""))
        return self.statuses[xid] == 1

    def visible(self, cur: cursor, xmin: int, xmax: int, mask: int, mask2: int) -> bool:
        if mask2 & HOT_UPDATED:
            self.observed.add("hot")
        if mask2 & HEAP_ONLY:
            self.observed.add("heap-only")
        if mask & FROZEN == FROZEN:
            self.observed.add("frozen")
        elif mask & XMIN_INVALID or not self.committed(cur, xmin):
            return False
        if mask & XMAX_INVALID:
            return True
        if mask & LOCK_ONLY:
            if mask & MULTI:
                self.observed.add("multi-lock")
            return True
        if mask & MULTI:
            cur.execute("SELECT xid,mode FROM pg_get_multixact_members(%s::xid)", (str(xmax),))
            members = cur.fetchall()
            log.info("MultiXact %s members %s", xmax, members)
            (xmax,) = [int(xid) for xid, mode in members if mode in ("nokeyupd", "upd")]
            self.observed.add("multi-update")
        return not self.committed(cur, xmax)

    def read(self, cur: cursor) -> dict[str, tuple[int, str]]:
        # A tuple's t_ctid can point at its successor. Identify the physical
        # version by its own line pointer. Detoast only selected versions.
        pages = """
            FROM generate_series(0,pg_relation_size('public.items')/8192-1) blk,
                 LATERAL heap_page_items(get_raw_page('public.items',blk))
            WHERE lp_flags=1
        """
        cur.execute("SELECT blk,lp,t_xmin,t_xmax,t_infomask,t_infomask2 " + pages)
        tids = []
        for block, lp, xmin, xmax, mask, mask2 in cur.fetchall():
            if self.visible(cur, int(xmin), int(xmax), mask, mask2):
                if mask & EXTERNAL:
                    self.observed.add("external")
                tids.append(f"({block},{lp})")
        cur.execute(
            """SELECT format('(%%s,%%s)',blk,lp),
                      tuple_data_split('public.items'::regclass,t_data,t_infomask,
                                       t_infomask2,t_bits,true) """
            + pages
            + " AND format('(%%s,%%s)',blk,lp) = ANY(%s::text[])",
            (tids,),
        )
        result = {
            tid: (int.from_bytes(key, sys.byteorder, signed=True), bytes(text).decode())
            for tid, (key, text) in cur.fetchall()
        }
        assert set(result) == set(tids)
        return result


def compare_at(
    env: NeonEnv,
    cut: int,
    expected: list[tuple[int, str]],
    *,
    after_pin: Callable[[], None] | None = None,
    identity: tuple[int, ...] | None = None,
) -> Probe:
    until = _lease(env, cut, env.initial_timeline)
    assert until > datetime.now(UTC)
    ep = env.endpoints.create_start(
        "main", lsn=Lsn(cut), config_lines=["max_prepared_transactions=16"]
    )
    try:
        with ep.cursor(autocommit=False) as cur:
            cur.connection.set_session(isolation_level="REPEATABLE READ", readonly=True)
            probe = Probe(_checkpoint(cur, cut))
            if after_pin:
                after_pin()
            if identity:
                cur.execute(IDENTITY)
                assert cur.fetchone() == identity
            actual = probe.read(cur)
            log.info(
                "Static X=%s next=%s pg_xact=%s witnesses=%s visible=%s",
                Lsn(cut),
                probe.anchor,
                probe.statuses,
                sorted(probe.observed),
                len(actual),
            )
            cur.execute("SELECT ctid,id,value FROM public.items")
            native = {tid: (key, value) for tid, key, value in cur}
            assert actual == native
            assert sorted(actual.values()) == sorted(expected)
            assert until > datetime.now(UTC)
            return probe
    finally:
        ep.stop_and_destroy()


IDENTITY = """
    SELECT c.oid,c.relfilenode,c.reltoastrelid,a.atttypid
    FROM pg_class c JOIN pg_attribute a ON a.attrelid=c.oid
    WHERE c.oid='public.items'::regclass AND a.attname='value'
"""
