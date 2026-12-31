"""Publish a PG17 transaction whose row WAL and commit straddle an XID epoch."""

from __future__ import annotations

import os
from dataclasses import replace
from typing import TYPE_CHECKING

import pytest
from fixtures import ltap_source as incremental
from fixtures.log_helper import log
from fixtures.ltap_incremental import Publication, advance, register
from fixtures.ltap_mvcc import compare_at
from fixtures.ltap_open_reader import native_reader
from fixtures.utils import query_scalar, wait_until

if TYPE_CHECKING:
    from fixtures.ltap_open_catalog import Catalog
    from fixtures.ltap_publish import Publisher
    from fixtures.neon_fixtures import NeonEnvBuilder
    from psycopg2.extensions import cursor

pytestmark = pytest.mark.skipif(
    os.getenv("LTAP_WRAP") != "1" or os.getenv("LTAP_INCREMENTAL") != "1",
    reason="requires a disposable PG17 prefix with xid_wraparound",
)

target = incremental.target
WRAP = 1 << 32
BEFORE = WRAP - 8192
STEP = 100_000_000


def _approach_wrap(cur: cursor) -> None:
    """Let all databases freeze between jumps, including template0."""
    cur.execute("CREATE EXTENSION xid_wraparound")
    cur.execute("CREATE TABLE markers (id bigint)")

    def frozen() -> None:
        cur.execute("SELECT datname,age(datfrozenxid) FROM pg_database")
        ages = dict(cur.fetchall())
        assert "template0" in ages and all(0 <= age < 300_000_000 for age in ages.values()), ages
        log.info("All database freeze ages %s", ages)

    for batch, target_xid in enumerate(range(STEP, BEFORE + STEP, STEP), 1):
        until = min(target_xid, BEFORE)
        cur.execute("SELECT consume_xids_until(%s::xid8)", (str(until),))
        # Advance latestCompletedXid with an actual committed writer.
        xid = int(
            query_scalar(
                cur, "INSERT INTO markers VALUES (pg_current_xact_id()::text::bigint) RETURNING id"
            )
        )
        log.info("XID batch %s committed %s", batch, xid)
        assert until <= xid < WRAP - 1024
        if batch % 10 == 0 or until == BEFORE:
            wait_until(frozen, timeout=60, interval=0.5)
        # A full epoch would generate 16 GiB of pg_subtrans segments.
        # Checkpoint the warmup cluster while the oldest XID is still recent.
        if batch % 5 == 0 or until == BEFORE:
            cur.execute("CHECKPOINT")


def test_ltap_wrap(neon_env_builder: NeonEnvBuilder, target: tuple[Catalog, Publisher]) -> None:
    env = neon_env_builder.init_start(
        initial_tenant_conf={"lsn_lease_length": "5m", "lazy_slru_download": False}
    )
    primary = env.endpoints.create_start(
        "main",
        config_lines=[
            "fsync=on",
            "synchronous_commit=on",
            "max_prepared_transactions=16",
            "autovacuum=on",
            "autovacuum_naptime=1s",
            "autovacuum_vacuum_cost_delay=0",
        ],
    )
    catalog, unbound = target
    with primary.cursor() as cur, primary.cursor(autocommit=False) as slow:
        _approach_wrap(cur)
        cur.execute("CREATE EXTENSION pageinspect")
        cur.execute("""CREATE TABLE public.items (id integer PRIMARY KEY, value text NOT NULL)
            WITH (fillfactor=65,autovacuum_enabled=false);
            INSERT INTO public.items SELECT g,repeat('x',150) FROM generate_series(1,1500) g""")
        incremental._wait(env, primary)

        def recent_snapshot() -> None:
            xmin = int(query_scalar(cur, "SELECT pg_snapshot_xmin(pg_current_snapshot())::text"))
            assert BEFORE <= xmin < WRAP - 1024

        wait_until(recent_snapshot)
        reg = register(env, primary)
        assert BEFORE <= reg.oldest < WRAP - 1024
        writer = replace(unbound, source=reg.source)
        rows = [(i, "x" * 150) for i in range(1, 1501)]

        def check(*, committed: bool = False) -> Publication:
            incremental._wait(env, primary)
            result = advance(env, reg, replace(writer), verify=True)
            assert result and result.oracle == rows
            assert writer.load() == result.state
            probe = compare_at(env, result.state.lsn, rows)
            assert probe.anchor == result.state.anchor
            assert probe.statuses[int(low)] == int(committed)
            if probe.anchor > WRAP:
                assert probe.statuses[int(high) % WRAP] == 1
            log.info(
                "Static cut %s, anchor %s, changes %s",
                result.state.lsn,
                result.state.anchor,
                result.changes,
            )
            with native_reader(catalog) as read:
                assert read("fresh") == (result.state.snapshot_id, rows)
            return result

        slow.execute(
            "UPDATE items SET value='prior' WHERE id=1 RETURNING pg_current_xact_id()::text,ctid"
        )
        low, tid = slow.fetchall()[0]
        assert tid.startswith("(0,") and reg.oldest <= int(low) < WRAP - 1024
        cur.execute("SELECT pg_logical_emit_message(true,'test','flush prior epoch')")
        first = check()
        assert int(low) < first.state.anchor < WRAP - 1024
        assert first.state.pending == {low: [0]}
        assert first.changes["modified"] == first.changes["candidates"] == [0]

        cur.execute("SELECT consume_xids_until(%s::xid8)", (str(WRAP + 8192),))
        cur.execute(
            "UPDATE items SET value='next' WHERE id=1500 RETURNING pg_current_xact_id()::text,ctid"
        )
        high, new_tid = cur.fetchall()[0]
        block = int(new_tid.split(",")[0][1:])
        log.info("Overlapping writer XIDs %s and %s", low, high)
        assert WRAP < int(high) < 2 * WRAP and block >= reg.pages
        rows[-1] = (1500, "next")
        second = check()
        assert int(high) < second.state.anchor < 2 * WRAP
        assert second.state.pending == {low: [0]}
        assert second.changes["modified"] == [block]
        assert second.changes["candidates"] == [0, block]

        slow.connection.commit()
        rows[0] = (1, "prior")
        final = check(committed=True)
        assert final.state.anchor >= second.state.anchor and not final.state.pending
        assert first.state.lsn < second.state.lsn < final.state.lsn
        assert (
            len({first.state.snapshot_id, second.state.snapshot_id, final.state.snapshot_id}) == 3
        )
        assert final.changes["modified"] == [] and final.changes["candidates"] == [0]
