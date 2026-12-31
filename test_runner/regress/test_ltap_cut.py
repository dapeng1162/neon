"""A synchronous commit can be ahead of just one Pageserver."""

from __future__ import annotations

import os
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest
from fixtures.common_types import Lsn
from fixtures.log_helper import log
from fixtures.ltap_incremental import _checkpoint, _normalized, _timeline, _wal_history
from fixtures.ltap_scale_source import Source
from fixtures.neon_fixtures import tenant_get_shards
from fixtures.pageserver.utils import wait_for_last_record_lsn

if TYPE_CHECKING:
    from fixtures.neon_fixtures import NeonEnvBuilder

pytestmark = pytest.mark.skipif(os.getenv("LTAP_PHASE4") != "1", reason="LTAP read point")


def test_ltap_cut(neon_env_builder: NeonEnvBuilder) -> None:
    neon_env_builder.num_pageservers = 2
    neon_env_builder.safekeepers_enable_fsync = True
    env = neon_env_builder.init_start(
        initial_tenant_shard_count=2,
        initial_tenant_shard_stripe_size=1,
        initial_tenant_conf={"lsn_lease_length": "5m"},
    )
    primary = env.endpoints.create_start("main", config_lines=["fsync=on", "synchronous_commit=on"])
    source = Source(primary, "items")
    timeline = _timeline(env, "main")
    system = primary.safe_psql_scalar("SELECT system_identifier FROM pg_control_system()")
    primary.safe_psql("""
        CREATE TABLE items(id int, balance int, pad text) WITH (fillfactor=20);
        INSERT INTO items SELECT i,1000,repeat('x',1500) FROM generate_series(1,2) i
    """)
    shards = sorted(
        tenant_get_shards(env, env.initial_tenant), key=lambda pair: pair[0].shard_number
    )
    clients = [(s, p.http_client()) for s, p in shards]
    history, _ = _wal_history(env, system, timeline, source.placement())

    def barrier(lower: Lsn, *, pinned: int | None = None) -> int:
        details = [ps.timeline_detail(s, timeline, timeout=3) for s, ps in clients]
        ends = [Lsn(d["last_record_lsn"]) for d in details]
        current, durable = _wal_history(env, system, timeline, source.placement())
        assert history == current and timeline == _timeline(env, "main")
        log.info(
            "Before commit %s, lower %s, shard ends %s, durable %s",
            before_commit,
            lower,
            ends,
            Lsn(durable),
        )
        if min(ends) < lower:
            # Prove the slow shard lacks the commit itself, even if other
            # WAL arrived between COMMIT and the flush observation.
            assert ends[1] <= before_commit < lower <= ends[0]
            raise TimeoutError("shard behind acknowledged commit")
        cut = int(min(ends)) if pinned is None else pinned
        assert int(lower) <= cut <= min(durable, int(min(ends)))
        assert all(int(Lsn(d["applied_gc_cutoff_lsn"])) <= _normalized(cut) for d in details)
        return cut

    (fast, ready), (slow, paused) = clients
    with primary.cursor(autocommit=False) as writer:
        # For stripe size one, blocks 0 and 1 have opposite low hash bits
        # in key_to_shard_number for every relfilenode.
        writer.execute("""UPDATE items SET balance=balance+CASE id WHEN 1 THEN -100 ELSE 100 END
                          RETURNING (ctid::text::point)[0]::int""")
        assert sorted(writer.fetchall()) == [(0,), (1,)]
        writer.execute("SELECT pg_current_wal_insert_lsn()")
        before_commit = Lsn(writer.fetchall()[0][0])
        paused.configure_failpoints(("walreceiver-after-ingest", "pause"))
        try:
            writer.connection.commit()
            writer.execute("SELECT pg_current_wal_flush_lsn()")
            flush = Lsn(writer.fetchall()[0][0])
            wait_for_last_record_lsn(ready, fast, timeline, flush)
            with pytest.raises(TimeoutError, match="shard behind"):
                barrier(flush)
        finally:
            paused.configure_failpoints(("walreceiver-after-ingest", "off"))
    wait_for_last_record_lsn(paused, slow, timeline, flush)
    cut = barrier(flush)
    expires = min(
        datetime.fromisoformat(
            ps.timeline_lsn_lease(s, timeline, Lsn(cut), timeout=5)["valid_until"]
        )
        for s, ps in clients
    )
    assert datetime.now(UTC) < expires
    ep = env.endpoints.create_start("main", lsn=Lsn(cut))
    try:
        with ep.cursor(autocommit=False) as cur:
            cur.connection.set_session(isolation_level="REPEATABLE READ", readonly=True)
            _checkpoint(cur, cut)
            cur.execute("SELECT id,balance FROM items ORDER BY id")
            assert cur.fetchall() == [(1, 900), (2, 1100)]
            assert barrier(Lsn(cut), pinned=cut) == cut
            assert datetime.now(UTC) < expires
    finally:
        ep.stop_and_destroy()
