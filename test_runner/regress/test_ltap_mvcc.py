"""Check an independent tuple visibility rule at fixed points in a Neon timeline."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import pytest
from fixtures.common_types import Lsn
from fixtures.ltap_mvcc import IDENTITY, clog_status, compare_at
from fixtures.neon_fixtures import wait_for_last_flush_lsn

if TYPE_CHECKING:
    from fixtures.neon_fixtures import NeonEnvBuilder

pytestmark = pytest.mark.skipif(os.getenv("LTAP_PHASE4") != "1", reason="LTAP Static visibility")


def test_ltap_mvcc(neon_env_builder: NeonEnvBuilder) -> None:
    env = neon_env_builder.init_start(
        initial_tenant_conf={"lsn_lease_length": "5m", "lazy_slru_download": False}
    )
    primary = env.endpoints.create_start(
        "main",
        config_lines=["fsync=on", "synchronous_commit=on", "max_prepared_transactions=16"],
    )

    def cut() -> int:
        primary.safe_psql("SELECT pg_logical_emit_message(true,'test','visibility fence')")
        flush = Lsn(primary.safe_psql_scalar("SELECT pg_current_wal_flush_lsn()"))
        return int(
            wait_for_last_flush_lsn(
                env, primary, env.initial_tenant, env.initial_timeline, last_flush_lsn=flush
            )
        )

    rows = [(1, "lock"), (2, "old"), (3, "delete"), (4, "toast" * 4000)]
    with primary.cursor() as cur:
        cur.execute("CREATE EXTENSION pageinspect")
        cur.execute("""CREATE TABLE items (id int PRIMARY KEY,value text NOT NULL)
                       WITH (fillfactor=60,autovacuum_enabled=false)""")
        cur.execute("ALTER TABLE items ALTER COLUMN value SET STORAGE EXTERNAL")
        cur.executemany("INSERT INTO items VALUES (%s,%s)", rows)
        cur.execute("VACUUM FREEZE items")

    with (
        primary.cursor(autocommit=False) as first,
        primary.cursor(autocommit=False) as second,
        primary.cursor(autocommit=False) as parent,
        primary.cursor() as cur,
    ):
        for locker in first, second:
            locker.execute("SELECT id FROM items WHERE id IN (1,2) FOR KEY SHARE")
            assert sorted(locker.fetchall()) == [(1,), (2,)]
        parent.execute("INSERT INTO items VALUES (5,'parent') RETURNING xmin")
        top = int(parent.fetchall()[0][0])
        parent.execute("SAVEPOINT released")
        parent.execute("INSERT INTO items VALUES (6,'child') RETURNING xmin")
        child = int(parent.fetchall()[0][0])
        parent.execute("RELEASE SAVEPOINT released")
        parent.execute("SAVEPOINT discarded")
        parent.execute("INSERT INTO items VALUES (7,'discarded') RETURNING xmin")
        aborted = int(parent.fetchall()[0][0])
        parent.execute("ROLLBACK TO discarded")
        assert len({top, child, aborted}) == 3

        cur.execute("BEGIN")
        cur.execute("UPDATE items SET value='hot' WHERE id=2 RETURNING xmin")
        updater = int(cur.fetchall()[0][0])
        cur.execute("PREPARE TRANSACTION 'visible'")
        cur.execute("BEGIN")
        cur.execute("DELETE FROM items WHERE id=3 RETURNING xmax")
        deleter = int(cur.fetchall()[0][0])
        cur.execute("PREPARE TRANSACTION 'discard'")
        pending = cut()
        probe = compare_at(env, pending, rows)
        assert {
            "multi-lock",
            "multi-update",
            "hot",
            "heap-only",
            "frozen",
            "external",
        } <= probe.observed
        assert all(probe.statuses[x] == 0 for x in (top, child, updater, deleter))
        assert probe.statuses[aborted] == 2

        cur.execute("COMMIT PREPARED 'visible'")
        cur.execute("ROLLBACK PREPARED 'discard'")
        parent.connection.commit()
        rows[1] = (2, "hot")
        rows.extend([(5, "parent"), (6, "child")])
        resolved = cut()
        assert pending < resolved
        probe = compare_at(env, resolved, rows)
        assert "multi-update" in probe.observed
        assert all(probe.statuses[x] == 1 for x in (top, child, updater))
        assert all(probe.statuses[x] == 2 for x in (aborted, deleter))
        first.connection.rollback()
        second.connection.rollback()

    for data, error in [(b"", "missing transaction status"), (b"\xff", "unresolved subcommit")]:
        with pytest.raises(ValueError, match=error):
            clog_status(top, probe.anchor, data)
    with pytest.raises(ValueError, match="ambiguous XID"):
        clog_status(top, top + (1 << 31), b"\xff")

    def replace_heap() -> None:
        primary.safe_psql("""ALTER TABLE items RENAME TO archival;
                             CREATE TABLE items (id int PRIMARY KEY,value text NOT NULL);
                             INSERT INTO items VALUES (9,'new')""")

    old = primary.safe_psql(IDENTITY)[0]
    pinned = cut()
    compare_at(env, pinned, rows, after_pin=replace_heap, identity=old)
    new = primary.safe_psql(IDENTITY)[0]
    assert all(a != b for a, b in zip(old[:3], new[:3], strict=True))
    latest = cut()
    assert pinned < latest
    compare_at(env, latest, [(9, "new")], identity=new)
