"""Tests for the dedicated PG17 64-bit XID format."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from typing import TYPE_CHECKING

import pytest
from fixtures.common_types import Lsn, TimelineId
from fixtures.neon_fixtures import import_timeline_from_vanilla_postgres, wait_for_wal_insert_lsn
from fixtures.pg_version import PgVersion
from fixtures.utils import query_scalar, wait_until

if TYPE_CHECKING:
    from pathlib import Path

    from fixtures.neon_fixtures import Endpoint, NeonEnvBuilder, PgBin, VanillaPostgres
    from fixtures.port_distributor import PortDistributor


# Both the CLOG and CSNLOG segment numbers need more than 32 bits here.
FIRST_XID = 2**54 + 32768
WRITER = ["max_prepared_transactions=16", "wal_writer_delay=20", "shared_buffers=32MB"]
READER = [*WRITER, "hot_standby_feedback=on"]
READ = "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET LOCAL csn_read_safe=on"
VALUES = "SELECT array_agg(i ORDER BY i) FROM changes"


@pytest.fixture(autouse=True)
def require_csn(pg_bin: PgBin):
    if pg_bin.pg_version != PgVersion.V17:
        pytest.skip("CSNLOG requires PG17")
    header = pg_bin.pg_bin_path.parent / "include/postgresql/server/c.h"
    if not header.exists() or "#define NEON_XID64 " not in header.read_text():
        pytest.skip("requires a dedicated 64-bit XID build")


@pytest.fixture
def csn_env(
    neon_env_builder: NeonEnvBuilder,
    pg_bin: PgBin,
    test_output_dir: Path,
    vanilla_pg: VanillaPostgres,
):
    env = neon_env_builder.init_start(initial_tenant_conf={"lazy_slru_download": True})
    pg_bin.run_capture(["pg_resetwal", "-x", str(FIRST_XID), str(vanilla_pg.pgdatadir)])
    vanilla_pg.start()
    vanilla_pg.safe_psql("CREATE ROLE cloud_admin LOGIN SUPERUSER")
    timeline_id = TimelineId.generate()
    import_timeline_from_vanilla_postgres(
        test_output_dir, env, pg_bin, env.initial_tenant, timeline_id, "wide", vanilla_pg.connstr()
    )
    vanilla_pg.stop()
    primary = env.endpoints.create_start("wide", config_lines=WRITER)
    primary.safe_psql("CREATE TABLE changes (i int PRIMARY KEY)")
    return env, primary, timeline_id


def published(endpoint: Endpoint, target: Lsn) -> None:
    def check():
        value = Lsn(endpoint.safe_psql_scalar("SELECT pg_published_csn()", log_query=False))
        assert value >= target

    wait_until(check, timeout=30, interval=0.1)


def verify(endpoint: Endpoint, expected: list[int], xid: int, csn: Lsn):
    with endpoint.cursor() as cur:
        cur.execute(READ)
        assert Lsn(query_scalar(cur, "SELECT pg_snapshot_csn()")) >= csn
        assert query_scalar(cur, VALUES) == expected
        assert Lsn(query_scalar(cur, f"SELECT pg_xact_csn('{xid}')")) == csn
        cur.execute("COMMIT")


def test_csnlog_branch_and_recovery(csn_env):
    """Two live readers, a branch exactly at COMMIT and a fresh compute with a prepared XID."""
    env, primary, timeline = csn_env
    seed = primary.safe_psql_scalar("INSERT INTO changes VALUES (0) RETURNING xmin::text")
    seed_csn = Lsn(primary.safe_psql_scalar(f"SELECT pg_xact_csn('{seed}')"))
    published(primary, seed_csn)
    readers = [env.endpoints.new_replica_start(primary, config_lines=READER) for _ in range(2)]
    for reader in readers:
        published(reader, seed_csn)
    with primary.cursor() as tp, readers[0].cursor() as ap:
        ap.execute(READ)
        snapshot = Lsn(query_scalar(ap, "SELECT pg_snapshot_csn()"))
        assert query_scalar(ap, VALUES) == [0]
        tp.execute("BEGIN")
        xid = int(query_scalar(tp, "INSERT INTO changes VALUES (1) RETURNING xmin::text"))
        assert xid >= FIRST_XID
        tp.execute("SAVEPOINT keep")
        child = int(query_scalar(tp, "INSERT INTO changes VALUES (2) RETURNING xmin::text"))
        tp.execute("SAVEPOINT discard")
        aborted = int(query_scalar(tp, "INSERT INTO changes VALUES (3) RETURNING xmin::text"))
        tp.execute("ROLLBACK TO discard; COMMIT")
        end = Lsn(query_scalar(tp, f"SELECT pg_xact_csn('{xid}')"))
        assert snapshot < end
        assert xid < child < aborted
        assert Lsn(query_scalar(tp, f"SELECT pg_xact_csn('{child}')")) == end
        assert query_scalar(tp, f"SELECT pg_xact_csn('{aborted}')") is None
        assert query_scalar(tp, VALUES) == [0, 1, 2]
        for endpoint in [primary, *readers]:
            published(endpoint, end)
        assert query_scalar(ap, VALUES) == [0]
        assert Lsn(query_scalar(ap, "SELECT pg_snapshot_csn()")) == snapshot
        ap.execute("COMMIT")

        after = query_scalar(tp, "INSERT INTO changes VALUES (4) RETURNING xmin::text")
        after_end = Lsn(query_scalar(tp, f"SELECT pg_xact_csn('{after}')"))
        tp.execute("BEGIN")
        prepared = int(query_scalar(tp, "INSERT INTO changes VALUES (5) RETURNING xmin::text"))
        tp.execute("PREPARE TRANSACTION 'csn_2pc'")
        tp.execute("CHECKPOINT")
        for reader in readers:
            published(reader, after_end)
            verify(reader, [0, 1, 2, 4], child, end)
            assert reader.safe_psql_scalar(f"SELECT pg_xact_csn('{prepared}')") is None

    wait_for_wal_insert_lsn(env, primary, env.initial_tenant, timeline)
    env.create_branch("at_commit", ancestor_branch_name="wide", ancestor_start_lsn=end)
    branch = env.endpoints.create_start("at_commit", config_lines=WRITER)
    # The first write and checkpoint must not shadow an earlier page in the same segment.
    branch.safe_psql("SELECT pg_current_xact_id()")
    branch.safe_psql("CHECKPOINT")
    verify(branch, [0, 1, 2], xid, end)
    assert branch.safe_psql_scalar("SELECT count(*) FROM pg_prepared_xacts") == 0
    branch.stop_and_destroy()

    for reader in readers:
        reader.stop_and_destroy()
    primary.stop_and_destroy()
    restored = env.endpoints.create_start("wide", config_lines=WRITER)
    assert (
        int(restored.safe_psql_scalar("SELECT transaction::text FROM pg_prepared_xacts"))
        == prepared
    )
    verify(restored, [0, 1, 2, 4], child, end)
    restored.safe_psql("COMMIT PREPARED 'csn_2pc'")
    commit = Lsn(restored.safe_psql_scalar(f"SELECT pg_xact_csn('{prepared}')"))
    assert end < commit
    published(restored, commit)
    reader = env.endpoints.new_replica_start(restored, config_lines=READER)
    published(reader, commit)
    verify(reader, [0, 1, 2, 4, 5], prepared, commit)
    assert reader.safe_psql_scalar("SELECT pg_csn_hole_seconds()") == 0


def test_csnlog_lazy_segments(csn_env):
    """Concurrent readers download different pages of the same 64-bit historical segment."""
    env, primary, timeline = csn_env
    probes = []
    with primary.cursor() as cur:
        cur.execute("CREATE EXTENSION neon_test_utils")
        # Move away from catalog transactions touched during compute start.
        cur.execute("SELECT test_consume_xids(1048576)")
        for i in range(6):
            xid = int(query_scalar(cur, f"INSERT INTO changes VALUES ({i}) RETURNING xmin::text"))
            csn = query_scalar(cur, f"SELECT pg_xact_csn('{xid}')")
            assert csn is not None
            probes.append((xid, csn))
            cur.execute("SELECT test_consume_xids(1024)")
        cur.execute("SELECT test_consume_xids(1048576)")
        cur.execute("CHECKPOINT")
    wait_for_wal_insert_lsn(env, primary, env.initial_tenant, timeline)
    primary.stop_and_destroy(mode="fast")
    restored = env.endpoints.create_start("wide", config_lines=WRITER)
    data = restored.pg_data_dir_path()
    historical = []
    for kind, per_segment in [("pg_xact", 1048576), ("pg_csnlog", 32768)]:
        (segno,) = {xid // per_segment for xid, _ in probes}
        assert segno > 2**32
        path = data / kind / f"{segno:015X}"
        assert not path.exists(), path
        historical.append(path)

    ready = Barrier(len(probes), timeout=15)

    def read(probe):
        xid, expected = probe
        with restored.cursor() as cur:
            ready.wait()
            assert query_scalar(cur, f"SELECT pg_xact_csn('{xid}')") == expected

    with ThreadPoolExecutor(max_workers=len(probes)) as pool:
        list(pool.map(read, probes))
    for path in historical:
        assert path.stat().st_size == 8192 * 32
        assert not list(path.parent.glob("*.tmp.*"))
        assert not list(path.parent.glob("pgsql_tmp*"))
    verify(restored, list(range(len(probes))), probes[-1][0], Lsn(probes[-1][1]))


def test_csnlog_during_quorum_loss(csn_env):
    """A synchronous commit blocked on the SK must not stall another backend or AP."""
    env, primary, timeline = csn_env
    (sk,) = env.safekeepers
    with primary.cursor() as tp, primary.cursor() as slow, primary.cursor() as ap:
        first = query_scalar(tp, "INSERT INTO changes VALUES (0) RETURNING xmin::text")
        before = Lsn(query_scalar(tp, f"SELECT pg_xact_csn('{first}')"))
        published(primary, before)
        slow.execute("BEGIN")
        slow.execute("SET LOCAL synchronous_commit = on")
        first_pending = query_scalar(slow, "INSERT INTO changes VALUES (1) RETURNING xmin::text")
        pid = slow.connection.get_backend_pid()
        tp.execute("SET synchronous_commit = off")
        tp.execute("SET statement_timeout = '5s'")
        ap.execute("SET statement_timeout = '5s'")
        # Issue both writes while the page service can still catch up to
        # their WAL. A cache miss after losing the SK could otherwise wait
        # on PS_ReadIO and never get as far as the commit under test.
        tp.execute("BEGIN")
        second = query_scalar(tp, "INSERT INTO changes VALUES (2) RETURNING xmin::text")
        assert query_scalar(ap, VALUES) == [0]
        wait_for_wal_insert_lsn(env, primary, env.initial_tenant, timeline)
        with ThreadPoolExecutor(max_workers=2) as pool:
            sk.stop()
            waiting = pool.submit(slow.execute, "COMMIT")
            try:

                def in_sync_rep():
                    assert (
                        query_scalar(ap, f"SELECT wait_event FROM pg_stat_activity WHERE pid={pid}")
                        == "SyncRep"
                    )

                wait_until(in_sync_rep, timeout=10, interval=0.05)
                pool.submit(tp.execute, "COMMIT").result(timeout=5)
                later = Lsn(query_scalar(tp, f"SELECT pg_xact_csn('{second}')"))
                assert query_scalar(tp, VALUES) == [0, 2]
                assert query_scalar(tp, "SELECT pg_csn_hole_seconds()") > 0
                ap.execute(READ)
                assert query_scalar(ap, VALUES) == [0]
                cut = Lsn(query_scalar(ap, "SELECT pg_snapshot_csn()"))
                assert before <= cut < later
                assert not waiting.done()
                assert Lsn(query_scalar(tp, "SELECT pg_published_csn()")) < later
            finally:
                try:
                    sk.start()
                    waiting.result(timeout=30)
                finally:
                    if not waiting.done():
                        tp.execute(f"SELECT pg_cancel_backend({pid})")

        published(primary, later)
        assert Lsn(query_scalar(tp, f"SELECT pg_xact_csn('{first_pending}')")) < later
        assert query_scalar(tp, "SELECT pg_csn_hole_seconds()") == 0
        assert query_scalar(tp, VALUES) == [0, 1, 2]
        assert query_scalar(ap, VALUES) == [0]
        assert Lsn(query_scalar(ap, "SELECT pg_snapshot_csn()")) == cut
        ap.execute("COMMIT")
    wait_for_wal_insert_lsn(env, primary, env.initial_tenant, timeline)
    restored = env.endpoints.new_replica_start(primary, config_lines=READER)
    verify(restored, [0, 1, 2], int(second), later)


@pytest.mark.parametrize("remote", [False, True], ids=["local", "reload-empty"])
def test_csnlog_publication_mode(
    vanilla_pg: VanillaPostgres, port_distributor: PortDistributor, remote: bool
):
    """SIGHUP removing a configured SK must not turn local fsync into quorum durability."""
    vanilla_pg.configure(["shared_preload_libraries='neon,neon_rmgr'", "wal_writer_delay=20"])
    if remote:
        vanilla_pg.configure(
            [
                "neon.tenant_id='11111111111111111111111111111111'",
                "neon.timeline_id='22222222222222222222222222222222'",
                f"neon.safekeepers='127.0.0.1:{port_distributor.get_port()}'",
            ]
        )
    vanilla_pg.start()
    with vanilla_pg.cursor() as cur:
        if remote:
            assert query_scalar(cur, "SHOW neon.safekeepers")
            cur.execute("ALTER SYSTEM SET neon.safekeepers = ''")
            assert query_scalar(cur, "SELECT pg_reload_conf()")

            def empty_list():
                assert query_scalar(cur, "SHOW neon.safekeepers") == ""

            wait_until(empty_list, interval=0.05)
        cur.execute("SET synchronous_commit=off")
        cur.execute("CREATE TABLE marker(i int)")
        xid = query_scalar(cur, "INSERT INTO marker VALUES (1) RETURNING xmin::text")
        end = Lsn(query_scalar(cur, f"SELECT pg_xact_csn('{xid}')"))

        def flushed():
            assert Lsn(query_scalar(cur, "SELECT pg_current_wal_flush_lsn()")) >= end

        wait_until(flushed, interval=0.05)
        if remote:
            # Allow the WAL writer many publication cycles after the local flush.
            cur.execute("SELECT pg_sleep(1)")
            assert Lsn(query_scalar(cur, "SELECT pg_published_csn()")) < end
        else:

            def local_publication():
                assert Lsn(query_scalar(cur, "SELECT pg_published_csn()")) >= end

            wait_until(local_publication, interval=0.05)
