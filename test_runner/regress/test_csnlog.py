"""Tests for the dedicated PG17 64-bit XID format."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from threading import Barrier, Event
from time import perf_counter
from typing import TYPE_CHECKING

import pytest
from fixtures.auth_tokens import TokenScope
from fixtures.common_types import Lsn, TimelineId
from fixtures.log_helper import log
from fixtures.neon_fixtures import (
    StorageControllerApiException,
    import_timeline_from_vanilla_postgres,
    tenant_get_shards,
    wait_for_wal_insert_lsn,
)
from fixtures.pageserver.utils import wait_for_last_record_lsn
from fixtures.pg_version import PgVersion
from fixtures.utils import query_scalar, wait_until

if TYPE_CHECKING:
    from pathlib import Path

    from fixtures.neon_fixtures import Endpoint, NeonEnv, NeonEnvBuilder, PgBin, VanillaPostgres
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
    env = neon_env_builder.init_start(
        initial_tenant_conf={"lazy_slru_download": True, "lsn_lease_length": "60s"}
    )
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


def csn_request(env: NeonEnv, timeline: TimelineId, op: str, **payload):
    controller = env.storage_controller
    return controller.request(
        "POST",
        f"{controller.api}/v1/tenant/{env.initial_tenant}/timeline/{timeline}/csn_{op}",
        headers=controller.headers(TokenScope.PAGE_SERVER_API),
        json=payload,
        timeout=15,
    ).json()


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
    # The controller API transports XIDs as decimal strings, including
    # high-bit values and siblings split by a rollback to a savepoint.
    batch = csn_request(
        env,
        timeline,
        "lookup",
        csn=str(end),
        xids=[str(x) for x in (xid, child, aborted, prepared)],
    )
    assert batch["csns"] == [str(end), str(end), None, None]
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
    wait_for_wal_insert_lsn(env, restored, env.initial_tenant, timeline)
    batch = csn_request(env, timeline, "lookup", csn=str(commit), xids=[str(prepared), str(child)])
    assert batch["csns"] == [str(commit), str(end)]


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
    started = perf_counter()
    restored = env.endpoints.create_start("wide", config_lines=WRITER)
    startup_ms = (perf_counter() - started) * 1000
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
            start = perf_counter()
            assert query_scalar(cur, f"SELECT pg_xact_csn('{xid}')") == expected
            first = perf_counter()
            assert query_scalar(cur, f"SELECT pg_xact_csn('{xid}')") == expected
            return (first - start) * 1000, (perf_counter() - first) * 1000

    with ThreadPoolExecutor(max_workers=len(probes)) as pool:
        timings = list(pool.map(read, probes))
    # Six readers share the same segment. They race on the initial fetch, so
    # these are client-observed round trips, not six independent downloads.
    log.info(
        "CSN endpoint startup %.2f ms, concurrent first/repeat SQL (ms) %s",
        startup_ms,
        [(round(first, 3), round(repeat, 3)) for first, repeat in timings],
    )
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


def first_block_shard(ep: Endpoint, table: str, shards: int) -> int:
    """Mirror key_to_shard_number for an ordinary heap's block zero."""
    h = int(ep.safe_psql_scalar(f"SELECT pg_relation_filenode('{table}')"))
    h = ((h ^ (h >> 16)) * 0x85EBCA6B) & 0xFFFFFFFF
    h = ((h ^ (h >> 13)) * 0xC2B2AE35) & 0xFFFFFFFF
    h ^= h >> 16
    # hash_combine(h, murmurhash32(0))
    return ((h ^ (0x9E3779B9 + (h << 6) + (h >> 2))) & 0xFFFFFFFF) % shards


@pytest.mark.parametrize("shards", [None, 4], ids=["single", "sharded"])
def test_csn_snapshot(neon_env_builder: NeonEnvBuilder, shards: int | None):
    """A snapshot and every batch are bound to one leased, published COMMIT end."""
    neon_env_builder.num_pageservers = shards or 1
    env = neon_env_builder.init_start(
        initial_tenant_conf={"lsn_lease_length": "60s", "pitr_interval": "1h"},
        initial_tenant_shard_count=shards,
    )
    ep = env.endpoints.create_start("main", config_lines=WRITER)
    tenant, timeline = env.initial_tenant, env.initial_timeline
    ep.safe_psql("CREATE TABLE changes (i int PRIMARY KEY)")

    tables = ["changes"]
    locations = tenant_get_shards(env, tenant)
    assert len(locations) == (shards or 1)
    if shards:
        first_shard = first_block_shard(ep, "changes", shards)
        for index in range(32):
            table = f"companion_{index}"
            ep.safe_psql(f"CREATE TABLE {table}(i int PRIMARY KEY)")
            second_shard = first_block_shard(ep, table, shards)
            if second_shard != first_shard and second_shard != 0:
                tables.append(table)
                break
        assert len(tables) == 2

    def insert(i: int) -> tuple[str, Lsn]:
        with ep.cursor() as cur:
            cur.execute("BEGIN")
            xids = set()
            for table in tables:
                cur.execute(f"INSERT INTO {table} VALUES ({i}) RETURNING xmin::text, ctid::text")
                row = cur.fetchone()
                assert row is not None
                xid, tid = row
                assert tid.startswith("(0,")
                xids.add(xid)
            assert len(xids) == 1
            cur.execute("COMMIT")
        end = Lsn(ep.safe_psql_scalar(f"SELECT pg_xact_csn('{xid}')"))
        published(ep, end)
        return xid, end

    def request(op: str, **payload):
        return csn_request(env, timeline, op, **payload)

    def reject(code: int, **payload):
        with pytest.raises(StorageControllerApiException) as caught:
            request("lookup", **payload)
        assert caught.value.status_code == code

    first, earlier = insert(1)
    wait_for_wal_insert_lsn(env, ep, tenant, timeline)
    snap = request("snapshot", max_lsn=str(earlier))
    assert Lsn(snap["csn"]) == earlier
    assert earlier <= Lsn(snap["published_csn"])
    assert earlier <= Lsn(snap["readable_lsn"])
    assert datetime.fromisoformat(snap["lease"]["valid_until"]) > datetime.now(UTC)
    assert "csns" not in snap

    if shards:
        # Pause a single nonzero shard while shard zero continues to ingest
        # both the COMMIT and its subsequent publication announcement.
        zero, fast = next((sid, ps) for sid, ps in locations if sid.shard_number == 0)
        paused = next(ps for sid, ps in locations if sid.shard_number == second_shard)
        assert paused.id != fast.id
        slow = paused.http_client()
        slow.configure_failpoints(("walreceiver-after-ingest", "pause"))
        try:
            second, later = insert(2)
            wait_for_last_record_lsn(
                fast.http_client(),
                zero,
                timeline,
                Lsn(ep.safe_psql_scalar("SELECT pg_current_wal_insert_lsn()")),
            )
            snap = request("snapshot")
            assert earlier <= Lsn(snap["csn"]) <= Lsn(snap["readable_lsn"]) < later
            assert Lsn(snap["published_csn"]) >= later
            reject(409, csn=str(later), xids=[second])
        finally:
            slow.configure_failpoints(("walreceiver-after-ingest", "off"))
    else:
        second, later = insert(2)

    wait_for_wal_insert_lsn(env, ep, tenant, timeline)
    assert Lsn(request("snapshot")["csn"]) >= later
    # Eight bytes past an aligned COMMIT is too short for another record.
    between = str(earlier + 8)
    assert Lsn(request("snapshot", max_lsn=between)["csn"]) == earlier
    reject(409, csn=between, xids=[first])
    xids = [second, first, first, "0", str(2**64 - 1)]
    old = request("lookup", csn=str(earlier), xids=xids)
    new = request("lookup", csn=str(later), xids=xids)
    assert old["csns"] == [None, str(earlier), str(earlier), None, None]
    assert new["csns"] == [str(later), str(earlier), str(earlier), None, None]
    assert request("lookup", csn=str(later), xids=[first] * 1024)["csns"] == [str(earlier)] * 1024

    if shards:
        # Read the actual heap blocks on two different shards. A lookup of
        # CSNLOG alone only checks shard zero. Neither cut may tear the pair.
        for name, cut, expected in [("old", old, [1]), ("new", new, [1, 2])]:
            env.create_branch(name, ancestor_start_lsn=Lsn(cut["csn"]))
            with env.endpoints.create_start(name, config_lines=WRITER) as branch:
                with branch.cursor() as cur:
                    cur.execute(READ)
                    cur.execute(
                        f"SELECT (SELECT array_agg(i ORDER BY i) FROM changes), "
                        f"(SELECT array_agg(i ORDER BY i) FROM {tables[1]})"
                    )
                    assert cur.fetchone() == (expected, expected)
                    cur.execute("COMMIT")

    for bad in [[], [int(first)], ["-1"], [str(2**64)], [first] * 1025]:
        reject(400, csn=str(earlier), xids=bad)
    reject(400, csn=str(earlier + 1), xids=[first])
    reject(400, csn="FFFFFFFF/FFFFFFFF", xids=[first])
    reject(400, csn=str(earlier), xids=[first], ignored=True)
    reject(409, csn="FFFFFFFF/FFFFFFF8", xids=[first])


def test_csn_snapshot_gc(neon_env_builder: NeonEnvBuilder):
    """A live exact cut must survive compaction and a Pageserver reattach."""
    env = neon_env_builder.init_start(
        initial_tenant_conf={
            "pitr_interval": "0s",
            "compaction_period": "0s",
            "gc_period": "0s",
            "lsn_lease_length": "10s",
        }
    )
    tenant, timeline = env.initial_tenant, env.initial_timeline
    primary = env.endpoints.create_start("main", config_lines=WRITER)
    primary.safe_psql("CREATE TABLE changes(i int PRIMARY KEY)")
    xid = primary.safe_psql_scalar("INSERT INTO changes VALUES(0) RETURNING xmin::text")
    end = Lsn(primary.safe_psql_scalar(f"SELECT pg_xact_csn('{xid}')"))
    published(primary, end)
    wait_for_wal_insert_lsn(env, primary, tenant, timeline)
    snap = csn_request(env, timeline, "snapshot", max_lsn=str(end))
    assert Lsn(snap["csn"]) == end
    ps = env.pageserver
    client = ps.http_client()

    def flush():
        wait_for_wal_insert_lsn(env, primary, tenant, timeline)
        client.timeline_checkpoint(tenant, timeline, wait_until_uploaded=True)

    def lookup():
        result = csn_request(env, timeline, "lookup", csn=str(end), xids=[xid])
        assert result["csns"] == [str(end)]
        return datetime.fromisoformat(result["lease"]["valid_until"])

    def cutoff():
        return Lsn(client.timeline_detail(tenant, timeline)["applied_gc_cutoff_lsn"])

    stop = Event()

    def retain_cut():
        # A forced image layer alone can take longer than the 10s lease in
        # debug builds. Require continuous protection during both compactions.
        expires = datetime.fromisoformat(snap["lease"]["valid_until"])
        while not stop.wait(2):
            extended = lookup()
            assert datetime.now(UTC) < expires <= extended
            expires = extended
        return expires

    def advance_to_lease():
        # The first GC after attach waits one lease period.
        client.timeline_gc(tenant, timeline, 0)
        assert cutoff() == end

    def layer_names() -> set[str]:
        return {
            layer.layer_file_name
            for layer in client.layer_map_info(tenant, timeline).historic_layers
        }

    with ThreadPoolExecutor(max_workers=1) as pool:
        renewals = pool.submit(retain_cut)
        try:
            flush()
            primary.safe_psql("INSERT INTO changes SELECT generate_series(1, 20000)")
            flush()
            wait_until(advance_to_lease, timeout=30)
            client.timeline_compact(
                tenant,
                timeline,
                force_repartition=True,
                force_image_layer_creation=True,
                wait_until_uploaded=True,
            )
            # A successful request can be a no-op. Require a replacement
            # and read the CSNLOG at the protected cut on the new layers.
            old_layers = layer_names()
            client.timeline_compact(
                tenant, timeline, enhanced_gc_bottom_most_compaction=True, wait_until_uploaded=True
            )
            new_layers = layer_names()
            assert old_layers - new_layers and new_layers - old_layers
            assert cutoff() == end
            lookup()
            # Persist an index with the actual cutoff before losing the
            # in-memory lease table on restart.
            primary.safe_psql("DELETE FROM changes")
            flush()
            primary.stop_and_destroy()
        finally:
            stop.set()
            last_expiry = renewals.result()
    before = lookup()
    assert datetime.now(UTC) < last_expiry <= before
    ps.restart()
    assert datetime.now(UTC) < before
    assert cutoff() == end
    renewed = lookup()
    assert renewed >= before

    def expire_and_collect():
        assert datetime.now(UTC) > renewed
        client.timeline_gc(tenant, timeline, 0)
        assert cutoff() > end

    wait_until(expire_and_collect, timeout=30)
    with pytest.raises(StorageControllerApiException) as caught:
        lookup()
    assert caught.value.status_code == 409


def test_csn_stats(neon_env_builder: NeonEnvBuilder, base_dir: Path):
    """SQL retains exact integers while one exporter query yields numeric samples."""
    env = neon_env_builder.init_start()
    primary = env.endpoints.create_start("main", config_lines=[*WRITER, "csn_visibility=verify"])
    primary.safe_psql("CREATE TABLE changes(i int)")
    # Keep xmin below the committed row. A scan of only pre-xmin
    # versions takes the common fast path without a differential check.
    with primary.cursor() as active, primary.cursor() as cur:
        active.execute("BEGIN")
        active.execute("INSERT INTO changes VALUES (2)")
        xid = query_scalar(cur, "INSERT INTO changes VALUES (1) RETURNING xmin::text")
        end = Lsn(query_scalar(cur, f"SELECT pg_xact_csn('{xid}')"))
        published(primary, end)
        before = query_scalar(cur, "SELECT csn_visibility_checks_total FROM pg_csn_stats()")
        cur.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        assert query_scalar(cur, VALUES) == [1]
        cur.execute("COMMIT")
        active.execute("ROLLBACK")
        cur.execute("SELECT * FROM pg_catalog.pg_csn_stats()")
        assert cur.description is not None
        names = [col.name for col in cur.description]
        row = cur.fetchone()
        assert row is not None
        exact = dict(zip(names, row, strict=True))
        assert int(exact["xid64_current"]) >= int(xid)
        assert end <= Lsn(exact["csn_durable_lsn"]) <= Lsn(exact["csn_safe_lsn"])
        assert Lsn(exact["csn_safe_lsn"]) <= Lsn(exact["csn_max_published_lsn"])
        assert exact["csn_visibility_checks_total"] > before
        assert exact["csn_visibility_mismatch_total"] == 0
        cur.execute((base_dir / "compute/etc/sql_exporter/csn_stats.sql").read_text())
        assert cur.description is not None
        assert [col.name for col in cur.description] == names
        row = cur.fetchone()
        assert row is not None
        assert len(row) == 16 and all(float(value) >= 0 for value in row)
        assert cur.fetchone() is None


def test_csn_atomic_branch(neon_env_builder: NeonEnvBuilder):
    """A transaction spanning tables and shards is atomic at its exact COMMIT end."""
    neon_env_builder.num_pageservers = 4
    env = neon_env_builder.init_start(
        initial_tenant_conf={"lsn_lease_length": "60s", "pitr_interval": "1h"},
        initial_tenant_shard_count=4,
        initial_tenant_shard_stripe_size=1,
    )
    tenant, timeline = env.initial_tenant, env.initial_timeline
    assert len(tenant_get_shards(env, tenant)) == 4
    writer = env.endpoints.create_start("main", config_lines=WRITER)
    tables = ("csn_a", "csn_b")
    rows = 256
    payload = "repeat(md5(i::text), 32)"
    with writer.cursor() as tp:
        tp.execute("BEGIN")
        for table in tables:
            tp.execute(f"CREATE TABLE {table}(i int PRIMARY KEY, payload text)")
        schema = query_scalar(tp, "SELECT pg_current_xact_id()::text")
        tp.execute("COMMIT")
        before = Lsn(query_scalar(tp, f"SELECT pg_xact_csn('{schema}')"))

        # Keep the 1 KiB values inline to touch many one-page stripes in each heap.
        tp.execute("BEGIN")
        tree: list[str] = []
        for table in tables:
            if tree:
                tp.execute("SAVEPOINT child")
            tree.append(
                query_scalar(
                    tp,
                    f"INSERT INTO {table} SELECT i, {payload} FROM generate_series(1,{rows}) i "
                    "RETURNING xmin::text",
                )
            )
            assert query_scalar(
                tp, f"SELECT pg_relation_size('{table}') >= 16 * current_setting('block_size')::int"
            )
        tp.execute("COMMIT")
        parent, child = tree
        assert int(schema) < int(parent) < int(child)
        end = Lsn(query_scalar(tp, f"SELECT pg_xact_csn('{parent}')"))
        assert before < end == Lsn(query_scalar(tp, f"SELECT pg_xact_csn('{child}')"))

    published(writer, end)
    wait_for_wal_insert_lsn(env, writer, tenant, timeline)
    assert Lsn(csn_request(env, timeline, "snapshot", max_lsn=str(end))["csn"]) == end
    writer.stop_and_destroy(mode="fast")
    replacement = env.endpoints.create_start("main", config_lines=WRITER)
    assert replacement.show_timeline_id() == timeline
    published(replacement, end)
    with replacement.cursor() as tp:
        tp.execute("BEGIN")
        for table in tables:
            tp.execute(f"INSERT INTO {table} SELECT i, {payload} FROM (VALUES ({rows + 1})) t(i)")
        later = query_scalar(tp, "SELECT pg_current_xact_id()::text")
        tp.execute("COMMIT")
        after = Lsn(query_scalar(tp, f"SELECT pg_xact_csn('{later}')"))
        assert int(later) > int(child) and after > end
    published(replacement, after)
    wait_for_wal_insert_lsn(env, replacement, tenant, timeline)

    def check_rows(endpoint: Endpoint, cut: Lsn, count: int):
        with endpoint.cursor() as ap:
            ap.execute(READ)
            assert Lsn(query_scalar(ap, "SELECT pg_snapshot_csn()")) >= cut
            for table, xid in zip(tables, tree, strict=True):
                ap.execute(f"SELECT i, xmin::text, payload = {payload} FROM {table} ORDER BY i")
                assert ap.fetchall() == [
                    (i, xid if i <= rows else later, True) for i in range(1, count + 1)
                ]
            ap.execute("COMMIT")

    # Resolve both historical cuts after the new writer has advanced the same timeline.
    for name, cut, count, expected in (
        ("before_commit", before, 0, [None, None, None]),
        ("at_commit", end, rows, [str(end), str(end), None]),
        ("main", after, rows + 1, [str(end), str(end), str(after)]),
    ):
        snap = csn_request(env, timeline, "snapshot", max_lsn=str(cut))
        assert Lsn(snap["csn"]) == cut
        batch = csn_request(env, timeline, "lookup", csn=snap["csn"], xids=[schema, *tree, later])
        assert Lsn(batch["csn"]) == cut
        assert batch["csns"] == [str(before), *expected]
        if name == "main":
            check_rows(replacement, cut, count)
        else:
            env.create_branch(name, ancestor_branch_name="main", ancestor_start_lsn=cut)
            branch = env.endpoints.create_start(name, config_lines=WRITER)
            check_rows(branch, cut, count)
            branch.stop_and_destroy()


def test_csn_checkpoint_horizon(neon_env_builder: NeonEnvBuilder):
    """SQL and the historical API agree when a checkpoint advances inside a segment."""
    env = neon_env_builder.init_start(
        initial_tenant_conf={"pitr_interval": "1h", "lsn_lease_length": "60s"}
    )
    tenant, timeline = env.initial_tenant, env.initial_timeline
    cfg = [*WRITER, "autovacuum=off"]
    writer = env.endpoints.create_start("main", config_lines=cfg)
    checkpoint = "SELECT oldest_xid::text, oldest_xid_dbid FROM pg_control_checkpoint()"
    [(initial_xid, initial_db)] = writer.safe_psql(checkpoint)
    writer.safe_psql("CREATE DATABASE horizon_owner")
    writer.safe_psql("ALTER DATABASE template0 ALLOW_CONNECTIONS true")
    writer.safe_psql("CREATE TABLE frozen(i int)")
    old = writer.safe_psql_scalar("INSERT INTO frozen VALUES(1) RETURNING xmin::text")
    old_csn = writer.safe_psql_scalar(f"SELECT pg_xact_csn('{old}')")
    published(writer, Lsn(old_csn))
    # Advance every database beyond this XID without crossing a CSNLOG
    # or CLOG segment. This leaves the original slot physically readable.
    with writer.cursor() as cur:
        for _ in range(16):
            cur.execute("SELECT pg_current_xact_id()")
    # Make the new database own the minimum, so a stale oldestXidDB
    # in the pageserver's reconstructed checkpoint is observable.
    owner = writer.safe_psql_scalar("SELECT oid FROM pg_database WHERE datname = 'horizon_owner'")
    assert owner != initial_db
    writer.safe_psql("VACUUM (FREEZE, DISABLE_PAGE_SKIPPING)", dbname="horizon_owner")
    writer.safe_psql("SELECT pg_current_xact_id()")
    for (database,) in writer.safe_psql(
        "SELECT datname FROM pg_database WHERE datname <> 'horizon_owner'"
    ):
        writer.safe_psql("VACUUM (FREEZE, DISABLE_PAGE_SKIPPING)", dbname=database)
    writer.safe_psql("CHECKPOINT")
    [(oldest, oldest_db)] = writer.safe_psql(checkpoint)
    assert oldest_db == owner
    new = writer.safe_psql_scalar("INSERT INTO frozen VALUES(2) RETURNING xmin::text")
    assert int(initial_xid) <= int(old) < int(oldest) <= int(new)
    assert int(old) // 32768 == int(new) // 32768
    new_csn = writer.safe_psql_scalar(f"SELECT pg_xact_csn('{new}')")
    published(writer, Lsn(new_csn))
    wait_for_wal_insert_lsn(env, writer, tenant, timeline)

    def verify_horizon(endpoint: Endpoint):
        assert endpoint.safe_psql(checkpoint) == [(oldest, owner)]
        for cut, expected in ((old_csn, [old_csn, None]), (new_csn, [None, new_csn])):
            batch = csn_request(env, timeline, "lookup", csn=cut, xids=[old, new])
            assert batch["csn"] == cut and batch["csns"] == expected
        assert endpoint.safe_psql(f"SELECT pg_xact_csn('{old}'), pg_xact_csn('{new}')") == [
            (None, new_csn)
        ]
        assert endpoint.safe_psql("SELECT * FROM frozen ORDER BY i") == [(1,), (2,)]

    verify_horizon(writer)
    writer.stop_and_destroy(mode="fast")
    verify_horizon(env.endpoints.create_start("main", config_lines=cfg))


def test_csn_heap_rebase_branches(
    neon_env_builder: NeonEnvBuilder,
    pg_bin: PgBin,
    test_output_dir: Path,
    vanilla_pg: VanillaPostgres,
):
    """Branch on both sides of a real heap XID base change on block zero."""
    vanilla_pg.configure(["autovacuum=off"])
    vanilla_pg.start()
    vanilla_pg.safe_psql_many(
        [
            "CREATE TABLE changes(i int PRIMARY KEY)",
            "INSERT INTO changes VALUES (0)",
            "VACUUM FREEZE changes",
        ]
    )
    [(low, tid)] = vanilla_pg.safe_psql("SELECT xmin::text, ctid::text FROM changes")
    assert int(low) < 2**32 and tid == "(0,1)"
    vanilla_pg.stop()
    pg_bin.run_capture(["pg_resetwal", "-x", str(FIRST_XID), str(vanilla_pg.pgdatadir)])
    vanilla_pg.start()
    vanilla_pg.safe_psql("CREATE ROLE cloud_admin LOGIN SUPERUSER")
    env = neon_env_builder.init_start(
        initial_tenant_conf={"pitr_interval": "1h", "lsn_lease_length": "60s"}
    )
    tenant, timeline = env.initial_tenant, TimelineId.generate()
    import_timeline_from_vanilla_postgres(
        test_output_dir, env, pg_bin, tenant, timeline, "wide", vanilla_pg.connstr()
    )
    vanilla_pg.stop()
    cfg = [*WRITER, "autovacuum=off"]
    writer = env.endpoints.create_start("wide", config_lines=cfg)
    with writer.cursor() as cur:
        cur.execute("BEGIN")
        cur.execute("CREATE EXTENSION neon_test_utils")
        marker = int(query_scalar(cur, "SELECT pg_current_xact_id()::text"))
        cur.execute("COMMIT")
        before = Lsn(query_scalar(cur, f"SELECT pg_xact_csn('{marker}')"))

    def page_base(ep: Endpoint, cut: Lsn | None = None) -> int:
        # Bypass shared buffers. HeapPageXidData ends in the XID64HP1 magic.
        at = "NULL" if cut is None else f"'{cut}'"
        raw = ep.safe_psql_scalar(f"SELECT get_raw_page_at_lsn('changes','main',0,{at},NULL)")
        assert int.from_bytes(raw[-8:], "little") == 0x5849443634485031
        return int.from_bytes(raw[-16:-8], "little")

    def rebase(ep: Endpoint, value: int) -> tuple[int, Lsn]:
        [(xmin, ctid)] = ep.safe_psql(
            f"INSERT INTO changes VALUES ({value}) RETURNING xmin::text, ctid::text"
        )
        xid = int(xmin)
        assert xid >= FIRST_XID and ctid == "(0,2)"
        end = Lsn(ep.safe_psql_scalar(f"SELECT pg_xact_csn('{xid}')"))
        published(ep, end)
        wait_for_wal_insert_lsn(env, ep, tenant, ep.show_timeline_id())
        # The only preexisting tuple was frozen. The first normal offset is 3.
        assert page_base(ep, end) == xid - 3
        return xid, end

    parent, after = rebase(writer, 1)
    assert FIRST_XID <= marker < parent and before < after
    assert page_base(writer, before) == 0
    writer.stop_and_destroy(mode="fast")
    old_id = env.create_branch(
        "before_shift", ancestor_branch_name="wide", ancestor_start_lsn=before
    )
    env.create_branch("after_shift", ancestor_branch_name="wide", ancestor_start_lsn=after)
    old = env.endpoints.create_start("before_shift", config_lines=cfg)
    verify(old, [0], marker, before)
    assert page_base(old) == 0
    assert old.safe_psql("SELECT xmin::text, ctid::text FROM changes") == [(low, tid)]
    # Give the old branch a distinct XID range before its first heap write.
    old.safe_psql("SELECT test_consume_xids(2048)")
    child, fork_end = rebase(old, 2)
    assert child > parent and fork_end > before
    old.stop_and_destroy(mode="fast")

    for cut, expected in ((before, None), (after, str(after))):
        batch = csn_request(
            env, timeline, "lookup", csn=str(cut), xids=[str(marker), str(parent), str(child)]
        )
        assert batch["csns"] == [str(before), expected, None]
    branch = csn_request(env, old_id, "lookup", csn=str(fork_end), xids=[str(marker), str(child)])
    assert branch["csns"] == [str(before), str(fork_end)]

    # New endpoints must reconstruct the correct base and tuple on each timeline.
    for name, value, xid, end in (
        ("before_shift", 2, child, fork_end),
        ("after_shift", 1, parent, after),
        ("wide", 1, parent, after),
    ):
        restored = env.endpoints.create_start(name, config_lines=cfg)
        verify(restored, [0, value], xid, end)
        assert page_base(restored) == xid - 3
        assert restored.safe_psql("SELECT xmin::text, ctid::text FROM changes WHERE i <> 0") == [
            (str(xid), "(0,2)")
        ]
        restored.stop_and_destroy(mode="fast")
