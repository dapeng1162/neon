"""Observe execution and error cleanup in the deferred PG17 replica provider."""

from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from typing import TYPE_CHECKING

import psycopg2
import pytest
from fixtures.common_types import Lsn
from fixtures.ltap import RC, catch_up
from fixtures.ltap_cache import configure, engine_trace, instance_trace, trace
from fixtures.ltap_guard import REPORT, compare_notices
from fixtures.ltap_rc import require_replica
from fixtures.ltap_reports import _native, _report
from fixtures.ltap_shared import replicas, shared_trace, warmup
from fixtures.utils import query_scalar, wait_until

if TYPE_CHECKING:
    from collections.abc import Iterator
    from concurrent.futures import Future

    from fixtures.ltap import Rows
    from fixtures.neon_fixtures import NeonEnv
    from psycopg2.extensions import cursor

pytestmark = pytest.mark.skipif(os.getenv("LTAP_PHASE4") != "1", reason="Private PG17 replica")
MODE = "duck_delta"
CONFLICTS = "SELECT confl_lock FROM pg_stat_database_conflicts WHERE datname=current_database()"
RESERVATION = "SELECT size FROM pg_shmem_allocations WHERE name='LTAP shared Arrow'"


def _expected(changes: dict[int, int]) -> Rows:
    sums = [0] * 32
    for i in range(1, 65537):
        sums[i % 32] += changes.get(i, i % 97)
    return [(bucket, total * sum(range(1, 33))) for bucket, total in enumerate(sums)]


def _execute(
    reader: cursor, rows: Rows, action: str, *, replayed_change: bool = True
) -> dict[str, int]:
    engine = _report(reader, rows, MODE, action)
    assert engine["fact_rows"] == 65536 and engine["weight_rows"] == 1024
    _, stats = trace(reader, MODE)
    assert stats["groups"] == engine["fact_batches"] > 1
    if action == "build":
        assert stats["refreshed"] == stats["groups"]
    elif action in ("refresh", "pending_refresh"):
        assert 0 < stats["refreshed"] < stats["groups"]
        assert (stats["events"] > 0) == replayed_change
    else:
        assert action == "hit" and stats["refreshed"] == stats["events"] == 0
    instance = instance_trace(reader)
    assert instance["kept"] == instance["reused"] == instance["idle_bytes"] == 0
    shared = shared_trace(reader)
    if action != "hit":
        assert shared["saved"] == 1
    return shared


def _slots(monitor: cursor, *owners: tuple[int, int]) -> None:
    monitor.execute(
        """SELECT objid,pid FROM pg_locks WHERE locktype='advisory'
           AND database=0 AND classid=%s AND objsubid=3
           AND granted AND mode='ExclusiveLock' ORDER BY objid""",
        (0x4C544150,),
    )
    assert monitor.fetchall() == list(owners)


@contextmanager
def _after_scan(monitor: cursor) -> Iterator[None]:
    monitor.execute("SELECT pg_advisory_lock(331102)")
    try:
        yield
    finally:
        assert query_scalar(monitor, "SELECT pg_advisory_unlock(331102)")


def _block(pool: ThreadPoolExecutor, monitor: cursor, reader: cursor) -> Future[None]:
    configure(reader, MODE)
    reader.execute("SET ltap.pause_after_scan=on")
    reader.execute("SET ROLE analyst")
    reader.connection.notices.clear()
    pid = reader.connection.get_backend_pid()
    task = pool.submit(reader.execute, REPORT)

    def waiting() -> None:
        assert monitor.connection.get_backend_pid() in query_scalar(
            monitor, f"SELECT pg_blocking_pids({pid})"
        )

    wait_until(waiting, interval=0.05)
    return task


def _interrupted(reader: cursor, rows: Rows) -> None:
    compare_notices(reader.connection.notices, rows)
    assert engine_trace(reader, MODE)["join_rows"] == len(rows)
    assert not shared_trace(reader)  # post-scan barrier precedes completion
    reader.execute("RESET ROLE")
    reader.execute("RESET ltap.pause_after_scan")


def test_ltap_replica_limits(neon_simple_env: NeonEnv) -> None:
    _, replica = replicas(neon_simple_env, verify=True)
    with (
        replica.cursor() as monitor,
        replica.cursor() as first,
        replica.cursor() as second,
        replica.cursor(user="analyst") as spare,
        ThreadPoolExecutor(max_workers=2) as pool,
    ):
        rows = _expected({})
        size = query_scalar(monitor, RESERVATION)
        assert 0 < size - 8 * 297984 <= 1024
        configure(spare, MODE)
        _execute(spare, rows, "build")
        pid, other = first.connection.get_backend_pid(), second.connection.get_backend_pid()
        with _after_scan(monitor):
            canceled = _block(pool, monitor, first)
            survivor = _block(pool, monitor, second)
            _slots(monitor, (0, pid), (1, other))
            _native(spare, rows)
            assert [n.partition(":")[2].strip() for n in spare.connection.notices] == [
                "LTAP native fallback: no available slot"
            ]
            assert query_scalar(monitor, f"SELECT pg_cancel_backend({pid})")
            with pytest.raises(psycopg2.errors.QueryCanceled, match="user request"):
                canceled.result(timeout=10)
            _interrupted(first, rows)
            _slots(monitor, (1, other))
            _execute(spare, rows, "hit")
        survivor.result(timeout=10)
        assert second.fetchall() == rows
        compare_notices(second.connection.notices, rows)
        assert engine_trace(second, MODE)["join_rows"] == len(rows)
        assert trace(second, MODE)[0] == "hit"
        _slots(monitor)

        first.execute("SET duckdb.max_memory='1MB'")
        first.execute("SET ROLE analyst")
        first.connection.notices.clear()
        with pytest.raises(psycopg2.Error, match="(?i)LTAP DuckDB failed: .*out of memory"):
            first.execute(REPORT)
        compare_notices(first.connection.notices, rows)
        _slots(monitor)
        first.execute("RESET ROLE")
        first.execute("RESET duckdb.max_memory")
        first.execute("SET duckdb.threads=1")
        first.execute("SET ltap.pause_after_submit=on")
        first.execute("SET statement_timeout='2s'")
        first.execute("SET ROLE analyst")
        first.connection.notices.clear()
        with pytest.raises(psycopg2.errors.QueryCanceled, match="statement timeout"):
            first.execute(REPORT)
        compare_notices(first.connection.notices, rows)
        assert any("LTAP interrupted DuckDB after submit" in n for n in first.connection.notices)
        _slots(monitor)

        # DuckDB has no spill directory. Exercise the independent PG limit
        # on a native sort and prove that the very same plan needs disk.
        first.execute("RESET ROLE")
        first.execute("RESET ltap.pause_after_submit")
        first.execute("RESET duckdb.threads")
        first.execute("SET statement_timeout='60s'")
        first.execute("SET max_parallel_workers_per_gather=0")
        first.execute("SET work_mem='64kB'")
        first.execute("SET temp_file_limit=0")
        first.execute("SET ROLE analyst")
        sort = "EXPLAIN (ANALYZE, FORMAT JSON) SELECT id FROM fact ORDER BY amount,id"
        with pytest.raises(psycopg2.errors.ConfigurationLimitExceeded, match="temp_file_limit"):
            first.execute(sort)
        first.execute("RESET ROLE")
        first.execute("SET temp_file_limit='8MB'")
        first.execute("SET ROLE analyst")
        plan = query_scalar(first, sort)[0]["Plan"]
        assert plan["Node Type"] == "Sort" and plan["Sort Space Type"] == "Disk"
        assert plan["Actual Rows"] == 65536
        first.execute("RESET work_mem")
        _execute(first, rows, "hit")
        assert first.connection.get_backend_pid() == pid
        assert query_scalar(monitor, RESERVATION) == size
        _slots(monitor)


def test_ltap_replica_conflict(neon_simple_env: NeonEnv) -> None:
    primary, replica = replicas(neon_simple_env, verify=True)
    replica.stop().config(["max_standby_streaming_delay=1s"]).start()
    warmup(primary, replica)
    with (
        primary.cursor() as writer,
        replica.cursor() as monitor,
        replica.cursor() as reader,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        assert query_scalar(monitor, "SHOW max_standby_streaming_delay") == "1s"
        before = query_scalar(monitor, CONFLICTS)
        pid = reader.connection.get_backend_pid()
        rows = _expected({})
        with _after_scan(monitor):
            task = _block(pool, monitor, reader)
            _slots(monitor, (0, pid))
            writer.execute("ALTER TABLE fact RENAME COLUMN amount TO interim")
            with pytest.raises(
                psycopg2.errors.SerializationFailure, match="conflict with recovery"
            ) as exc:
                task.result(timeout=15)
            assert exc.value.pgcode == "40001"
            assert exc.value.diag.message_detail == "User was holding a relation lock for too long."
        _interrupted(reader, rows)
        _slots(monitor)
        reader.execute("SELECT pg_stat_force_next_flush()")
        catch_up(writer, monitor)
        assert query_scalar(monitor, CONFLICTS) == before + 1
        reader.execute("SET ROLE analyst")
        with pytest.raises(psycopg2.errors.UndefinedColumn, match="amount"):
            reader.execute(REPORT)
        writer.execute("ALTER TABLE fact RENAME COLUMN interim TO amount")
        catch_up(writer, monitor)
        assert _execute(reader, rows, "build")["evicted"] == 1
        assert reader.connection.get_backend_pid() == pid
        _slots(monitor)


def test_ltap_replica_transition(neon_simple_env: NeonEnv) -> None:
    env = neon_simple_env
    primary, replica = replicas(env, verify=True)
    changed = _expected({1: 77})
    with (
        primary.cursor() as writer,
        replica.cursor() as monitor,
        replica.cursor(user="analyst") as reader,
    ):
        boot = query_scalar(monitor, "SELECT pg_postmaster_start_time()")
        configure(reader, MODE)
        original = _expected({})
        _execute(reader, original, "build")

        def paused() -> None:
            assert query_scalar(monitor, "SELECT pg_get_wal_replay_pause_state()") == "paused"

        reader.execute(RC)
        try:
            monitor.execute("SELECT pg_wal_replay_pause()")
            writer.execute("SELECT pg_logical_emit_message(false,'ltap','pause',true)")
            wait_until(paused, interval=0.05)
            writer.execute("UPDATE fact SET amount=77 WHERE id=1")
            flushed = Lsn(query_scalar(writer, "SELECT pg_current_wal_flush_lsn()"))
            _execute(reader, original, "hit")
            paused()
            assert Lsn(query_scalar(monitor, "SELECT pg_last_wal_replay_lsn()")) < flushed
        finally:
            monitor.execute("SELECT pg_wal_replay_resume()")
        assert catch_up(writer, monitor) > flushed
        _execute(reader, changed, "refresh")
        reader.execute("COMMIT")

    replica.stop(mode="immediate").start()
    warmup(primary, replica)
    with replica.cursor() as monitor, replica.cursor(user="analyst") as reader:
        assert query_scalar(monitor, "SELECT pg_postmaster_start_time()") > boot
        configure(reader, MODE)
        assert _execute(reader, changed, "build")["generation"] == 0
        pid = reader.connection.get_backend_pid()
        assert primary.show_timeline_id() == env.initial_timeline
        primary.stop(
            mode="immediate", sks_wait_walreceiver_gone=(env.safekeepers, env.initial_timeline)
        )
        assert not primary.is_running()
        _execute(reader, changed, "hit")
        replacement = env.endpoints.create_start(
            "main",
            endpoint_id="replacement",
            config_lines=[
                "shared_buffers=256MB",
                "synchronous_commit=on",
                "neon.max_file_cache_size=0",
                "neon.file_cache_size_limit=0",
            ],
        )
        assert replacement.endpoint_id != primary.endpoint_id
        assert replacement.pg_port != primary.pg_port
        with replacement.cursor() as writer, replacement.cursor() as held:
            writer.execute("""SELECT inet_server_port(), pg_is_in_recovery(),
                current_setting('neon.tenant_id'), current_setting('neon.timeline_id')""")
            assert writer.fetchall() == [
                (replacement.pg_port, False, str(env.initial_tenant), str(env.initial_timeline))
            ]
            assert query_scalar(writer, "SELECT amount FROM fact WHERE id=1") == 77
            # The replacement can reserve a new range of XIDs. Keep a known
            # transaction open so the first check requires a pending refresh.
            held.execute("BEGIN")
            held.execute("INSERT INTO warmup VALUES (0)")
            writer.execute("UPDATE fact SET amount=83 WHERE id=2")
            catch_up(writer, monitor)
            require_replica(monitor, replica, 256 << 20)
            after = _expected({1: 77, 2: 83})
            _execute(reader, after, "pending_refresh")
            held.execute("ROLLBACK")
            # The gap in assigned XIDs across primaries can survive many
            # ordinary commits. Replay a new running-xacts record explicitly.
            writer.execute("CHECKPOINT")
            catch_up(writer, monitor)
            assert query_scalar(
                monitor,
                "SELECT pg_snapshot_xmin(s) = pg_snapshot_xmax(s) FROM pg_current_snapshot() s",
            )
            _execute(reader, after, "refresh", replayed_change=False)
            _execute(reader, after, "hit")
            assert reader.connection.get_backend_pid() == pid
            _slots(monitor)
