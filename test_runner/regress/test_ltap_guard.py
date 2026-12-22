"""Check the opt-in PG17 planner and executor adapter against replica-local PG."""

from __future__ import annotations

import os
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import TYPE_CHECKING

import psycopg2
import pytest
from fixtures.ltap import RC, REPLAY_MARKER, Rows, catch_up, compare_rows
from fixtures.ltap_guard import REPORT, SETTINGS, compare_notices, replica_settings, schema
from fixtures.ltap_rc import require_replica, table_scans
from fixtures.utils import USE_LFC, query_scalar, wait_until

if TYPE_CHECKING:
    from fixtures.neon_fixtures import Endpoint, NeonEnv
    from psycopg2.extensions import cursor

pytestmark = pytest.mark.skipif(
    os.getenv("LTAP_GUARD") != "1", reason="requires the separate LTAP guard installation"
)

OLD = [(-1, 8), (1, 30), (2, 28)]


def _setup(env: NeonEnv) -> tuple[Endpoint, Endpoint]:
    assert USE_LFC
    primary = env.endpoints.create_start("main", config_lines=SETTINGS)
    primary.safe_psql_many(
        [
            "CREATE EXTENSION pg_duckdb",
            "CREATE ROLE analyst LOGIN IN ROLE ltap_analytics",
            "CREATE ROLE regular LOGIN",
            "CREATE ROLE limited LOGIN IN ROLE ltap_analytics",
            *schema(),
            "INSERT INTO fact VALUES (1,1,2),(2,1,3),(3,2,7),(4,-1,4)",
            "INSERT INTO weights VALUES (1,2),(1,4),(2,4),(-1,2)",
            "GRANT SELECT ON fact, weights TO analyst, regular",
            "GRANT SELECT(bucket) ON fact TO limited",
            "GRANT SELECT ON weights TO limited",
            "CREATE VIEW fact_view AS SELECT * FROM fact",
            "GRANT SELECT ON fact_view TO analyst",
        ]
    )
    replica = env.endpoints.new_replica_start(primary, config_lines=replica_settings(env))
    with primary.cursor() as writer, replica.cursor() as monitor:
        catch_up(writer, monitor)
        require_replica(monitor, replica, 1024 * 1024)
        assert query_scalar(monitor, "SHOW neon.compute_mode") == "replica"
        assert query_scalar(monitor, "SHOW server_version_num") == "170005"
        assert query_scalar(monitor, "SHOW ltap.slots") == "1"
    return primary, replica


def _enable(cur: cursor) -> None:
    cur.execute("SET statement_timeout='30s'")
    cur.execute("SET duckdb.log_pg_explain=on")


def _run(cur: cursor, expected: Rows, sql: str = REPORT, *, fast: bool = True) -> list[str]:
    cur.connection.notices.clear()
    cur.execute(sql)
    compare_rows(cur.fetchall(), expected, ordered=True)
    scans = table_scans(cur)
    if not sql.startswith("FETCH"):
        assert sum("LTAP bound report" in n for n in cur.connection.notices) == int(fast)
    if fast:
        assert all("IN PROCESS THREAD" in scan for scan in scans), scans
        assert len(scans) == 2, cur.connection.notices
        assert all(any(f"FROM public.{name}" in n for n in scans) for name in ("fact", "weights"))
    else:
        assert not scans
    return cur.connection.notices.copy()


def test_ltap_guard_report(neon_simple_env: NeonEnv) -> None:
    primary, replica = _setup(neon_simple_env)
    with primary.cursor() as admin, replica.cursor() as observer:
        point = catch_up(admin, observer)
    static = neon_simple_env.endpoints.create_start(
        "main", lsn=point, config_lines=replica_settings(neon_simple_env)
    )
    with static.cursor(user="analyst") as historical:
        _enable(historical)
        assert query_scalar(historical, "SHOW neon.compute_mode") == "static"
        with pytest.raises(
            psycopg2.errors.ObjectNotInPrerequisiteState, match="invalid LTAP read endpoint"
        ):
            historical.execute(REPORT)
        assert not table_scans(historical)
    with primary.cursor(user="analyst") as writer, replica.cursor(user="analyst") as reader:
        _enable(writer)
        _enable(reader)
        _run(writer, OLD, fast=False)
        _run(reader, OLD)
        assert reader.description
        assert [d.type_code for d in reader.description] == [23, 20]
        plan = query_scalar(reader, "EXPLAIN (FORMAT JSON) " + REPORT)[0]["Plan"]
        assert plan.get("Custom Plan Provider") == "DuckDBScan", plan
        _run(reader, OLD)
        writer.execute("SET duckdb.force_execution=on")
        reader.execute("SET duckdb.force_execution=on")
        _run(writer, OLD, fast=False)
        _run(reader, OLD)
        _run(reader, OLD, REPORT.replace("public.fact", "public.fact_view AS fact"), fast=False)
        _run(reader, OLD, REPORT.replace("amount", "abs(amount)"), fast=False)
        _run(reader, OLD, REPORT + " LIMIT 3", fast=False)
        reader.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        _run(reader, OLD, fast=False)
        reader.execute("COMMIT")
        for bypass in (
            "SELECT * FROM duckdb.query('SELECT 1')",
            "SELECT duckdb.raw_query('SELECT 1')",
            "CALL duckdb.recycle_ddb()",
        ):
            reader.connection.notices.clear()
            with pytest.raises(psycopg2.errors.FeatureNotSupported):
                reader.execute(bypass)
            assert not table_scans(reader)
        for setting in (
            "ltap.verify",
            "duckdb.enable_external_access",
            "duckdb.max_workers_per_postgres_scan",
        ):
            with pytest.raises(psycopg2.errors.InsufficientPrivilege):
                reader.execute(f"SET {setting} = 1")
        with pytest.raises(psycopg2.errors.ReadOnlySqlTransaction):
            reader.execute("UPDATE fact SET bucket=0")
    with (
        primary.cursor() as admin,
        replica.cursor() as observer,
        replica.cursor(user="regular") as regular,
        replica.cursor(user="limited") as limited,
        replica.cursor(user="analyst") as reader,
    ):
        for cur in (reader, limited, regular):
            _enable(cur)
            cur.execute("SET duckdb.force_execution=on")
        _run(regular, OLD, fast=False)
        limited.connection.notices.clear()
        with pytest.raises(psycopg2.errors.InsufficientPrivilege, match="table fact"):
            limited.execute(REPORT)
        assert not table_scans(limited)
        assert not any("LTAP bound report" in n for n in limited.connection.notices)
        admin.execute("GRANT SELECT(amount) ON fact TO limited")
        catch_up(admin, observer)
        _run(limited, OLD)
        param = REPORT.replace("GROUP BY", "WHERE fact.bucket >= $1 GROUP BY")
        for mode in ("generic", "custom"):
            reader.execute(f"SET plan_cache_mode=force_{mode}_plan")
            reader.execute(f"PREPARE report_{mode}(int) AS " + param)
            _run(reader, OLD[1:], f"EXECUTE report_{mode}(1)")
            _run(reader, OLD, f"EXECUTE report_{mode}(-1)")
            for arg in ("NULL", "9999999"):
                reader.connection.notices.clear()
                reader.execute(f"EXECUTE report_{mode}({arg})")
                assert sum("LTAP bound report" in n for n in reader.connection.notices) == 1
                assert reader.fetchall() == []
            assert (
                query_scalar(
                    reader,
                    f"SELECT {mode}_plans FROM pg_prepared_statements WHERE name = 'report_{mode}'",
                )
                == 4
            )

        execute = "EXECUTE report_generic(-1)"
        reader.execute("SET plan_cache_mode=force_generic_plan")
        admin.execute("REVOKE SELECT ON fact FROM analyst")
        catch_up(admin, observer)
        reader.connection.notices.clear()
        with pytest.raises(psycopg2.errors.InsufficientPrivilege, match="table fact"):
            reader.execute(execute)
        assert not table_scans(reader)
        admin.execute("GRANT SELECT ON fact TO analyst")
        catch_up(admin, observer)
        _run(reader, OLD, execute)
        admin.execute("ALTER TABLE fact ENABLE ROW LEVEL SECURITY")
        admin.execute("CREATE POLICY positive ON fact USING (bucket >= 1)")
        catch_up(admin, observer)
        _run(reader, OLD[1:], execute, fast=False)
        admin.execute("ALTER TABLE fact DISABLE ROW LEVEL SECURITY")
        admin.execute("ALTER TABLE fact DROP CONSTRAINT amounts")
        admin.execute("UPDATE fact SET amount=-1 WHERE id=1")
        admin.execute(
            "ALTER TABLE fact ADD CONSTRAINT amounts CHECK (amount >= 0 AND amount <= 96) NOT VALID"
        )
        catch_up(admin, observer)
        _run(reader, [(-1, 8), (1, 12), (2, 28)], execute, fast=False)
        admin.execute("ALTER TABLE fact DROP CONSTRAINT amounts")
        admin.execute("UPDATE fact SET amount=2147483647 WHERE id=1")
        catch_up(admin, observer)
        reader.connection.notices.clear()
        with pytest.raises(psycopg2.errors.NumericValueOutOfRange):
            reader.execute(execute)
        assert not table_scans(reader)


def test_ltap_guard_snapshot(neon_simple_env: NeonEnv) -> None:
    primary, replica = _setup(neon_simple_env)
    with (
        primary.cursor() as writer,
        replica.cursor() as monitor,
        replica.cursor() as reader,
        replica.cursor(user="analyst") as holder,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        _enable(holder)
        _enable(reader)
        reader.execute("SET ltap.verify=on")
        reader.execute("SET ltap.pause_before_choice=on")
        reader.execute("SET ROLE analyst")
        pid = reader.connection.get_backend_pid()

        def blocked() -> None:
            assert query_scalar(monitor, f"SELECT cardinality(pg_blocking_pids({pid}))") == 1

        def paused() -> None:
            assert query_scalar(monitor, "SELECT pg_get_wal_replay_pause_state()") == "paused"

        def change(delta: int) -> None:
            writer.execute("BEGIN")
            writer.execute(f"UPDATE fact SET amount=amount+{delta} WHERE id=3")
            writer.execute(f"UPDATE weights SET weight=weight+{delta} WHERE bucket=2")
            writer.execute("COMMIT")

        updated = [(-1, 8), (1, 30), (2, 40)]
        for busy, expected, fresh in ((False, OLD, updated), (True, updated, OLD)):
            if busy:
                holder.execute(RC)
                holder.connection.notices.clear()
                holder.execute("DECLARE pinned NO SCROLL CURSOR FOR " + REPORT)
                assert not table_scans(holder)
            monitor.execute("SELECT pg_advisory_lock(331101)")
            waiting = pool.submit(_run, reader, expected, fast=not busy)
            try:
                wait_until(blocked, interval=0.05)
                monitor.execute("SELECT pg_wal_replay_pause()")
                try:
                    writer.execute(REPLAY_MARKER)
                    wait_until(paused, interval=0.05)
                    change(-1 if busy else 1)
                    _run(monitor, expected, fast=False)
                    paused()
                finally:
                    monitor.execute("SELECT pg_wal_replay_resume()")
                catch_up(writer, monitor)
                _run(monitor, fresh, fast=False)
                blocked()
            finally:
                monitor.execute("SELECT pg_advisory_unlock(331101)")
            notices = waiting.result(timeout=10)
            if busy:
                assert sum("LTAP native fallback: no available slot" in n for n in notices) == 1
                _run(holder, expected, "FETCH ALL FROM pinned")
                holder.execute("CLOSE pinned")
                _run(reader, fresh)
                holder.execute("COMMIT")
            else:
                compare_notices(notices, expected)
            compare_notices(_run(reader, fresh), fresh)
            assert query_scalar(reader, "SELECT pg_backend_pid()") == pid


def test_ltap_guard_limits(neon_simple_env: NeonEnv) -> None:
    primary, replica = _setup(neon_simple_env)
    with (
        primary.cursor() as writer,
        replica.cursor() as monitor,
        replica.cursor() as reader,
        replica.cursor(user="analyst") as other,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        _enable(reader)
        _enable(other)
        pid = reader.connection.get_backend_pid()
        assert query_scalar(reader, "SHOW duckdb.max_memory") == "256MB"
        assert query_scalar(reader, "SHOW duckdb.max_temp_directory_size") == "64MB"
        assert query_scalar(reader, "SHOW duckdb.async_threads") == "0"
        for setting, denied in (
            ("SET statement_timeout=0", psycopg2.errors.ObjectNotInPrerequisiteState),
            ("SET statement_timeout='61s'", psycopg2.errors.ObjectNotInPrerequisiteState),
            ("SET ROLE regular", psycopg2.errors.InsufficientPrivilege),
        ):
            reader.execute(RC)
            reader.execute("SET ROLE analyst")
            reader.connection.notices.clear()
            reader.execute("DECLARE changed NO SCROLL CURSOR FOR " + REPORT)
            assert any("LTAP bound report" in n for n in reader.connection.notices)
            reader.execute(setting)
            with pytest.raises(denied):
                reader.execute("FETCH 1 FROM changed")
            assert not table_scans(reader)
            reader.execute("ROLLBACK")
            _run(reader, OLD)
        reader.execute("SET ltap.pause_after_scan=on")
        reader.execute("SET ROLE analyst")

        def scanning() -> None:
            assert (
                query_scalar(
                    monitor,
                    f"""SELECT count(*) FROM pg_locks WHERE pid={pid}
                                          AND locktype='advisory' AND objid=331102 AND granted""",
                )
                == 1
            )

        reader.connection.notices.clear()
        running = pool.submit(reader.execute, REPORT)
        try:
            wait_until(scanning, interval=0.05)
            threads = list(Path(f"/proc/{pid}/task").iterdir())
            assert len(threads) == 2, threads
            assert (
                query_scalar(
                    monitor, f"SELECT count(*) FROM pg_stat_activity WHERE leader_pid={pid}"
                )
                == 0
            )
            notes = _run(other, OLD, fast=False)
            assert any("LTAP native fallback: no available slot" in n for n in notes)
        finally:
            reader.connection.cancel()
        with pytest.raises(psycopg2.errors.QueryCanceled, match="user request"):
            running.result(timeout=10)
        assert table_scans(reader)
        _run(other, OLD)
        reader.execute("RESET ROLE")
        reader.execute("RESET ltap.pause_after_scan")
        reader.execute("SET ROLE analyst")
        _run(reader, OLD)
        assert query_scalar(reader, "SELECT pg_backend_pid()") == pid
        reader.execute("RESET ROLE")
        reader.execute("SET ltap.pause_after_scan=on")
        reader.execute("SET ROLE analyst")
        reader.execute("SET statement_timeout='1s'")
        start = time.monotonic()
        reader.connection.notices.clear()
        with pytest.raises(psycopg2.errors.QueryCanceled, match="statement timeout"):
            reader.execute(REPORT)
        assert table_scans(reader) and time.monotonic() - start < 10
        reader.execute("RESET ROLE")
        reader.execute("SET statement_timeout='30s'")
        reader.execute("RESET ltap.pause_after_scan")
        _run(reader, OLD)
        reader.execute("SET ltap.fail_after_row=on")
        reader.execute("SET ROLE analyst")
        reader.execute(RC)
        reader.connection.notices.clear()
        reader.execute("DECLARE broken NO SCROLL CURSOR FOR " + REPORT)
        _run(reader, OLD[:1], "FETCH 1 FROM broken")
        reader.connection.notices.clear()
        with pytest.raises(psycopg2.Error, match="LTAP injected error after one row"):
            reader.execute("FETCH ALL FROM broken")
        assert not table_scans(reader)
        reader.execute("ROLLBACK")
        reader.execute("RESET ROLE")
        reader.execute("RESET ltap.fail_after_row")
        reader.execute("SET ROLE analyst")
        _run(reader, OLD)
        assert query_scalar(reader, "SELECT pg_backend_pid()") == pid

        with replica.cursor() as capped:
            _enable(capped)
            capped.execute("SET duckdb.max_memory='1MB'")
            capped.execute("SET ROLE analyst")
            writer.execute("INSERT INTO fact SELECT i,i,1 FROM generate_series(5,65536) i")
            writer.execute("INSERT INTO weights SELECT i,1 FROM generate_series(5,65536) i")
            catch_up(writer, monitor)
            capped.connection.notices.clear()
            with pytest.raises(psycopg2.Error, match="Out of Memory"):
                capped.execute(REPORT)
            assert table_scans(capped)
        _run(other, [*OLD, *((i, 1) for i in range(5, 65537))])
        profile = query_scalar(other, "EXPLAIN (ANALYZE,FORMAT JSON) " + REPORT)[0]["Plan"]
        usage = profile["DuckDB Execution Plan"]["system"]
        assert 0 < usage["peak_buffer_memory"] <= 256 * 1024 * 1024
        assert usage["peak_temp_dir_size"] == usage["total_bytes_spilled"] == 0

        # Widen the validated fact domain and make the join and grouping
        # exceed the smaller budget. External access stays disabled even
        # when an operator would otherwise spill to local disk.
        writer.execute("ALTER TABLE fact DROP CONSTRAINT fact_id_check")
        writer.execute("ALTER TABLE fact ADD CHECK (id>=1 AND id<=4194304)")
        writer.execute("INSERT INTO fact SELECT i,i,1 FROM generate_series(65537,524288) i")
        writer.execute("INSERT INTO weights SELECT i,1 FROM generate_series(65537,524288) i")
        catch_up(writer, monitor)
        with replica.cursor() as disk:
            _enable(disk)
            temporary = Path(query_scalar(disk, "SHOW duckdb.temporary_directory"))
            before = set(temporary.rglob("*"))
            # With two threads the x86-64 build can exhaust its working
            # memory before opening a spill file. Keep the 24 MB cap and
            # the same input while forcing the file access attempt.
            disk.execute("SET duckdb.threads=1")
            assert query_scalar(disk, "SHOW duckdb.threads") == "1"
            disk.execute("SET duckdb.max_memory='24MB'")
            disk.execute("SET ROLE analyst")
            disk.connection.notices.clear()
            with pytest.raises(psycopg2.Error, match="LocalFileSystem has been disabled"):
                disk.execute(REPORT)
            assert table_scans(disk)
        assert set(temporary.rglob("*")) == before
        _run(other, [*OLD, *((i, 1) for i in range(5, 524289))])
