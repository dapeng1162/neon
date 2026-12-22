"""Verify both Arrow streams, the actual DuckDB join and PG statement semantics."""

from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING

import psycopg2
import pytest
from fixtures.ltap import RC, catch_up
from fixtures.ltap_cache import configure, engine_trace, replicas
from fixtures.ltap_guard import REPORT
from fixtures.ltap_reports import EDGE, PARAM, _native, _reference, _report
from fixtures.utils import query_scalar, wait_until

if TYPE_CHECKING:
    from fixtures.neon_fixtures import NeonEnv

pytestmark = pytest.mark.skipif(os.getenv("LTAP_GUARD") != "1", reason="Private PG17 guard")


def test_ltap_engine_report(neon_simple_env: NeonEnv) -> None:
    primary, replica = replicas(neon_simple_env, populate=False)
    with primary.cursor() as writer, replica.cursor() as reader, replica.cursor() as monitor:
        _reference(reader, "duck_join")
        _report(reader, [], "duck_join", "build")
        writer.execute("""INSERT INTO fact VALUES (1,-2147483648,0),(2,-2,1),(3,-2,1),
            (4,0,96),(5,2147483647,1),(6,7,3)""")
        writer.execute("""INSERT INTO weights VALUES (-2147483648,1),(-2,32),(-2,1),
            (0,2),(2147483647,32),(5,31)""")
        catch_up(writer, monitor)
        for mode in ("duck_join", "duck_preagg", "duck_delta"):
            configure(reader, mode)
            assert _report(reader, EDGE, mode, "rebuild" if mode == "duck_join" else "hit") == {
                "fact_rows": 6,
                "fact_batches": 1,
                "weight_rows": 6,
                "weight_batches": 1,
                "join_rows": 7 if mode == "duck_join" else 4,
            }
            for kind in ("generic", "custom"):
                reader.execute(f"SET plan_cache_mode=force_{kind}_plan")
                reader.execute("PREPARE threshold(int) AS " + PARAM)
                for arg, rows in (
                    ("-2", EDGE[1:]),
                    ("0", EDGE[2:]),
                    ("NULL", []),
                    ("-2147483648", EDGE),
                ):
                    _report(reader, rows, mode, "hit", f"EXECUTE threshold({arg})")
                reader.execute("DEALLOCATE threshold")
        reader.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        _native(reader, EDGE)
        reader.execute("COMMIT")
        writer.execute("REVOKE SELECT(amount) ON fact FROM analyst")
        catch_up(writer, monitor)
        reader.connection.notices.clear()
        with pytest.raises(psycopg2.errors.InsufficientPrivilege):
            reader.execute(REPORT)
        assert not engine_trace(reader, "guard")
        writer.execute("GRANT SELECT(amount) ON fact TO analyst")
        writer.execute("ALTER TABLE fact ENABLE ROW LEVEL SECURITY")
        writer.execute("CREATE POLICY nonnegative ON fact USING (bucket>=0)")
        catch_up(writer, monitor)
        _native(reader, EDGE[2:])
        assert not engine_trace(reader, "guard")


def test_ltap_engine_lifetime(neon_simple_env: NeonEnv) -> None:
    primary, replica = replicas(neon_simple_env)
    with (
        primary.cursor() as writer,
        replica.cursor() as reader,
        replica.cursor() as monitor,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        monitor.execute(REPORT)
        old = monitor.fetchall()
        configure(reader, "duck_delta")
        reader.execute("SET ROLE analyst")
        reader.execute(RC)
        reader.execute("DECLARE held NO SCROLL CURSOR FOR " + REPORT)
        reader.execute("FETCH 1 FROM held")
        assert reader.fetchall() == old[:1]
        assert engine_trace(reader, "duck_delta")["fact_rows"] == 65536
        writer.execute("DELETE FROM fact WHERE id=1")
        catch_up(writer, monitor)
        reader.execute("FETCH ALL FROM held")
        assert reader.fetchall() == old[1:]
        reader.execute("COMMIT")
        monitor.execute(REPORT)
        changed = monitor.fetchall()
        assert changed != old
        reader.execute("RESET ROLE")
        _reference(reader, "duck_delta")
        _report(reader, changed, "duck_delta", "refresh")
        reader.execute("RESET ROLE")
        reader.execute("SET duckdb.max_memory='1MB'")
        reader.execute("SET ROLE analyst")
        with pytest.raises(psycopg2.Error, match="(?i)LTAP DuckDB failed: .*out of memory"):
            reader.execute(REPORT)
        reader.execute("RESET ROLE")
        reader.execute("RESET duckdb.max_memory")
        reader.execute("SET ltap.pause_after_scan=on")
        reader.execute("SET ROLE analyst")
        pid = reader.connection.get_backend_pid()
        monitor.execute("SELECT pg_advisory_lock(331102)")

        def blocked() -> None:
            assert query_scalar(monitor, f"SELECT cardinality(pg_blocking_pids({pid}))") == 1

        reader.connection.notices.clear()
        task = pool.submit(reader.execute, REPORT)
        try:
            wait_until(blocked, interval=0.05)
            reader.connection.cancel()
            with pytest.raises(psycopg2.errors.QueryCanceled):
                task.result(timeout=10)
        finally:
            monitor.execute("SELECT pg_advisory_unlock(331102)")
        assert engine_trace(reader, "duck_delta")["join_rows"] == 32
        reader.execute("RESET ROLE")
        reader.execute("RESET ltap.pause_after_scan")
        reader.execute("SET ROLE analyst")
        _report(reader, changed, "duck_delta", "hit")
        assert reader.connection.get_backend_pid() == pid
