"""Test pg_duckdb against native PG on a separate Neon hot standby."""

from __future__ import annotations

import json
import os
import time
from collections import Counter
from typing import TYPE_CHECKING

import psycopg2
import pytest
from fixtures.ltap import RC, REPLAY_MARKER, Rows, catch_up, compare_rows
from fixtures.ltap_rc import DUCK_CONFIG, require_replica, table_scans
from fixtures.utils import USE_LFC, query_scalar, wait_until

if TYPE_CHECKING:
    from pathlib import Path
    from typing import Any

    from fixtures.neon_fixtures import Endpoint, NeonEnv
    from psycopg2.extensions import cursor

pytestmark = pytest.mark.skipif(
    os.getenv("LTAP_PROTOTYPES") != "1", reason="requires the LTAP PG17 plugin installation"
)

REPORT = """SELECT bucket, sum(amount * weight)
              FROM sales JOIN rates USING (bucket)
             GROUP BY bucket ORDER BY bucket"""
CATALOG = "SELECT relname FROM pg_class WHERE oid = 'sales'::regclass"
OLD = [(1, 10), (2, 28)]
SALES_UPDATED = [(1, 14), (2, 32)]
NEW = [(1, 16), (2, 80)]


def _setup(env: NeonEnv) -> tuple[Endpoint, Endpoint]:
    assert USE_LFC
    primary = env.endpoints.create_start("main", config_lines=DUCK_CONFIG)
    primary.safe_psql_many(
        [
            "CREATE EXTENSION pg_duckdb",
            "CREATE ROLE analyst LOGIN IN ROLE ltap_analytics",
            "CREATE TABLE sales(bucket int, amount int)",
            "CREATE TABLE rates(bucket int, weight int)",
            "INSERT INTO sales VALUES (1,2),(1,3),(2,7)",
            "INSERT INTO rates VALUES (1,2),(2,4)",
            "CREATE TABLE restricted AS SELECT 42 AS secret",
            "CREATE VIEW withheld AS SELECT * FROM sales",
            "CREATE VIEW permitted AS SELECT * FROM sales",
            "GRANT SELECT ON sales, rates, permitted TO analyst",
        ]
    )
    replica = env.endpoints.new_replica_start(primary, config_lines=DUCK_CONFIG)
    with primary.cursor() as writer, replica.cursor() as reader:
        catch_up(writer, reader)
        assert query_scalar(reader, "SHOW server_version_num") == "170005"
        assert query_scalar(reader, "SHOW duckdb.enable_external_access") == "off"
        assert (
            query_scalar(reader, "SELECT extversion FROM pg_extension WHERE extname = 'pg_duckdb'")
            == "1.2.3"
        )
    return primary, replica


def _enable(cur: cursor, replica: Endpoint) -> None:
    require_replica(cur, replica, 1024 * 1024)
    assert query_scalar(cur, "SHOW is_superuser") == "off"
    cur.execute("SET duckdb.log_pg_explain = on")
    cur.execute("SET duckdb.force_execution = on")


def _plan(cur: cursor, sql: str, *, duck: bool) -> dict[str, Any]:
    # A standalone EXPLAIN keeps the diagnostic independent of the execution
    # being tested. The notices below are required on the query itself.
    plan: dict[str, Any] = query_scalar(cur, "EXPLAIN (FORMAT JSON) " + sql)[0]["Plan"]
    assert (plan.get("Custom Plan Provider") == "DuckDBScan") == duck, plan
    return plan


def _execute(cur: cursor, sql: str, expected: Rows, *, route: str) -> dict[str, Any]:
    forced = query_scalar(cur, "SHOW duckdb.force_execution") == "on"
    cur.connection.notices.clear()
    cur.execute(sql)
    rows = cur.fetchall()
    compare_rows(rows, expected, ordered=True)
    scans = table_scans(cur)
    actual = "accelerated" if scans else "fallback" if forced else "native"
    assert actual == route, (actual, cur.connection.notices)
    if scans:
        assert len(scans) == 2, scans
        assert all(any(f"FROM public.{table}" in n for n in scans) for table in ("sales", "rates"))
    return {"route": actual, "scans": scans, "rows": rows}


def test_ltap_rc(neon_simple_env: NeonEnv, test_output_dir: Path) -> None:
    primary, replica = _setup(neon_simple_env)
    with (
        replica.cursor(user="analyst") as reader,
        replica.cursor(user="analyst") as observer,
        primary.cursor() as writer,
    ):
        native_plan = _plan(reader, REPORT, duck=False)
        _enable(reader, replica)
        plan = _plan(reader, REPORT, duck=True)
        fallback_plan = _plan(reader, CATALOG, duck=False)
        # Pin the old snapshot in PG. The first accelerated execution in
        # this transaction must happen after new rows are visible on the replica.
        reader.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        reader.execute("SET LOCAL duckdb.force_execution = off")
        initial = _execute(reader, REPORT, OLD, route="native")
        writer.execute("UPDATE sales SET amount = amount + 1")
        target = catch_up(writer, observer)
        assert query_scalar(observer, "SHOW transaction_isolation") == "read committed"
        observed = _execute(observer, REPORT, SALES_UPDATED, route="native")
        reader.execute("SET LOCAL duckdb.force_execution = on")
        fast = _execute(reader, REPORT, OLD, route="accelerated")
        reader.execute("SET LOCAL duckdb.force_execution = off")
        native = _execute(reader, REPORT, OLD, route="native")
        reader.execute("COMMIT")
        fresh = _execute(reader, REPORT, SALES_UPDATED, route="accelerated")
        # Catalog access deliberately falls back even with forced execution.
        fallback = _execute(reader, CATALOG, [("sales",)], route="fallback")
        # The plugin checks the whole query while visiting the first view.
        # The diagnostic must identify the object that actually failed.
        assert query_scalar(reader, "SELECT count(*) FROM permitted") == 3
        for kind, name in (("table", "restricted"), ("view", "withheld")):
            for prefix in ("", "permitted CROSS JOIN "):
                with pytest.raises(psycopg2.errors.InsufficientPrivilege) as error:
                    reader.execute(f"SELECT * FROM {prefix}{name}")
                assert error.value.pgcode == "42501"
                # DuckDB can prefix a PG executor error with scan context.
                message = error.value.diag.message_primary
                assert message and message.endswith(f"permission denied for {kind} {name}")
        with pytest.raises(psycopg2.errors.ReadOnlySqlTransaction):
            reader.execute("UPDATE sales SET amount = 0")
    executions = [initial, observed, fast, native, fresh, fallback]
    result = {
        "target": str(target),
        "plans": [plan, native_plan, fallback_plan],
        "executions": executions,
        "counts": Counter(item["route"] for item in executions),
    }
    (test_output_dir / "routes.json").write_text(json.dumps(result, indent=2))


def test_ltap_rc_replay(neon_simple_env: NeonEnv, test_output_dir: Path) -> None:
    primary, replica = _setup(neon_simple_env)
    with (
        primary.cursor() as writer,
        replica.cursor() as monitor,
        replica.cursor(user="analyst") as observer,
        replica.cursor(user="analyst") as reader,
    ):
        writer.execute("CREATE TABLE expansion AS SELECT i FROM generate_series(1,131072) i")
        writer.execute("GRANT SELECT ON expansion TO analyst")
        catch_up(writer, monitor)
        _enable(reader, replica)
        _enable(observer, replica)
        plan = _plan(reader, REPORT, duck=True)
        reader.execute(RC)
        assert query_scalar(reader, "SHOW transaction_isolation") == "read committed"
        reader.connection.notices.clear()
        reader.execute("DECLARE pinned NO SCROLL CURSOR FOR " + REPORT)
        assert not table_scans(reader)

        def paused() -> None:
            assert query_scalar(monitor, "SELECT pg_get_wal_replay_pause_state()") == "paused"

        try:
            monitor.execute("SELECT pg_wal_replay_pause()")
            writer.execute(REPLAY_MARKER)
            wait_until(paused, interval=0.05)
            writer.execute("BEGIN")
            writer.execute("INSERT INTO sales VALUES (1,3)")
            writer.execute("UPDATE sales SET amount = 8 WHERE bucket = 2")
            writer.execute("UPDATE rates SET weight = 10 WHERE bucket = 2")
            writer.execute("COMMIT")
            stale = _execute(observer, REPORT, OLD, route="accelerated")
            paused()
        finally:
            monitor.execute("SELECT pg_wal_replay_resume()")

        start = time.monotonic_ns()
        target = catch_up(writer, monitor)
        replay_ns = time.monotonic_ns() - start
        # pg_duckdb v1.2.3 considers the active portal a nested executor.
        # Its native fallback sees the replayed update under RC while the
        # cursor keeps the snapshot from before the commit.
        nested = _execute(reader, REPORT, NEW, route="fallback")
        pinned = _execute(reader, "FETCH ALL FROM pinned", OLD, route="accelerated")
        reader.execute("CLOSE pinned")
        fresh = _execute(reader, REPORT, NEW, route="accelerated")
        reader.execute("COMMIT")

        # A bounded timeout interrupts a live accelerated execution. Require a
        # scan notice from that statement so a planning timeout cannot pass.
        pid = reader.connection.get_backend_pid()
        reader.execute("SET statement_timeout = '1s'")
        reader.connection.notices.clear()
        start = time.monotonic_ns()
        with pytest.raises(psycopg2.errors.QueryCanceled, match="statement timeout"):
            reader.execute("SELECT sum(a.i % b.i) FROM expansion a CROSS JOIN expansion b")
        cancel_ns = time.monotonic_ns() - start
        assert cancel_ns < 10_000_000_000
        interrupted = table_scans(reader)
        assert interrupted
        reader.execute("RESET statement_timeout")
        reused = _execute(reader, REPORT, NEW, route="accelerated")
        assert query_scalar(reader, "SELECT pg_backend_pid()") == pid

    evidence = {
        "plan": plan,
        "counts": Counter(item["route"] for item in (stale, nested, pinned, fresh, reused)),
        "paused": stale,
        "target": str(target),
        "replay_ns": replay_ns,
        "open_cursor_fallback": nested,
        "cursor": pinned,
        "fresh": fresh,
        "cancel_ns": cancel_ns,
        "cancel_scans": interrupted,
        "reused": reused,
    }
    (test_output_dir / "replay.json").write_text(json.dumps(evidence, indent=2))
