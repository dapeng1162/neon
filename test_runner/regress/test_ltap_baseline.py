"""Exercise the LTAP acceptance checks on unmodified Neon."""

from __future__ import annotations

import hashlib
import json
import time
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING

import psycopg2
import pytest
from fixtures.common_types import Lsn
from fixtures.log_helper import log
from fixtures.ltap import LIMIT_NS, Rows, VisibilityProbe, compare_rows
from fixtures.utils import USE_LFC, query_scalar, run_only_on_default_postgres, wait_until

if TYPE_CHECKING:
    from pathlib import Path
    from typing import Any

    from fixtures.neon_fixtures import Endpoint, NeonEnv
    from psycopg2.extensions import cursor

pytestmark = [
    run_only_on_default_postgres("LTAP baseline uses PG17"),
    pytest.mark.skipif(USE_LFC, reason="LTAP baseline requires USE_LFC=false"),
]

RC = "BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY"
REPLAY_MARKER = "SELECT pg_logical_emit_message(true, 'ltap', 'replay marker')"


def _catch_up(writer: cursor, reader: cursor) -> Lsn:
    # An idle primary can flush a page ending in the middle of a WAL
    # record. Emit a later complete record with its own commit behind it.
    flushed = Lsn(query_scalar(writer, "SELECT pg_current_wal_flush_lsn()"))
    target = Lsn(query_scalar(writer, REPLAY_MARKER))
    assert target > flushed

    def replayed() -> None:
        replay = query_scalar(reader, "SELECT pg_last_wal_replay_lsn()")
        assert replay is not None and Lsn(replay) >= target, f"{flushed=}, {target=}, {replay=}"

    wait_until(replayed, interval=0.05)
    return target


def _paired_sql(sql: str, order: str = "") -> str:
    # Independent scans under one active snapshot. Keep the volatile replay
    # observation inside each branch so a cursor can prove when it ran.
    scan = f"""pg_last_wal_replay_lsn(), pg_is_in_recovery(), inet_server_port(),
               current_setting('neon.tenant_id'), current_setting('neon.timeline_id'), q.*
               FROM ({sql}) q"""
    return f"SELECT 'candidate' AS branch, {scan} UNION ALL SELECT 'reference', {scan} {order}"


def _check_pair(rows: Rows, expected: Rows, *, ordered: bool = False) -> tuple[Any, ...]:
    assert {row[0] for row in rows} == {"candidate", "reference"}
    route = rows[0][2:6]
    assert all(row[2:6] == route for row in rows)
    candidate = [row[6:] for row in rows if row[0] == "candidate"]
    reference = [row[6:] for row in rows if row[0] == "reference"]
    compare_rows(candidate, expected, ordered=ordered)
    compare_rows(reference, candidate, ordered=ordered)
    return route


def _require_replica(route: tuple[Any, ...], replica: Endpoint) -> None:
    assert route == (
        True,
        replica.pg_port,
        str(replica.tenant_id),
        str(replica.env.initial_timeline),
    ), f"unexpected route: {route}"


def test_ltap_queries(neon_simple_env: NeonEnv, test_output_dir: Path) -> None:
    env = neon_simple_env
    primary = env.endpoints.create_start("main")
    primary.safe_psql_many(
        [
            "CREATE EXTENSION neon_test_utils",
            "CREATE TABLE dim AS SELECT i AS bucket, md5(i::text) AS label FROM generate_series(0,31) i",
            """CREATE TABLE fact AS
               SELECT i AS id, i % 32 AS bucket, (i * 17) % 97 AS amount
               FROM generate_series(1,8192) i""",
            "ANALYZE dim",
            "ANALYZE fact",
        ]
    )
    labels = [hashlib.md5(str(i).encode(), usedforsecurity=False).hexdigest() for i in range(32)]
    facts = [(i, (i * 17) % 97) for i in range(1, 8193)]
    totals = [0] * 32
    window: Rows = []
    for i, amount in facts:
        totals[i % 32] += amount
        window.append((i, totals[i % 32]))
    queries: dict[str, tuple[str, str, Rows]] = {
        "aggregate": (
            "SELECT bucket, sum(amount) FROM fact GROUP BY bucket",
            "",
            list(enumerate(totals)),
        ),
        "join": (
            "SELECT id, label FROM fact JOIN dim USING (bucket)",
            "",
            [(i, labels[i % 32]) for i, _ in facts],
        ),
        "sort": (
            "SELECT id, amount FROM fact",
            "ORDER BY amount, id",
            sorted(facts, key=lambda row: (row[1], row[0])),
        ),
        "window": (
            "SELECT id, sum(amount) OVER (PARTITION BY bucket ORDER BY id) FROM fact",
            "ORDER BY id",
            window,
        ),
    }
    replica = env.endpoints.new_replica_start(primary, config_lines=["shared_buffers=32MB"])
    plans = {}
    with primary.cursor() as writer, replica.cursor() as reader:
        _catch_up(writer, reader)
        assert query_scalar(reader, "SHOW neon.file_cache_size_limit") == "0"
        reader.execute(RC)
        for name, (sql, order, expected) in queries.items():
            query = f"{sql} {order}"
            explain = f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {query}"
            replica.clear_buffers(reader)
            cold = query_scalar(reader, explain)[0]["Plan"]
            warm = query_scalar(reader, explain)[0]["Plan"]
            plans[name] = {"cold": cold, "warm": warm}
            assert cold["Actual Rows"] == warm["Actual Rows"] == len(expected)
            assert cold["Shared Read Blocks"] > 0
            assert warm["Shared Read Blocks"] == 0 and warm["Shared Hit Blocks"] > 0

            paired = _paired_sql(sql, order)
            reader.execute(paired)
            _require_replica(_check_pair(reader.fetchall(), expected, ordered=bool(order)), replica)

            if name == "aggregate":
                writer.execute(RC)
                writer.execute(paired)
                wrong_route = _check_pair(writer.fetchall(), expected)
                with pytest.raises(AssertionError, match="unexpected route"):
                    _require_replica(wrong_route, replica)
                writer.execute("COMMIT")
    (test_output_dir / "plans.json").write_text(json.dumps(plans, indent=2))


def _concurrent_ddl(primary: Endpoint) -> None:
    with (
        primary.cursor() as blocker,
        primary.cursor(options="-cstatement_timeout=30s") as ddl,
        primary.cursor() as monitor,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        blocker.execute(RC)
        blocker.execute("SELECT * FROM events LIMIT 1")
        ddl_pid = ddl.connection.get_backend_pid()
        blocker_pid = blocker.connection.get_backend_pid()

        def blocked() -> None:
            monitor.execute("SELECT pg_blocking_pids(%s)", (ddl_pid,))
            assert monitor.fetchone() == ([blocker_pid],)

        future = pool.submit(ddl.execute, "ALTER TABLE events ADD COLUMN kind int DEFAULT 7")
        try:
            wait_until(blocked, interval=0.05)
        finally:
            blocker.execute("ROLLBACK")
        future.result(timeout=30)


def test_ltap_interleaving(neon_simple_env: NeonEnv) -> None:
    env = neon_simple_env
    primary = env.endpoints.create_start("main")
    primary.safe_psql_many(
        [
            "CREATE TABLE hot (id int PRIMARY KEY, n int)",
            "INSERT INTO hot VALUES (1,0)",
            "CREATE TABLE events (code int, body text)",
            "ALTER TABLE events ALTER COLUMN body SET STORAGE EXTERNAL",
            "INSERT INTO events SELECT 0, repeat('x',65536) FROM generate_series(1,2)",
        ]
    )
    replica = env.endpoints.new_replica_start(primary)
    with primary.cursor() as writer, replica.cursor() as reader:
        _catch_up(writer, reader)
        sql = "SELECT n, code, body FROM hot CROSS JOIN events"
        reader.execute(RC)
        reader.execute("SET LOCAL max_parallel_workers_per_gather=0")
        reader.execute(f"DECLARE fixed NO SCROLL CURSOR FOR {sql}")
        reader.execute("FETCH 1 FROM fixed")
        first = reader.fetchall()
        assert len(first) == 1
        paired = _paired_sql(sql)
        reader.execute(f"DECLARE paired NO SCROLL CURSOR FOR {paired}")
        reader.execute("FETCH 2 FROM paired")
        before = reader.fetchall()
        assert len(before) == 2 and all(row[0] == "candidate" for row in before)
        original = [(0, 0, "x" * 65536)] * 2
        compare_rows([row[6:] for row in before], original)

        for i in range(1, 33):
            writer.execute("BEGIN")
            writer.execute("UPDATE hot SET n=n+1 WHERE id=1")
            writer.execute("INSERT INTO events VALUES (%s,'append')", (i,))
            writer.execute("COMMIT")
        marker = _catch_up(writer, reader)
        reader.execute("FETCH ALL FROM paired")
        reference = reader.fetchall()
        assert len(reference) == 2 and all(row[0] == "reference" for row in reference)
        early = [Lsn(row[1]) for row in before]
        late = [Lsn(row[1]) for row in reference]
        log.info("Cursor replay positions %s, write barrier %s, reference %s", early, marker, late)
        assert max(early) < marker <= min(late)
        _require_replica(_check_pair(before + reference, original), replica)
        reader.execute("FETCH ALL FROM fixed")
        compare_rows(first + reader.fetchall(), original)
        reader.execute(paired)
        after = reader.fetchall()
        expected = [(32, 0, "x" * 65536)] * 2 + [(32, i, "append") for i in range(1, 33)]
        _require_replica(_check_pair(after, expected), replica)
        with pytest.raises(AssertionError, match="multiplicity"):
            _check_pair(before + [row for row in after if row[0] == "reference"], original)
        reader.execute("COMMIT")

        _concurrent_ddl(primary)
        _catch_up(writer, reader)
        reader.execute("SELECT kind FROM events")
        compare_rows(reader.fetchall(), [(7,)] * len(expected))


def _balances(version: int) -> Rows:
    return [(1, version, -version), (2, version, version)]


def _observe(reader: cursor, probe: VisibilityProbe) -> None:
    try:
        reader.execute(f"SELECT id, version, balance FROM {probe.table} ORDER BY id")
        rows = reader.fetchall()
        at_ns = time.monotonic_ns()
    except psycopg2.Error:
        probe.unavailable(time.monotonic_ns())
        raise
    assert rows
    probe.observe(rows[0][1], rows, at_ns)


def test_ltap_visibility(neon_simple_env: NeonEnv, test_output_dir: Path) -> None:
    env = neon_simple_env
    primary = env.endpoints.create_start("main")
    a, b = (VisibilityProbe(table, _balances(0)) for table in ("a", "b"))
    for probe in (a, b):
        primary.safe_psql(
            f"CREATE TABLE {probe.table} (id int PRIMARY KEY, version int, balance int)"
        )
        primary.safe_psql(f"INSERT INTO {probe.table} VALUES (1,0,0),(2,0,0)")
    replica = env.endpoints.new_replica_start(primary)
    with primary.cursor() as writer, replica.cursor(options="-cstatement_timeout=5s") as reader:
        _catch_up(writer, reader)
        assert reader.connection.autocommit
        assert query_scalar(reader, "SELECT pg_is_in_recovery()")

        def paused() -> None:
            assert query_scalar(reader, "SELECT pg_get_wal_replay_pause_state()") == "paused"

        try:
            try:
                reader.execute("SELECT pg_wal_replay_pause()")
                # Wake an idle startup process so it can acknowledge the pause.
                writer.execute(REPLAY_MARKER)
                wait_until(paused, interval=0.05)
                for tables in ((a, b), (a,), (a, b)):
                    writer.execute("BEGIN")
                    for probe in tables:
                        writer.execute(f"""UPDATE {probe.table}
                            SET version=version+1, balance=balance + CASE id WHEN 1 THEN -1 ELSE 1 END""")
                        assert writer.rowcount == 2
                    writer.execute("COMMIT")
                    at_ns = time.monotonic_ns()
                    for probe in tables:
                        version = len(probe.samples) + 1
                        probe.commit(version, _balances(version), at_ns)
                for probe in (a, b):
                    _observe(reader, probe)
                    assert probe.visible == 0
            finally:
                reader.execute("SELECT pg_wal_replay_resume()")

            # Retry only consistent older states. A torn read must fail immediately.
            deadline = time.monotonic_ns() + LIMIT_NS
            while time.monotonic_ns() < deadline:
                for probe in (a, b):
                    _observe(reader, probe)
                if (a.visible, b.visible) == (3, 2):
                    break
                time.sleep(0.01)
            assert (a.visible, b.visible) == (3, 2)
            for probe in (a, b):
                probe.require_complete(time.monotonic_ns())
            _catch_up(writer, reader)
        finally:
            reports = [probe.report(time.monotonic_ns()) for probe in (a, b)]
            (test_output_dir / "visibility.json").write_text(json.dumps(reports, indent=2))


def test_ltap_detection() -> None:
    rows = [(1,), (1,), (2,)]
    compare_rows(rows[::-1], rows)
    for bad in (rows[1:], rows + [(2,)], [(1,), (2,), (2,)]):
        with pytest.raises(AssertionError, match="multiplicity"):
            compare_rows(bad, rows)
    with pytest.raises(AssertionError, match="ordered"):
        compare_rows(rows[::-1], rows, ordered=True)

    probe = VisibilityProbe("a", _balances(0))
    probe.commit(1, _balances(1), 0)
    with pytest.raises(AssertionError, match="non-contiguous"):
        probe.commit(3, _balances(3), 1)
    with pytest.raises(AssertionError, match="unknown"):
        probe.observe(2, _balances(2), 1)
    for bad in (_balances(0), [_balances(1)[0], _balances(0)[1]]):
        with pytest.raises(AssertionError, match="multiplicity"):
            probe.observe(1, bad, 1)

    probe.observe(0, _balances(0), 2)
    with pytest.raises(AssertionError, match="incomplete"):
        probe.require_complete(2)
    probe.unavailable(3)
    probe.observe(1, _balances(1), LIMIT_NS)
    probe.require_complete(LIMIT_NS)
    assert probe.report(LIMIT_NS)["unavailable_intervals_ns"] == [(3, LIMIT_NS)]
    with pytest.raises(AssertionError, match="regressed"):
        probe.observe(0, _balances(0), LIMIT_NS)

    late = VisibilityProbe("b", _balances(0))
    late.commit(1, _balances(1), 0)
    late.unavailable(1)
    report = late.report(LIMIT_NS + 1)
    assert report["observed"] == 0 and report["p50_ns"] is None
    assert report["pending"] == report["total"] == report["breaches"] == 1
    assert report["unavailable_intervals_ns"] == [(1, None)]
    late.observe(1, _balances(1), LIMIT_NS + 1)
    with pytest.raises(AssertionError, match="deadline"):
        late.require_complete(LIMIT_NS + 1)

    batch = VisibilityProbe("c", _balances(0))
    for i in range(1, 101):
        batch.commit(i, _balances(i), i)
    batch.observe(100, _balances(100), 101)
    batch.observe(100, _balances(100), 102)
    batch.require_complete(102)
    report = batch.report(102)
    assert report["observed"] == report["total"] == 100
    assert [s["latency_ns"] for s in report["samples"]] == list(range(100, 0, -1))
    assert [report[k] for k in ("p50_ns", "p95_ns", "p99_ns", "max_ns")] == [50, 95, 99, 100]
