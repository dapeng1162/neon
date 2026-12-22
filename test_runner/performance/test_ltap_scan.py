"""Isolate page reads and join fanout on a quiet, disposable PG17 replica."""

from __future__ import annotations

import json
import math
import os
import time
from typing import TYPE_CHECKING, Any

import pytest
from fixtures.benchmark_fixture import MetricReport
from fixtures.ltap import catch_up
from fixtures.ltap_guard import REPORT, SETTINGS, replica_settings, schema
from fixtures.ltap_rc import require_replica, table_scans
from fixtures.utils import USE_LFC, query_scalar

from performance.test_ltap_mix import NO_CACHE

if TYPE_CHECKING:
    from pathlib import Path

    from fixtures.benchmark_fixture import NeonBenchmarker
    from fixtures.neon_fixtures import NeonEnv
    from psycopg2.extensions import cursor

pytestmark = pytest.mark.skipif(os.getenv("LTAP_SCAN") != "1", reason="Dedicated LTAP scan study")

SCAN = "SELECT bucket, sum(amount) FROM public.fact GROUP BY bucket ORDER BY bucket"
COUNTERS = (
    "getpage_wait_seconds_count",
    "getpage_wait_seconds_sum",
    "getpage_sync_requests_total",
    "getpage_prefetch_requests_total",
    "file_cache_hits_total",
    "pageserver_requests_sent_total",
    "file_cache_read_wait_seconds_sum",
)


def _read_counts(monitor: cursor, reader: cursor) -> dict[str, float]:
    # Include parallel workers. The isolated replica has no concurrent client workload.
    reader.execute("SELECT pg_stat_force_next_flush()")
    monitor.execute(
        "SELECT metric, value FROM neon_perf_counters WHERE metric = ANY(%s)", (list(COUNTERS),)
    )
    counts = dict(monitor.fetchall())
    assert counts.keys() == set(COUNTERS)
    monitor.execute("""SELECT heap_blks_read, heap_blks_hit FROM pg_statio_user_tables
                       WHERE relid='public.fact'::regclass""")
    ((counts["heap_blks_read"], counts["heap_blks_hit"]),) = monitor.fetchall()
    return counts


def _measure(
    name: str,
    monitor: cursor,
    reader: cursor,
    sql: str,
    plan: dict[str, Any],
    expected: list[tuple[int, int]],
    large: bool,
) -> dict[str, Any]:
    accelerated = name in ("first", "guarded")
    assert (plan.get("Custom Plan Provider") == "DuckDBScan") == accelerated, plan
    before = _read_counts(monitor, reader)
    reader.connection.notices.clear()
    start = time.monotonic_ns()
    reader.execute(sql)
    rows = reader.fetchall()
    elapsed = time.monotonic_ns() - start
    scans = table_scans(reader)
    bound = sum("LTAP bound report" in n for n in reader.connection.notices)
    assert len(scans) == 2 * int(accelerated) and bound == int(accelerated), (
        reader.connection.notices
    )
    if accelerated:
        assert all("IN PROCESS THREAD" in n for n in scans)
        assert all(any(f"FROM public.{table}" in n for n in scans) for table in ("fact", "weights"))
    assert elapsed > 0 and rows == expected
    after = _read_counts(monitor, reader)
    counters = {k: after[k] - before[k] for k in before}
    assert all(math.isfinite(x) and x >= 0 for x in counters.values()), counters
    assert counters["heap_blks_read"] + counters["heap_blks_hit"] > 0, counters
    if large or name == "first":
        assert counters["heap_blks_read"] > 0, counters
        assert counters["file_cache_hits_total"] + counters["pageserver_requests_sent_total"] > 0, (
            counters
        )
    return dict(
        name=name,
        elapsed_ns=elapsed,
        role=reader.connection.info.user,
        plan=plan,
        scans=len(scans),
        bound=bound,
        rows=rows,
        before=before,
        after=after,
        counters=counters,
    )


def test_ltap_scan(
    neon_simple_env: NeonEnv, zenbenchmark: NeonBenchmarker, test_output_dir: Path
) -> None:
    from fixtures.ltap_arrow import PREAGG, measure_columns

    limit = int(os.environ["LTAP_SCAN_LIMIT"])
    lfc = int(os.environ["LTAP_SCAN_LFC"])
    block = int(os.environ["LTAP_SCAN_BLOCK"])
    assert USE_LFC and limit in (65536, 4194304) and lfc in (64, 256) and 1 <= block <= 4
    env = neon_simple_env
    config = ["shared_buffers=32MB", "synchronous_commit=on"]
    primary = env.endpoints.create_start("main", config_lines=config + SETTINGS + NO_CACHE)
    primary.safe_psql_many(
        [
            "CREATE EXTENSION pg_duckdb",
            "CREATE EXTENSION neon_test_utils",
            "CREATE EXTENSION neon",
            "CREATE ROLE analyst LOGIN IN ROLE ltap_analytics",
            "CREATE ROLE regular LOGIN",
            *schema(limit),
            *(
                f"INSERT INTO fact SELECT i,i%32,i%97 FROM generate_series({lo},{lo + 65535}) i"
                for lo in range(1, limit + 1, 65536)
            ),
            "INSERT INTO weights SELECT i%32,i/32+1 FROM generate_series(0,1023) i",
            "GRANT SELECT ON fact, weights TO analyst, regular",
            "ANALYZE fact",
            "ANALYZE weights",
        ]
    )
    large = limit == 4194304
    heap = primary.safe_psql_scalar("SELECT pg_relation_size('fact')")
    assert (heap > 96 * 1024 * 1024) == large
    cache = [f"neon.max_file_cache_size={lfc}MB", f"neon.file_cache_size_limit={lfc}MB"]
    replica = env.endpoints.new_replica_start(
        primary, config_lines=config + replica_settings(env) + cache
    )
    amounts = [0] * 32
    for i in range(1, limit + 1):
        amounts[i % 32] += i % 97
    expected = [(k, total * sum(range(1, 33))) for k, total in enumerate(amounts)]
    samples = []
    with (
        primary.cursor() as writer,
        replica.cursor() as monitor,
        replica.cursor(user="analyst") as analyst,
        replica.cursor(user="regular") as regular,
    ):
        target = catch_up(writer, monitor)
        for cur, role in ((analyst, "analyst"), (regular, "regular")):
            require_replica(cur, replica, lfc * 1024 * 1024)
            cur.execute("SET statement_timeout='60s'")
            cur.execute("SET duckdb.log_pg_explain=on")
            cur.execute("""SELECT current_user, pg_has_role('ltap_analytics', 'MEMBER'),
                current_setting('transaction_isolation'), current_setting('neon.compute_mode'),
                current_setting('shared_buffers'), current_setting('duckdb.threads'),
                current_setting('duckdb.max_memory')""")
            assert cur.fetchone() == (
                role,
                role == "analyst",
                "read committed",
                "replica",
                "32MB",
                "2",
                "256MB",
            )
        workers = int(query_scalar(regular, "SHOW max_parallel_workers_per_gather"))
        queries = {
            "guarded": (analyst, REPORT),
            "native": (regular, REPORT),
            "scan": (regular, SCAN),
            "rewrite": (regular, PREAGG),
        }
        plans = {
            key: query_scalar(cur, "EXPLAIN (FORMAT JSON) " + sql)[0]["Plan"]
            for key, (cur, sql) in queries.items()
        }
        order = list(queries)
        monitor.execute("SELECT clear_buffer_cache()")
        for name in ["first", *order[block - 1 :], *order[: block - 1]]:
            key = "guarded" if name == "first" else name
            reader, sql = queries[key]
            reference = list(enumerate(amounts)) if name == "scan" else expected
            sample = _measure(name, monitor, reader, sql, plans[key], reference, large)
            samples.append(sample)
            zenbenchmark.record(
                name, sample["elapsed_ns"] / 1e6, "ms", MetricReport.LOWER_IS_BETTER
            )

    report = dict(
        limit=limit,
        lfc=lfc,
        block=block,
        tenant=str(env.initial_tenant),
        timeline=str(env.initial_timeline),
        heap_bytes=heap,
        target=str(target),
        parallel_workers_per_gather=workers,
        samples=samples,
        columns=measure_columns(primary, replica, limit, block, expected),
    )
    (test_output_dir / "scan.json").write_text(json.dumps(report, indent=2) + "\n")
