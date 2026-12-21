"""Measure one report on a fresh replica and its impact on a concurrent writer."""

from __future__ import annotations

import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from typing import TYPE_CHECKING

import pytest
from fixtures.common_types import Lsn
from fixtures.ltap_rc import DUCK_CONFIG, require_replica, table_scans
from fixtures.utils import USE_LFC, query_scalar, wait_until

from performance.test_ltap_baseline_tp import measure_tp

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from fixtures.benchmark_fixture import NeonBenchmarker
    from fixtures.neon_fixtures import NeonEnv, PgBin
    from psycopg2.extensions import cursor

REPORT = """SELECT bucket, sum(amount * weight)
            FROM fact JOIN weights USING (bucket)
            GROUP BY bucket ORDER BY bucket"""
NO_CACHE = ["neon.max_file_cache_size=0", "neon.file_cache_size_limit=0"]
CACHE = ["neon.max_file_cache_size=64MB", "neon.file_cache_size_limit=64MB"]


def _cache(cur: cursor, reader: cursor) -> tuple[int, int, int]:
    reader.execute("SELECT pg_stat_force_next_flush()")
    cur.execute("""SELECT heap_blks_read, heap_blks_hit, file_cache_hits
                   FROM pg_statio_user_tables CROSS JOIN neon_stat_file_cache
                   WHERE relname = 'fact'""")
    row = cur.fetchone()
    assert row
    return row[0], row[1], row[2] or 0


@pytest.mark.skipif(os.getenv("LTAP_PROTOTYPES") != "1", reason="Dedicated LTAP job")
def test_ltap_mix(
    neon_simple_env: NeonEnv,
    pg_bin: PgBin,
    zenbenchmark: NeonBenchmarker,
    test_output_dir: Path,
) -> None:
    mode = os.environ["LTAP_MODE"]
    assert mode in ("pure", "native", "lfc", "duckdb")
    assert USE_LFC
    accelerated = mode == "duckdb"
    cached = mode in ("lfc", "duckdb")
    env = neon_simple_env
    config = ["shared_buffers=32MB", "synchronous_commit=on"]
    if accelerated:
        config += DUCK_CONFIG
    primary = env.endpoints.create_start("main", config_lines=config + NO_CACHE)
    if accelerated:
        primary.safe_psql("CREATE EXTENSION pg_duckdb")
    primary.safe_psql_many(
        [
            "CREATE EXTENSION neon_test_utils",
            "CREATE EXTENSION neon",
            """CREATE TABLE fact AS SELECT i % 32 AS bucket, i % 97 AS amount
           FROM generate_series(1,65536) i""",
            """CREATE TABLE weights AS SELECT i % 32 AS bucket, i / 32 + 1 AS weight
           FROM generate_series(0,1023) i""",
            "ANALYZE fact",
            "ANALYZE weights",
        ]
    )
    if mode == "pure":
        measure_tp(primary, pg_bin, zenbenchmark, test_output_dir)
        return

    replica = env.endpoints.new_replica_start(
        primary, config_lines=config + (CACHE if cached else NO_CACHE)
    )
    expected = [0] * 32
    for i in range(1, 65537):
        expected[i % 32] += (i % 97) * 528  # sum of weights 1..32
    samples: list[dict[str, int | str]] = []
    with primary.cursor() as writer, replica.cursor() as reader, replica.cursor() as monitor:
        require_replica(reader, replica, 64 * 1024 * 1024 if cached else 0)
        if accelerated:
            # Both Computes must use this run's private installation.
            library = os.path.join(os.environ["POSTGRES_DISTRIB_DIR"], "v17/lib/postgresql")
            for cur in (writer, reader):
                assert (
                    query_scalar(cur, "SELECT setting FROM pg_config WHERE name = 'PKGLIBDIR'")
                    == library
                )
        target = Lsn(
            query_scalar(writer, "SELECT pg_logical_emit_message(true, 'ltap', 'barrier')")
        )
        start = time.monotonic_ns()

        def replayed() -> None:
            replay = query_scalar(monitor, "SELECT pg_last_wal_replay_lsn()")
            assert replay is not None and Lsn(replay) >= target, f"{target=}, {replay=}"

        wait_until(replayed, interval=0.005, timeout=20)
        replay_ns = time.monotonic_ns() - start
        if accelerated:
            reader.execute("SET duckdb.log_pg_explain = true")
            reader.execute("SET duckdb.force_execution = true")
        plan = query_scalar(reader, f"EXPLAIN (FORMAT JSON) {REPORT}")[0]["Plan"]
        assert (plan.get("Custom Plan Provider") == "DuckDBScan") == accelerated, plan

        def report(phase: str) -> None:
            reader.connection.notices.clear()
            start_us = time.time_ns() // 1000
            begin = time.monotonic_ns()
            reader.execute(REPORT)
            rows = reader.fetchall()
            elapsed = time.monotonic_ns() - begin
            end_us = time.time_ns() // 1000
            scans = table_scans(reader)
            assert len(scans) == (2 if accelerated else 0), scans
            assert rows == list(enumerate(expected))
            samples.append(
                dict(
                    phase=phase,
                    start_us=start_us,
                    end_us=end_us,
                    elapsed_ns=elapsed,
                    scans=len(scans),
                )
            )

        # The fresh replica has never read either relation. Evict shared
        # buffers again after warm timing to observe LFC hits separately.
        monitor.execute("SELECT clear_buffer_cache()")
        before = _cache(monitor, reader)
        report("cold")
        cold = _cache(monitor, reader)
        report("warm")
        warm = _cache(monitor, reader)
        assert cold[0] > before[0] and warm[0] == cold[0] and warm[1] > cold[1], (
            before,
            cold,
            warm,
        )
        monitor.execute("SELECT clear_buffer_cache()")
        report("refill")
        refill = _cache(monitor, reader)
        assert refill[0] > warm[0]
        assert (refill[2] > warm[2]) == cached, (warm, refill)

        stop = threading.Event()

        def repeat() -> None:
            due = time.monotonic() + 0.1
            while not stop.wait(max(0, due - time.monotonic())):
                report("mixed")
                due += 0.5

        @contextmanager
        def mix() -> Iterator[None]:
            with ThreadPoolExecutor(max_workers=1) as pool:
                job = pool.submit(repeat)
                try:
                    yield
                finally:
                    stop.set()
                    job.result(timeout=30)

        measure_tp(primary, pg_bin, zenbenchmark, test_output_dir, mix())

    # Compare epoch timestamps against individual pgbench completions,
    # excluding initialization, warmup, startup and catch-up.
    (log,) = test_output_dir.glob("txn.*")
    commits = []
    for line in log.read_text().splitlines():
        sec, us = map(int, line.split()[4:6])
        commits.append(sec * 1_000_000 + us)
    overlap = [
        s
        for s in samples
        if s["phase"] == "mixed"
        and min(commits) <= int(s["start_us"]) <= int(s["end_us"]) <= max(commits)
    ]
    result = dict(
        mode=mode,
        plan=plan,
        target=str(target),
        replay_ns=replay_ns,
        cache=[before, cold, warm, refill],
        samples=samples,
        overlap=len(overlap),
    )
    (test_output_dir / "mix.json").write_text(json.dumps(result, indent=2) + "\n")
    assert overlap
