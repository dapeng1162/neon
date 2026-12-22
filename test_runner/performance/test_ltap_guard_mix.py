"""Measure one guarded workload in an isolated, fresh PG17 tenant."""

from __future__ import annotations

import json
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager, nullcontext
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest
from fixtures.common_types import Lsn
from fixtures.ltap_guard import REPORT, SETTINGS, replica_settings, schema
from fixtures.ltap_rc import require_replica, table_scans
from fixtures.pageserver.utils import wait_for_last_record_lsn
from fixtures.utils import USE_LFC, query_scalar, wait_until

from performance.test_ltap_baseline_tp import CLIENTS, INGEST_COUNTERS, measure_tp
from performance.test_ltap_mix import CACHE, NO_CACHE, _cache

if TYPE_CHECKING:
    from collections.abc import Iterator
    from contextlib import AbstractContextManager

    from fixtures.benchmark_fixture import NeonBenchmarker
    from fixtures.neon_fixtures import Endpoint, NeonEnv, PgBin
    from psycopg2.extensions import cursor

pytestmark = pytest.mark.skipif(
    not os.getenv("LTAP_GUARD_MODE"), reason="Dedicated LTAP guard comparison"
)


def _steady(
    primary: Endpoint, pg_bin: PgBin, output: Path, reads: AbstractContextManager[None]
) -> None:
    """Repeat the warmed PG17 stream for sixty seconds and retain every completion."""
    env = primary.env
    tenant, timeline = env.initial_tenant, env.initial_timeline
    ps = env.pageserver.http_client()
    with primary.cursor() as cur:
        history = "SELECT count(*) FROM pgbench_history"
        initial = query_scalar(cur, history)
        flush = "SELECT pg_current_wal_flush_lsn()"
        start = Lsn(query_scalar(cur, flush))
        first = wait_for_last_record_lsn(ps, tenant, timeline, start)
        before = ps.get_metrics_values(INGEST_COUNTERS)
        with reads:
            begin = time.monotonic_ns()
            run = pg_bin.run_capture(
                [
                    "pgbench",
                    "-N",
                    "-n",
                    f"-c{CLIENTS}",
                    "-j1",
                    "--random-seed=42",
                    "-T60",
                    "-l",
                    f"--log-prefix={output}/steady",
                    primary.connstr(),
                ]
            )
            end = Lsn(query_scalar(cur, flush))
            last = wait_for_last_record_lsn(ps, tenant, timeline, end)
            elapsed = time.monotonic_ns() - begin
            after = ps.get_metrics_values(INGEST_COUNTERS)
        count = query_scalar(cur, history) - initial
    assert end > start and last > first and elapsed >= 60_000_000_000
    assert all(after[k] > before[k] for k in INGEST_COUNTERS)
    lines = Path(f"{run}.stdout").read_text().splitlines()
    assert f"number of transactions actually processed: {count}" in lines
    assert "number of failed transactions: 0 (0.000%)" in lines
    (tps,) = [
        float(m[1])
        for line in lines
        if (m := re.fullmatch(r"tps = ([0-9.]+) \(without initial connection time\)", line))
    ]
    (raw,) = output.glob("steady.*")
    samples = []
    per_client = [0] * CLIENTS
    for line in raw.read_text().splitlines():
        client, sequence, latency, script, _, _ = map(int, line.split())
        assert 0 <= client < CLIENTS and latency > 0 and script == 0
        per_client[client] += 1
        assert sequence == per_client[client]
        samples.append(latency)
    assert len(samples) == count and min(per_client) > 0
    samples.sort()
    metrics = {
        "tps": tps,
        "wal_bytes_per_commit": (end - start) / count,
        "ingest_bytes_per_second": (end - start) * 1e9 / elapsed,
        **{f"p{p}_us": samples[(p * count - 1) // 100] for p in (50, 95, 99)},
    }
    (output / "long.json").write_text(
        json.dumps(
            dict(
                tenant=str(tenant),
                timeline=str(timeline),
                metrics=metrics,
                transactions=count,
                elapsed_ns=elapsed,
                counters=[before, after],
                flush_lsn=[str(start), str(end)],
                last_record_lsn=[str(first), str(last)],
            ),
            indent=2,
        )
        + "\n"
    )


def _resources(cur: cursor) -> dict[str, int]:
    proc = Path(f"/proc/{cur.connection.get_backend_pid()}")
    fields = {}
    for name in ("status", "io"):
        for line in (proc / name).read_text().splitlines():
            key, _, value = line.partition(":")
            if key in ("VmHWM", "Threads", "write_bytes", "read_bytes"):
                fields[key] = int(value.split()[0])
    assert fields.keys() == {"VmHWM", "Threads", "write_bytes", "read_bytes"}
    return fields


def test_ltap_guard_mix(
    neon_simple_env: NeonEnv, pg_bin: PgBin, zenbenchmark: NeonBenchmarker, test_output_dir: Path
) -> None:
    mode = os.environ["LTAP_GUARD_MODE"]
    assert mode in ("pure", "preload", "native", "lfc", "disabled", "old", "guard")
    assert USE_LFC
    profile = os.environ.get("LTAP_GUARD_PROFILE", "core")
    assert profile in ("core", "steady", "large", "t1", "t4", "m512", "c2", "c4")
    clients = {"c2": 2, "c4": 4}.get(profile, 1)
    threads = {"t1": 1, "t4": 4}.get(profile, 2)
    memory = 512 if profile == "m512" else 256
    large = profile == "large"
    limit = 4194304 if large else 65536
    plugin = mode in ("preload", "disabled", "old", "guard")
    fast = mode in ("old", "guard")
    cached = mode != "native"
    env = neon_simple_env
    config = ["shared_buffers=32MB", "synchronous_commit=on"]

    def configure(replica: bool) -> list[str]:
        if not plugin:
            return config
        extra = SETTINGS
        if replica and mode != "old":
            extra = [*replica_settings(env), f"ltap.slots={clients}"]
        return [*config, *extra, f"duckdb.threads={threads}", f"duckdb.max_memory={memory}MB"]

    begin = time.monotonic_ns()
    primary = env.endpoints.create_start("main", config_lines=configure(False) + NO_CACHE)
    ready = time.monotonic_ns()
    if plugin:
        primary.safe_psql("CREATE EXTENSION pg_duckdb")
    primary_ns = time.monotonic_ns() - begin
    primary.safe_psql_many(
        [
            "CREATE EXTENSION neon_test_utils",
            "CREATE EXTENSION neon",
            "CREATE ROLE reporter LOGIN",
            *schema(limit),
            # Bound setup transactions on large replicas. Timing starts
            # after the entire range has been committed and analyzed.
            *(
                f"INSERT INTO fact SELECT i,i%32,i%97 FROM generate_series({lo},{lo + 65535}) i"
                for lo in range(1, limit + 1, 65536)
            ),
            "INSERT INTO weights SELECT i%32,i/32+1 FROM generate_series(0,1023) i",
            "GRANT SELECT ON fact, weights TO reporter",
            "ANALYZE fact",
            "ANALYZE weights",
        ]
    )
    if fast:
        primary.safe_psql("GRANT ltap_analytics TO reporter")
    with primary.cursor() as writer:
        heap = query_scalar(writer, "SELECT pg_relation_size('fact')")
        assert (heap > 96 * 1024 * 1024) == large
    data: dict[str, Any] = dict(
        mode=mode,
        profile=profile,
        primary_ns=primary_ns,
        endpoint_ns=ready - begin,
        extension_ns=primary_ns - (ready - begin) if plugin else 0,
        heap_bytes=heap,
        clients=clients,
        threads=threads,
        memory_mib=memory,
    )
    output = test_output_dir / "mix.json"
    if mode in ("pure", "preload"):
        assert not large
        measure_tp(primary, pg_bin, zenbenchmark, test_output_dir)
        if profile == "steady":
            _steady(primary, pg_bin, test_output_dir, nullcontext())
        output.write_text(json.dumps(data, indent=2) + "\n")
        return

    begin = time.monotonic_ns()
    replica = env.endpoints.new_replica_start(
        primary, config_lines=configure(True) + (CACHE if cached else NO_CACHE)
    )
    data["replica_ns"] = time.monotonic_ns() - begin
    expected = [0] * 32
    for i in range(1, limit + 1):
        expected[i % 32] += (i % 97) * 528
    samples: list[dict[str, Any]] = []
    with primary.cursor() as writer, replica.cursor() as monitor, ExitStack() as stack:
        target = Lsn(query_scalar(writer, "SELECT pg_logical_emit_message(true,'ltap','barrier')"))
        begin = time.monotonic_ns()

        def replayed() -> None:
            replay = query_scalar(monitor, "SELECT pg_last_wal_replay_lsn()")
            assert replay is not None and Lsn(replay) >= target

        wait_until(replayed, interval=0.005, timeout=20)
        data.update(target=str(target), replay_ns=time.monotonic_ns() - begin)
        # Keep the original cold measurement. A second barrier on the same
        # backend distinguishes first-query overhead from repeated replay.
        target = Lsn(query_scalar(writer, "SELECT pg_logical_emit_message(true,'ltap','repeat')"))
        begin = time.monotonic_ns()
        wait_until(replayed, interval=0.005, timeout=20)
        data.update(repeat_target=str(target), repeat_replay_ns=time.monotonic_ns() - begin)
        if plugin:
            for cur in (writer, monitor):
                assert query_scalar(
                    cur, "SELECT setting FROM pg_config WHERE name='PKGLIBDIR'"
                ) == os.path.join(os.environ["POSTGRES_DISTRIB_DIR"], "v17/lib/postgresql")
        readers = [stack.enter_context(replica.cursor(user="reporter")) for _ in range(clients)]
        for cur in readers:
            require_replica(cur, replica, 64 * 1024 * 1024 if cached else 0)
            cur.execute("SET statement_timeout='60s'")
            if plugin:
                assert query_scalar(cur, "SHOW duckdb.threads") == str(threads)
                assert query_scalar(cur, "SHOW duckdb.max_memory") == f"{memory}MB"
                cur.execute("SET duckdb.log_pg_explain=on")
                if mode == "old":
                    cur.execute("SET duckdb.force_execution=on")
        reader = readers[0]
        plan = query_scalar(reader, "EXPLAIN (FORMAT JSON) " + REPORT)[0]["Plan"]
        assert (plan.get("Custom Plan Provider") == "DuckDBScan") == fast, plan
        data.update(plan=plan, resources_before=[_resources(cur) for cur in readers])

        def report(phase: str, client: int = 0) -> None:
            cur = readers[client]
            cur.connection.notices.clear()
            start_us = time.time_ns() // 1000
            start = time.monotonic_ns()
            cur.execute(REPORT)
            rows = cur.fetchall()
            elapsed = time.monotonic_ns() - start
            end_us = time.time_ns() // 1000
            scans = table_scans(cur)
            assert len(scans) == (2 if fast else 0), cur.connection.notices
            assert sum("LTAP bound report" in n for n in cur.connection.notices) == int(
                mode == "guard"
            )
            if fast:
                assert all(
                    any(f"FROM public.{name}" in scan for scan in scans)
                    for name in ("fact", "weights")
                )
                assert all("IN PROCESS THREAD" in scan for scan in scans)
            assert rows == list(enumerate(expected))
            samples.append(
                dict(
                    phase=phase,
                    client=client,
                    start_us=start_us,
                    end_us=end_us,
                    elapsed_ns=elapsed,
                    scans=len(scans),
                )
            )

        monitor.execute("SELECT clear_buffer_cache()")
        before = _cache(monitor, reader)
        report("cold")
        cold = _cache(monitor, reader)
        report("warm")
        warm = _cache(monitor, reader)
        assert cold[0] > before[0]
        if large:
            assert warm[0] > cold[0]
        else:
            assert warm[0] == cold[0] and warm[1] > cold[1], (before, cold, warm)
        monitor.execute("SELECT clear_buffer_cache()")
        report("refill")
        refill = _cache(monitor, reader)
        assert refill[0] > warm[0]
        if not large:
            assert (refill[2] > warm[2]) == cached, (warm, refill)
        data["cache"] = [before, cold, warm, refill]

        @contextmanager
        def mix(phase: str) -> Iterator[None]:
            stop = threading.Event()

            def repeat(client: int) -> None:
                due = time.monotonic() + 0.1
                while not stop.wait(max(0, due - time.monotonic())):
                    report(phase, client)
                    due += 0.5

            with ThreadPoolExecutor(max_workers=clients) as pool:
                jobs = [pool.submit(repeat, i) for i in range(clients)]
                try:
                    yield
                finally:
                    stop.set()
                    for job in jobs:
                        job.result(timeout=65)

        if not large:
            measure_tp(primary, pg_bin, zenbenchmark, test_output_dir, mix("mixed"))
            if profile == "steady":
                _steady(primary, pg_bin, test_output_dir, mix("steady"))
        data.update(resources_after=[_resources(cur) for cur in readers], samples=samples)
        output.write_text(json.dumps(data, indent=2) + "\n")
