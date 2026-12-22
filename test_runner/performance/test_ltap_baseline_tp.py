"""Measure a fixed transaction stream through Pageserver catch-up."""

from __future__ import annotations

import json
import os
import re
import time
from contextlib import AbstractContextManager, nullcontext
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
from fixtures.benchmark_fixture import MetricReport
from fixtures.common_types import Lsn
from fixtures.pageserver.utils import wait_for_last_record_lsn
from fixtures.utils import USE_LFC, query_scalar

if TYPE_CHECKING:
    from collections.abc import Callable

    from fixtures.benchmark_fixture import NeonBenchmarker
    from fixtures.neon_fixtures import Endpoint, NeonEnv, PgBin

CLIENTS = 4
WARMUP = 250
TRANSACTIONS = 2500  # per client
# Named experiments only. Ordinary baseline calls retain the original settings.
PRIMARY_LAYOUTS = {
    "original": ("32MB", 100),
    "buffers": ("256MB", 100),
    "hot": ("256MB", 10),
    "ff30": ("256MB", 30),
}
INGEST_COUNTERS = [
    "pageserver_wal_ingest_bytes_received_total",
    "pageserver_wal_ingest_records_committed_total",
]


def _check_run(output: str, per_client: int) -> float:
    # PG17 reports a numerator and a denominator even on an incomplete run.
    total = CLIENTS * per_client
    lines = Path(f"{output}.stdout").read_text().splitlines()
    assert "transaction type: <builtin: simple update>" in lines
    assert "scaling factor: 1" in lines
    assert f"number of clients: {CLIENTS}" in lines
    assert "number of threads: 1" in lines
    assert f"number of transactions actually processed: {total}/{total}" in lines
    assert "number of failed transactions: 0 (0.000%)" in lines
    (tps,) = [
        float(match[1])
        for line in lines
        if (match := re.fullmatch(r"tps = ([0-9.]+) \(without initial connection time\)", line))
    ]
    assert tps > 0
    return tps


def _latencies(log_file: Path) -> list[int]:
    # One thread writes the raw PG17 log in per-client sequence order.
    counts = [0] * CLIENTS
    samples = []
    for line in log_file.read_text().splitlines():
        client, sequence, latency, script, _, _ = map(int, line.split())
        assert 0 <= client < CLIENTS and latency > 0 and script == 0, line
        counts[client] += 1
        assert sequence == counts[client], line
        samples.append(latency)
    assert counts == [TRANSACTIONS] * CLIENTS
    return sorted(samples)


@pytest.mark.skipif(
    USE_LFC or os.getenv("DEFAULT_PG_VERSION") != "17" or os.getenv("BUILD_TYPE") != "release",
    reason="LTAP reference requires release PG17 with LFC disabled",
)
def test_ltap_tp(
    neon_simple_env: NeonEnv, pg_bin: PgBin, zenbenchmark: NeonBenchmarker, test_output_dir: Path
) -> None:
    config = ["shared_buffers=32MB", "synchronous_commit=on"]
    with neon_simple_env.endpoints.create_start("main", config_lines=config) as primary:
        measure_tp(primary, pg_bin, zenbenchmark, test_output_dir)


def measure_tp(
    primary: Endpoint,
    pg_bin: PgBin,
    zenbenchmark: NeonBenchmarker,
    test_output_dir: Path,
    concurrent_reads: AbstractContextManager[None] | None = None,
    *,
    after_warmup: Callable[[], None] | None = None,
    held_layout: str | None = None,
) -> None:
    """Run exactly the same transaction stream with or without a replica reader."""
    env = primary.env
    tenant, timeline = env.initial_tenant, env.initial_timeline
    ps = env.pageserver.http_client()
    with primary.cursor() as cur:
        cur.execute(
            "SELECT current_setting('shared_buffers'), current_setting('synchronous_commit'), "
            "current_setting('fsync'), pg_size_bytes(current_setting('neon.file_cache_size_limit')), "
            "current_setting('neon.tenant_id'), current_setting('neon.timeline_id')"
        )
        shared_buffers, fillfactor = PRIMARY_LAYOUTS[held_layout or "original"]
        assert cur.fetchone() == (shared_buffers, "on", "off", 0, str(tenant), str(timeline))
        dsn = primary.connstr()
        init = ["pgbench", "-i", "-s1", "-I", "dtGvp"]
        if fillfactor != 100:
            init.append(f"-F{fillfactor}")
        pg_bin.run_capture([*init, dsn])
        if held_layout:
            # Inspect metadata before warmup. Do not read or prewarm the heap.
            layout = query_scalar(
                cur,
                """
                SELECT row_to_json(s) FROM (
                    SELECT oid, reloptions, pg_relation_size(oid) AS heap_bytes,
                           pg_indexes_size(oid) AS index_bytes,
                           pg_size_bytes(current_setting('shared_buffers')) AS shared_buffers_bytes,
                           pg_size_bytes(current_setting('neon.file_cache_size_limit')) AS lfc_bytes,
                           current_setting('synchronous_commit') AS synchronous_commit,
                           current_setting('fsync') AS fsync
                      FROM pg_class WHERE oid = 'public.pgbench_accounts'::regclass
                ) s""",
            )
            assert layout["reloptions"] == [f"fillfactor={fillfactor}"]
        cmd = ["pgbench", "-N", "-n", f"-c{CLIENTS}", "-j1", "--random-seed=42"]
        _check_run(pg_bin.run_capture([*cmd, f"-t{WARMUP}", dsn]), WARMUP)
        history = "SELECT count(*) FROM pgbench_history"
        assert query_scalar(cur, history) == CLIENTS * WARMUP

        if after_warmup is not None:
            after_warmup()

        # Explicit flush positions avoid forcing a checkpoint at either boundary.
        flush = "SELECT pg_current_wal_flush_lsn()"
        start = Lsn(query_scalar(cur, flush))
        ps_start = wait_for_last_record_lsn(ps, tenant, timeline, start)
        before = ps.get_metrics_values(INGEST_COUNTERS)
        with concurrent_reads or nullcontext():
            t0 = time.monotonic_ns()
            output = pg_bin.run_capture(
                [*cmd, f"-t{TRANSACTIONS}", "-l", f"--log-prefix={test_output_dir}/txn", dsn]
            )
            end = Lsn(query_scalar(cur, flush))
            ps_end = wait_for_last_record_lsn(ps, tenant, timeline, end)
            elapsed_ns = time.monotonic_ns() - t0
            after = ps.get_metrics_values(INGEST_COUNTERS)
        assert query_scalar(cur, history) == CLIENTS * (WARMUP + TRANSACTIONS)

    assert end > start and ps_end > ps_start
    assert all(after[name] > before[name] for name in INGEST_COUNTERS)
    (log_file,) = test_output_dir.glob("txn.*")
    samples = _latencies(log_file)
    wal_bytes = end - start
    metrics = {
        "tps": (_check_run(output, TRANSACTIONS), "tx/s", MetricReport.HIGHER_IS_BETTER),
        "wal_bytes_per_commit": (wal_bytes / len(samples), "bytes", MetricReport.LOWER_IS_BETTER),
        "ingest_bytes_per_second": (
            wal_bytes * 1e9 / elapsed_ns,
            "bytes/s",
            MetricReport.HIGHER_IS_BETTER,
        ),
    }
    for p in (50, 95, 99):
        rank = (p * len(samples) + 99) // 100
        metrics[f"p{p}_us"] = (samples[rank - 1], "us", MetricReport.LOWER_IS_BETTER)
    for name in INGEST_COUNTERS:
        metrics[name] = (after[name] - before[name], "", MetricReport.TEST_PARAM)
    for name, (value, unit, report) in metrics.items():
        zenbenchmark.record(name, value, unit, report)
    result = {
        "tenant": str(tenant),
        "timeline": str(timeline),
        "transactions": len(samples),
        "elapsed_ns": elapsed_ns,
        "wal_bytes": wal_bytes,
        "flush_lsn": [str(start), str(end)],
        "last_record_lsn": [str(ps_start), str(ps_end)],
        "counters": [before, after],
        "metrics": {name: measurement[0] for name, measurement in metrics.items()},
    }
    if held_layout:
        result.update(held_layout=held_layout, primary_layout=layout)
    (test_output_dir / "tp.json").write_text(json.dumps(result, indent=2) + "\n")
