"""One cold image, three reads and one read after a sparse commit."""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest
from fixtures.benchmark_fixture import MetricReport
from fixtures.ltap import catch_up
from fixtures.ltap_cache import configure, engine_trace, instance_trace, replicas, trace
from fixtures.ltap_guard import REPORT
from fixtures.ltap_rc import table_scans
from fixtures.utils import query_scalar

from performance.test_ltap_scan import _read_counts

if TYPE_CHECKING:
    from fixtures.benchmark_fixture import NeonBenchmarker
    from fixtures.neon_fixtures import NeonEnv

pytestmark = pytest.mark.skipif(os.getenv("LTAP_CACHE") != "1", reason="Private report benchmark")


def test_ltap_cache_costs(
    neon_simple_env: NeonEnv, zenbenchmark: NeonBenchmarker, test_output_dir: Path
) -> None:
    env = neon_simple_env
    limit = int(os.environ["LTAP_CACHE_LIMIT"])
    mode = os.environ["LTAP_CACHE_MODE"]
    code = os.environ["LTAP_CACHE_ARM"]
    primary, replica = replicas(
        env, limit=limit, tracking=None if code in "AB" else code in "RDFGHU"
    )
    amounts = [0] * 32
    for i in range(1, limit + 1):
        amounts[i % 32] += i % 97
    samples: list[dict[str, Any]] = []
    with (
        primary.cursor() as writer,
        replica.cursor() as monitor,
        replica.cursor(user="analyst") as reader,
    ):
        configure(reader, mode)
        if code == "O":
            assert query_scalar(reader, "SHOW ltap.report_mode") == "guard"
        reader.execute("""SELECT current_user, current_setting('transaction_isolation'),
            current_setting('shared_buffers'), current_setting('duckdb.threads'),
            current_setting('duckdb.max_memory')""")
        settings = reader.fetchone()
        assert settings == ("analyst", "read committed", "32MB", "2", "256MB")
        heap = query_scalar(monitor, "SELECT pg_relation_size('fact')")
        start_lsn = catch_up(writer, monitor)
        # Populate the LFC without opening a report or scanning as the analyst.
        assert query_scalar(monitor, "SELECT sum(amount) FROM fact") == sum(amounts)
        plan = query_scalar(reader, "EXPLAIN (FORMAT JSON) " + REPORT)[0]["Plan"]
        for phase in ("first", "repeat1", "repeat2", "repeat3", "changed"):
            if phase == "changed":
                keys = [1, limit // 2 + 1]
                t0 = time.monotonic_ns()
                writer.execute("UPDATE fact SET amount=mod(amount+1,97) WHERE id=ANY(%s)", (keys,))
                assert writer.rowcount == 2
                t1 = time.monotonic_ns()
                target = catch_up(writer, monitor)
                t2 = time.monotonic_ns()
                for i in keys:
                    amounts[i % 32] += 1 if i % 97 != 96 else -96
            before = _read_counts(monitor, reader)
            reader.connection.notices.clear()
            start = time.monotonic_ns()
            reader.execute(REPORT)
            rows = reader.fetchall()
            elapsed = time.monotonic_ns() - start
            assert rows == [(k, v * 528) for k, v in enumerate(amounts)]
            scans = table_scans(reader)
            bound = sum("LTAP bound report" in n for n in reader.connection.notices)
            assert len(scans) == 2 * int(mode == "guard") and bound == int(mode == "guard")
            stats: dict[str, int]
            if mode == "guard":
                assert all(any(f"FROM public.{t}" in n for n in scans) for t in ("fact", "weights"))
                action, stats = "guard", {}
            else:
                action, stats = trace(reader, mode)
            lifetime = {}
            if os.getenv("LTAP_CACHE_REUSE") == "1" and code in "HU":
                lifetime = instance_trace(reader)
                pid = reader.connection.get_backend_pid()
                status = Path(f"/proc/{pid}/status").read_text().splitlines()
                for name, field in (("VmRSS:", "rss_kib"), ("Threads:", "threads")):
                    (value,) = (line.split()[1] for line in status if line.startswith(name))
                    lifetime[field] = int(value)
            after = _read_counts(monitor, reader)
            samples.append(
                dict(
                    phase=phase,
                    elapsed_ns=elapsed,
                    rows=rows,
                    scans=scans,
                    bound=bound,
                    action=action,
                    stats=stats,
                    engine=engine_trace(reader, mode),
                    instance=lifetime,
                    before=before,
                    after=after,
                )
            )
            zenbenchmark.record(phase, elapsed / 1e6, "ms", MetricReport.LOWER_IS_BETTER)
    data = dict(
        arm=code,
        block=int(os.environ["LTAP_CACHE_BLOCK"]),
        limit=limit,
        mode=mode,
        tenant=str(env.initial_tenant),
        timeline=str(env.initial_timeline),
        settings=settings,
        heap_bytes=heap,
        plan=plan,
        samples=samples,
        update_ns=t1 - t0,
        replay_ns=t2 - t1,
        start_lsn=str(start_lsn),
        target=str(target),
    )
    (test_output_dir / "cache.json").write_text(json.dumps(data, indent=2) + "\n")
