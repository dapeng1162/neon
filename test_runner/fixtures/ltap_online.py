"""Online visibility with a serialized source writer and independent Iceberg readers."""

from __future__ import annotations

import json
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Event, Lock
from typing import TYPE_CHECKING

import pytest

from fixtures.ltap import LIMIT_NS, VisibilityProbe
from fixtures.ltap_incremental import _normalized, advance, reference_rows, register
from fixtures.ltap_open_reader import native_reader

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from psycopg2.extensions import cursor

    from fixtures.ltap_open_catalog import Catalog
    from fixtures.ltap_publish import Publisher
    from fixtures.neon_fixtures import Endpoint, NeonEnv, NeonEnvBuilder


def run_online(
    neon_env_builder: NeonEnvBuilder,
    target: tuple[Catalog, Publisher],
    test_output_dir: Path,
    seed: Callable[[NeonEnv], Endpoint],
    initial: list[tuple[int, str]],
    mutate: Callable[[cursor, dict[int, str], int], tuple[int, dict[str, int | str]]],
) -> None:
    neon_env_builder.num_safekeepers = 3
    neon_env_builder.safekeepers_enable_fsync = True
    env = neon_env_builder.init_start(initial_tenant_conf={"lsn_lease_length": "5m"})
    primary = seed(env)
    assert primary.safe_psql(
        "SELECT current_setting('fsync'),current_setting('synchronous_commit')"
    ) == [("on", "on")]
    catalog, unbound = target
    bootstrap_start = time.monotonic_ns()
    reg = register(env, primary, 32)
    writer = replace(unbound, source=reg.source)
    first = advance(env, reg, writer)
    assert first
    transactions: list[dict[str, int | str]] = []
    history: list[tuple[int, list[tuple[int, str]]]] = []
    timing: dict[str, int] = {
        "bootstrap_start_ns": bootstrap_start,
        "initial_lsn": first.state.lsn,
        "initial_snapshot": first.state.snapshot_id,
        "initial_rows": len(initial),
        "initial_bytes": sum(4 + len(value.encode()) for _, value in initial),
    }
    probe = VisibilityProbe("items", initial)
    lock = Lock()
    started = Event()
    count = 12
    observations: list[dict[str, int]] = []
    rows = dict(initial)

    def change(version: int) -> None:
        # Vary ordinary business data. No progress row, heartbeat or
        # supplemental flush is available to the publisher.
        with primary.cursor() as cur, lock:
            assert version == len(history) + 1
            ack, stats = mutate(cur, rows, version)
            expected = sorted(rows.items())
            history.append((ack, expected))
            transactions.append({"version": version, **stats})
            if version > 1:
                assert ack - history[-2][0] >= 1_000_000_000
            started.set()

    def record_commits(until: int) -> None:
        # Only the reader feeds the probe. A commit can finish between the
        # external query returning and the reader obtaining the lock.
        while len(probe.samples) < len(history):
            ack, expected = history[len(probe.samples)]
            if ack > until:
                break
            assert expected not in probe.expected
            probe.commit(len(probe.samples) + 1, expected, ack)

    def workload() -> None:
        for version in range(1, count + 1):
            if version > 1:
                time.sleep(1)
            change(version)

    def fail() -> None:
        timing["staged_failure_ns"] = time.monotonic_ns()
        raise TimeoutError("staged batch interrupted")

    def report() -> None:
        with lock:
            now = time.monotonic_ns()
            record_commits(now)
            data = probe.report(now)
            data["publications"] = observations
            data["transactions"] = transactions
            data["timing"] = timing
            (test_output_dir / "visibility.json").write_text(json.dumps(data, indent=2))

    try:
        with native_reader(catalog) as long, native_reader(catalog) as read:
            assert long("open") == read("fresh") == (first.state.snapshot_id, initial)

            timing["bootstrap_ns"] = time.monotonic_ns() - bootstrap_start
            previous = first.state

            def drain(limit: int) -> None:
                nonlocal previous
                deadline = time.monotonic() + 30
                while probe.visible < limit:
                    if time.monotonic() > deadline:
                        raise TimeoutError("external query deadline")
                    begin = time.monotonic_ns()
                    with lock:
                        record_commits(begin)
                        if probe.visible < len(probe.samples):
                            assert begin - probe.samples[probe.visible].acknowledged_ns <= LIMIT_NS
                    result = advance(env, reg, writer)
                    if result is None:
                        time.sleep(0.1)
                        continue
                    assert result.state.lsn > previous.lsn
                    assert result.state.snapshot_id != previous.snapshot_id
                    assert result.changes["wal_bytes"] == result.state.lsn - _normalized(
                        previous.lsn
                    )
                    snapshot, actual = read("fresh")
                    finished = time.monotonic_ns()
                    with lock:
                        record_commits(finished)
                        assert snapshot == result.state.snapshot_id
                        # Require one complete independently modelled table, even
                        # when an early key was deleted or a version overwritten.
                        (version,) = (
                            i for i, expected in enumerate(probe.expected) if expected == actual
                        )
                        probe.observe(version, actual, finished)
                        observations.append(
                            {
                                "parent_lsn": previous.lsn,
                                "lsn": result.state.lsn,
                                "completed_ns": finished,
                                "snapshot": snapshot,
                                "version": version,
                                "elapsed_ns": finished - begin,
                                "groups": len(result.groups),
                                "wal_bytes": result.changes["wal_bytes"],
                                "parquet_bytes": sum(
                                    result.state.sizes[g]
                                    for g, path in result.state.files.items()
                                    if previous.files.get(g) != path
                                ),
                            }
                        )
                    previous = result.state
                    report()

            with ThreadPoolExecutor(max_workers=1) as pool:
                job = pool.submit(workload)
                if not started.wait(5):
                    if job.done():
                        job.result()
                    pytest.fail("timed out waiting for the first commit")
                # The first cut may still be the registration cut. Wait for
                # the first real advance without adding any source writes.
                with pytest.raises(TimeoutError, match="staged batch interrupted"):
                    deadline = time.monotonic() + 10
                    while time.monotonic() < deadline:
                        if advance(env, reg, writer, before_commit=fail) is not None:
                            pytest.fail("injected failure did not reach the commit")
                        time.sleep(0.05)
                assert writer.load() == first.state
                assert read("fresh") == (first.state.snapshot_id, initial)
                timing["retry_ns"] = time.monotonic_ns()
                drain(count)
                job.result()
            assert any(0 < item["version"] < count for item in observations)
            assert long("close") == (first.state.snapshot_id, initial)
            time.sleep(1)
            change(count + 1)
            idle = time.monotonic() + 60
            drain(count + 1)
            probe.require_complete(time.monotonic_ns())
            time.sleep(max(0, idle - time.monotonic()))
            timing["idle_ns"] = time.monotonic_ns() - probe.samples[-1].acknowledged_ns
            assert timing["idle_ns"] >= 60_000_000_000
            assert len(probe.samples) == len(transactions) == count + 1
            assert (
                probe.samples[0].acknowledged_ns < timing["staged_failure_ns"] < timing["retry_ns"]
            )
            last = writer.load()
            assert last and read("fresh") == (last.snapshot_id, sorted(rows.items()))
        # Reopen every measured cut separately, outside the timed path.
        assert reference_rows(env, first.state.lsn) == initial
        for sample in observations:
            assert reference_rows(env, sample["lsn"]) == probe.expected[sample["version"]]
        env.stop()
        with native_reader(catalog) as fresh:
            assert fresh("fresh") == (last.snapshot_id, sorted(rows.items()))
    finally:
        report()
    probe.require_complete(time.monotonic_ns())
