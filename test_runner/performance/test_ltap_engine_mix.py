"""Compare identical primary streams with a native or Arrow replica reader."""

from __future__ import annotations

import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest
from fixtures.common_types import Lsn
from fixtures.ltap import REPLAY_MARKER, catch_up
from fixtures.ltap_cache import configure, engine_trace, trace
from fixtures.ltap_guard import REPORT, replica_settings, schema
from fixtures.ltap_rc import require_replica, table_scans
from fixtures.utils import USE_LFC, query_scalar, wait_until

from performance.test_ltap_baseline_tp import PRIMARY_LAYOUTS, measure_tp
from performance.test_ltap_guard_mix import _steady
from performance.test_ltap_mix import NO_CACHE

if TYPE_CHECKING:
    from collections.abc import Iterator

    from fixtures.benchmark_fixture import NeonBenchmarker
    from fixtures.neon_fixtures import NeonEnv, PgBin
    from psycopg2.extensions import cursor

pytestmark = pytest.mark.skipif(
    not os.getenv("LTAP_ENGINE_MIX"), reason="Dedicated PG17 replica mix"
)
GETPAGE_COUNTERS = (
    "getpage_sync_requests_total",
    "getpage_prefetch_requests_total",
    "getpage_wait_seconds_count",
    "getpage_wait_seconds_sum",
)
BLOCK_COUNTERS = ("heap_blks_read", "heap_blks_hit", "idx_blks_read", "idx_blks_hit")


def _prompt_barrier(
    writer: cursor, monitor: cursor, previous_lsn: Lsn | None = None
) -> dict[str, Any]:
    """Retry a short replay lag immediately, then resume 5 ms sleeps."""
    marker = query_scalar(writer, REPLAY_MARKER)
    if not isinstance(marker, str):
        raise ValueError("Missing replay marker")
    target = Lsn(marker)
    start = time.monotonic_ns()
    cpu_start = time.thread_time_ns()
    deadline = start + 20_000_000_000
    if (
        not int(target)
        or str(target) != marker
        or (previous_lsn is not None and target <= previous_lsn)
    ):
        raise ValueError("Invalid replay marker")
    polls: list[tuple[int, int, str, bool, int, int]] = []
    previous_end = start
    while True:
        sleep_ns = 0 if len(polls) < 8 else 5_000_000
        if sleep_ns:
            if time.monotonic_ns() + sleep_ns >= deadline:
                raise TimeoutError("No time for another replay poll")
            time.sleep(sleep_ns / 1e9)
        begin = time.monotonic_ns()
        if begin >= deadline:
            raise TimeoutError("Replay deadline expired before poll")
        replay = query_scalar(monitor, "SELECT pg_last_wal_replay_lsn()")
        end = time.monotonic_ns()
        if end > deadline:
            raise TimeoutError("Replay poll exceeded deadline")
        if not isinstance(replay, str):
            raise ValueError("Missing replay LSN")
        actual = Lsn(replay)
        if (
            not int(actual)
            or str(actual) != replay
            or (previous_lsn is not None and actual < previous_lsn)
        ):
            raise ValueError("Invalid replay LSN")
        previous_lsn = actual
        reached = actual >= target
        polls.append((begin, end, replay, reached, begin - previous_end, sleep_ns))
        previous_end = end
        if reached:
            break
    cpu_ns = time.thread_time_ns() - cpu_start
    stop = time.monotonic_ns()
    if stop > deadline:
        raise TimeoutError("Replay barrier exceeded deadline")
    return dict(
        target=marker,
        start_ns=start,
        elapsed_ns=stop - start,
        thread_cpu_ns=cpu_ns,
        attempts=len(polls),
        polls=[
            dict(
                start_ns=begin,
                end_ns=end,
                replay_lsn=lsn,
                target=marker,
                success=success,
                gap_ns=gap,
                sleep_ns=sleep,
            )
            for begin, end, lsn, success, gap, sleep in polls
        ],
    )


def _mappings(reader: int, monitor: int) -> dict[str, Any]:
    """Observe library mappings outside the timed queries, without issuing SQL."""

    def parent(pid: int) -> int:
        lines = Path(f"/proc/{pid}/status").read_text().splitlines()
        (ppid,) = (int(line.split()[1]) for line in lines if line.startswith("PPid:"))
        return ppid

    postmaster = parent(reader)
    assert postmaster == parent(monitor)
    lib = Path(os.environ["POSTGRES_DISTRIB_DIR"]) / "v17/lib/postgresql"
    processes = dict(postmaster=postmaster, reader=reader, monitor=monitor)
    result = {}
    for name, pid in processes.items():
        mapped = set()
        for line in Path(f"/proc/{pid}/maps").read_text().splitlines():
            parts = line.split(maxsplit=5)
            if len(parts) == 6:
                path = Path(parts[5])
                if path.name.startswith(
                    ("ltap_replica.", "ltap_engine_", "libduckdb.", "pg_duckdb.")
                ):
                    assert path.parent == lib, path
                    mapped.add(path.name)
        result[name] = dict(pid=pid, libraries=sorted(mapped))
    return result


def _writer_state(pending: cursor, observer: cursor) -> dict[str, Any]:
    """Read the writer's assigned XID and observe its horizon from another session."""
    assigned = query_scalar(pending, "SELECT pg_current_xact_id_if_assigned()::text")
    observer.execute("SELECT pg_stat_clear_snapshot()")
    observer.execute(
        """SELECT pid, state, backend_xid::text, backend_xmin::text,
                  pg_snapshot_xmin(pg_current_snapshot())::text
             FROM pg_stat_activity WHERE pid = %s""",
        (pending.connection.get_backend_pid(),),
    )
    ((pid, state, backend_xid, backend_xmin, snapshot_xmin),) = observer.fetchall()
    return dict(
        at_us=time.time_ns() // 1000,
        pid=pid,
        state=state,
        assigned_xid=assigned,
        backend_xid=backend_xid,
        backend_xmin=backend_xmin,
        snapshot_xmin=snapshot_xmin,
    )


def _visibility(monitor: cursor, start: int, *, pending: bool) -> dict[str, Any]:
    actual = query_scalar(monitor, "SELECT pg_last_wal_replay_lsn()")
    assert int(Lsn(actual)) and str(Lsn(actual)) == actual
    rows = query_scalar(monitor, "SELECT array_agg(i ORDER BY i) FROM warmup WHERE i < 0")
    assert rows == ([-2] if pending else [-2, -1])
    return dict(
        monitor_pid=monitor.connection.get_backend_pid(),
        start_us=start,
        end_us=time.time_ns() // 1000,
        replay_lsn=actual,
        rows=rows,
    )


def _visible_marker(
    writer: cursor, monitor: cursor, trace: dict[str, Any] | None = None, *, pending: bool = False
) -> dict[str, Any]:
    """Check replay and row visibility independently of the marker transaction."""
    start = trace["start_us"] if trace else time.time_ns() // 1000
    target = Lsn(trace["target"]) if trace else catch_up(writer, monitor)
    observation = _visibility(monitor, start, pending=pending)
    assert Lsn(observation["replay_lsn"]) >= target
    return dict(observation, target=str(target))


def _page_counters(cur: cursor) -> dict[str, Any]:
    cur.execute("""SELECT heap_blks_read, heap_blks_hit, idx_blks_read, idx_blks_hit
                     FROM pg_statio_user_tables WHERE relid='public.pgbench_accounts'::regclass""")
    (row,) = cur.fetchall()
    counters = dict(zip(BLOCK_COUNTERS, row, strict=True))
    cur.execute(
        "SELECT metric, value FROM neon_perf_counters WHERE metric = ANY(%s)",
        (list(GETPAGE_COUNTERS),),
    )
    counts = dict(cur.fetchall())
    assert counts.keys() == set(GETPAGE_COUNTERS)
    for name, value in counts.items():
        if name != "getpage_wait_seconds_sum":
            assert value.is_integer()
            value = int(value)
        counters[name] = value
    return counters


def test_ltap_engine_mix(
    neon_simple_env: NeonEnv, pg_bin: PgBin, zenbenchmark: NeonBenchmarker, test_output_dir: Path
) -> None:
    key = os.environ["LTAP_ENGINE_MIX"]
    steady = os.getenv("LTAP_ENGINE_STEADY") == "1"
    deferred = os.getenv("LTAP_ENGINE_DEFERRED") == "1"
    prompt_retry = os.getenv("LTAP_ENGINE_PROMPT_RETRY") == "1"
    release_writer = os.getenv("LTAP_ENGINE_RELEASE_WRITER") == "1"
    layout = os.getenv("LTAP_ENGINE_HELD_LAYOUT") or None
    if layout:
        assert (
            layout in PRIMARY_LAYOUTS
            and deferred
            and steady
            and prompt_retry
            and not release_writer
        )
    observe_writer = release_writer or layout is not None
    qualify = prompt_retry and observe_writer
    assert not prompt_retry or (deferred and (not steady or observe_writer))
    assert not release_writer or (deferred and steady)
    provider = "ltap_replica" if deferred else "pg_duckdb"
    assert USE_LFC and key in ("A", "B", "M", "N", "H")
    engine = key == "H"
    env = neon_simple_env
    primary_buffers, _ = PRIMARY_LAYOUTS[layout or "original"]
    config = [f"shared_buffers={primary_buffers}", "synchronous_commit=on"]
    begin = time.monotonic_ns()
    primary = env.endpoints.create_start("main", config_lines=config + NO_CACHE)
    startup = time.monotonic_ns() - begin
    begin = time.monotonic_ns()
    primary.safe_psql_many(
        [
            "CREATE ROLE ltap_analytics NOLOGIN",
            "CREATE ROLE analyst LOGIN IN ROLE ltap_analytics",
        ]
    )
    role_ns = time.monotonic_ns() - begin
    primary.safe_psql_many(
        [
            "CREATE EXTENSION neon",
            *schema(),
            "INSERT INTO fact SELECT i,i%32,i%97 FROM generate_series(1,65536) i",
            "INSERT INTO weights SELECT i%32,i/32+1 FROM generate_series(0,1023) i",
            "ANALYZE fact",
            "ANALYZE weights",
            "GRANT SELECT ON fact,weights TO analyst",
            "CREATE TABLE warmup(i int)",
        ]
    )
    output = test_output_dir / "engine.json"
    installed = "SELECT EXISTS(SELECT FROM pg_extension WHERE extname='pg_duckdb')"
    with primary.cursor() as writer:
        preload = query_scalar(writer, "SHOW shared_preload_libraries")
        assert "pg_duckdb" not in preload and "ltap_replica" not in preload
        assert not query_scalar(writer, installed)
    data: dict[str, Any] = dict(
        format_version=5 if qualify else 4 if release_writer else 3 if prompt_retry else 2,
        arm=key,
        profile="steady" if steady else "core",
        provider=provider,
        block=int(os.environ["LTAP_ENGINE_BLOCK"]),
        tenant=str(env.initial_tenant),
        timeline=str(env.initial_timeline),
        primary_ns=startup,
        role_ns=role_ns,
        writer_preload=preload,
        extension_ns=0,
    )
    if prompt_retry:
        data["retry_policy"] = "prompt-retry"
    if release_writer:
        data["writer_policy"] = "release-writer"
    if layout:
        data.update(format_version=6, held_layout=layout, writer_policy="held-writer")

    def accounts() -> None:
        if observe_writer:
            with primary.cursor() as cur:
                cur.execute("SELECT pg_stat_clear_snapshot()")
                stats = query_scalar(
                    cur,
                    """SELECT row_to_json(s) FROM (
                           SELECT relid AS oid, n_dead_tup, n_tup_upd, n_tup_hot_upd,
                                  n_tup_newpage_upd, pg_relation_size(relid) AS heap_bytes,
                                  pg_indexes_size(relid) AS index_bytes,
                                  vacuum_count, autovacuum_count, analyze_count, autoanalyze_count,
                                  pg_snapshot_xmin(pg_current_snapshot())::text AS snapshot_xmin
                             FROM pg_stat_user_tables
                            WHERE relid = 'public.pgbench_accounts'::regclass
                       ) s""",
                )
                if layout:
                    stats.update(_page_counters(cur))
                data.setdefault("accounts", []).append(dict(stats, at_us=time.time_ns() // 1000))

    def maintenance() -> dict[str, list[int]]:
        with primary.cursor() as cur:
            assert query_scalar(cur, "SHOW autovacuum") == "on"
            cur.execute("""SELECT relname, vacuum_count, autovacuum_count, autoanalyze_count
                            FROM pg_stat_user_tables
                            WHERE schemaname = 'public' AND relname IN ('fact','weights')""")
            return {name: [vacuum, auto, analyze] for name, vacuum, auto, analyze in cur.fetchall()}

    if steady:
        # Complete maintenance on the two static relations before measuring
        # unrelated writes. Leave autovacuum on, including for pgbench.
        with primary.cursor() as cur:
            cur.execute("VACUUM (ANALYZE) public.fact, public.weights")
            assert cur.statusmessage == "VACUUM"
            cur.execute("SELECT pg_stat_force_next_flush()")
        data["maintenance"] = [maintenance()]

    def save() -> None:
        if layout:
            tp = json.loads((test_output_dir / "tp.json").read_text())
            data["primary_layout"] = tp["primary_layout"]
            initial, final = data["accounts"]
            data["page_deltas"] = {
                name: final[name] - initial[name] for name in (*BLOCK_COUNTERS, *GETPAGE_COUNTERS)
            }
        if steady:
            data["maintenance"].append(maintenance())
        output.write_text(json.dumps(data, indent=2) + "\n")

    if key in ("A", "B"):
        measure_tp(primary, pg_bin, zenbenchmark, test_output_dir, held_layout=layout)
        if steady:
            accounts()
            _steady(primary, pg_bin, test_output_dir, nullcontext())
            accounts()
        save()
        return

    settings = [
        "shared_buffers=32MB",
        "synchronous_commit=on",
        "neon.max_file_cache_size=256MB",
        "neon.file_cache_size_limit=256MB",
        "neon.running_xacts_overflow_policy=wait",
    ]
    if engine:
        guard = replica_settings(env)
        if deferred:
            guard[guard.index("shared_preload_libraries='neon,pg_duckdb'")] = (
                "shared_preload_libraries='neon,ltap_replica'"
            )
        settings += [*guard, "ltap.track_pages=on", "ltap.replica_reports=on"]
    begin = time.monotonic_ns()
    replica = env.endpoints.new_replica_start(primary, config_lines=settings)
    data["replica_ns"] = time.monotonic_ns() - begin
    samples: list[dict[str, Any]] = []
    expected = [0] * 32
    for i in range(1, 65537):
        expected[i % 32] += i % 97 * 528

    # Do not warm the monitor with a SET or SHOW before the timed barriers.
    monitor_cursor = (
        replica.cursor(options="-cstatement_timeout=5s") if qualify else replica.cursor()
    )
    with (
        primary.cursor() as writer,
        primary.cursor() as pending,
        monitor_cursor as monitor,
        replica.cursor(user="analyst") as reader,
    ):
        previous_lsn = None

        def prompt(phase: str) -> dict[str, Any]:
            nonlocal previous_lsn
            start = time.time_ns() // 1000
            auxiliary = phase not in ("first", "repeat")
            if auxiliary:
                flushed = query_scalar(writer, "SELECT pg_current_wal_flush_lsn()")
                assert int(Lsn(flushed)) and str(Lsn(flushed)) == flushed
            trace = _prompt_barrier(writer, monitor, previous_lsn)
            trace.update(
                phase=phase,
                monitor_pid=monitor.connection.get_backend_pid(),
                start_us=start,
                end_us=time.time_ns() // 1000,
            )
            previous_lsn = Lsn(trace["polls"][-1]["replay_lsn"])
            if auxiliary:
                assert Lsn(flushed) < Lsn(trace["target"])
                trace["flush_lsn"] = flushed
                data.setdefault("catchups", []).append(trace)
            return trace

        def synchronize(phase: str) -> None:
            if qualify:
                prompt(phase)
            else:
                catch_up(writer, monitor)

        def barrier() -> dict[str, Any]:
            polls: list[tuple[int, int, str | None, bool]] = []
            target = Lsn(query_scalar(writer, REPLAY_MARKER))
            start = time.monotonic_ns()

            def replayed() -> None:
                begin = time.monotonic_ns()
                try:
                    replay = query_scalar(monitor, "SELECT pg_last_wal_replay_lsn()")
                except Exception:
                    polls.append((begin, time.monotonic_ns(), None, False))
                    raise
                end = time.monotonic_ns()
                try:
                    assert replay is not None and Lsn(replay) >= target
                except Exception:
                    polls.append((begin, end, replay, False))
                    raise
                polls.append((begin, end, replay, True))

            wait_until(replayed, interval=0.005, timeout=20)
            result: dict[str, Any] = dict(
                target=str(target), elapsed_ns=time.monotonic_ns() - start
            )
            # No formatting, disk I/O or additional SQL in the measured interval.
            result.update(
                start_ns=start,
                attempts=len(polls),
                polls=[
                    dict(
                        start_ns=begin,
                        end_ns=end,
                        replay_lsn=lsn,
                        target=str(target),
                        success=success,
                    )
                    for begin, end, lsn, success in polls
                ],
            )
            return result

        if qualify:
            data["barriers"] = [prompt("first"), prompt("repeat")]
            data["monitor"] = dict(
                pid=monitor.connection.get_backend_pid(),
                isolation=query_scalar(monitor, "SHOW transaction_isolation"),
                timeout=query_scalar(monitor, "SHOW statement_timeout"),
            )
            assert monitor.connection.autocommit
            assert data["monitor"]["isolation"] == "read committed"
            assert data["monitor"]["timeout"] == "5s"
        elif prompt_retry:
            data["barriers"] = [_prompt_barrier(writer, monitor) for _ in range(2)]
        else:
            data["barriers"] = [barrier(), barrier()]
        require_replica(monitor, replica, 256 * 1024 * 1024)
        if layout:
            data["replica_layout"] = query_scalar(
                monitor,
                """
                SELECT json_build_object(
                    'shared_buffers_bytes', pg_size_bytes(current_setting('shared_buffers')),
                    'lfc_bytes', pg_size_bytes(current_setting('neon.file_cache_size_limit'))
                )""",
            )
            assert data["replica_layout"] == dict(
                shared_buffers_bytes=32 << 20, lfc_bytes=256 << 20
            )
        assert not query_scalar(monitor, installed)
        data["reader_preload"] = query_scalar(monitor, "SHOW shared_preload_libraries")
        assert ("pg_duckdb" in data["reader_preload"]) == (engine and not deferred)
        assert ("ltap_replica" in data["reader_preload"]) == (engine and deferred)
        assert query_scalar(reader, "SHOW transaction_isolation") == "read committed"
        reader.execute("SET statement_timeout='60s'")
        if engine:
            configure(reader, "duck_delta")
            for setting, value in (
                ("duckdb.threads", "2"),
                ("duckdb.max_memory", "256MB"),
                ("ltap.replica_reports", "on"),
                ("ltap.track_pages", "on"),
            ):
                assert query_scalar(reader, f"SHOW {setting}") == value
        writer.execute("""DO $$ BEGIN FOR i IN 1..1025 LOOP
            INSERT INTO warmup VALUES(i); COMMIT;
            END LOOP; END $$""")
        synchronize("warmup")
        assert query_scalar(monitor, "SELECT count(*) FROM warmup") == 1025

        def observe(stage: str) -> None:
            if deferred and engine:
                data.setdefault("mappings", {})[stage] = _mappings(
                    reader.connection.get_backend_pid(), monitor.connection.get_backend_pid()
                )

        observe("before_plan")
        plan = query_scalar(reader, "EXPLAIN (FORMAT JSON) " + REPORT)[0]["Plan"]
        observe("after_plan")
        assert plan.get("Custom Plan Provider") == ("LTAPReport" if engine else None)
        data["plan"] = plan

        def report(phase: str) -> None:
            reader.connection.notices.clear()
            start_us = time.time_ns() // 1000
            start = time.monotonic_ns()
            reader.execute(REPORT)
            rows = reader.fetchall()
            elapsed = time.monotonic_ns() - start
            end_us = time.time_ns() // 1000
            assert rows == list(enumerate(expected)) and not table_scans(reader)
            action, stats = trace(reader, "duck_delta") if engine else ("native", {})
            metrics = engine_trace(reader, "duck_delta" if engine else "native")
            samples.append(
                dict(
                    phase=phase,
                    client=0,
                    start_us=start_us,
                    end_us=end_us,
                    elapsed_ns=elapsed,
                    action=action,
                    stats=stats,
                    engine=metrics,
                    rows=rows,
                )
            )

        def held_state() -> dict[str, Any]:
            state = _writer_state(pending, writer)
            assert state["pid"] == data["writer_pid"]
            assert state["assigned_xid"] == state["backend_xid"] == data["xid"]
            assert state["state"] == "idle in transaction"
            if layout:
                assert state["snapshot_xmin"] == data["xid"]
            return state

        def commit_writer() -> None:
            release = data["release"]
            release["commit_start_us"] = time.time_ns() // 1000
            pending.execute("COMMIT")
            release["commit_end_us"] = time.time_ns() // 1000
            assert pending.statusmessage == "COMMIT"

        def check_idle() -> None:
            state = _writer_state(pending, writer)
            assert state["pid"] == data["writer_pid"] and state["state"] == "idle"
            assert state["assigned_xid"] is None and state["backend_xid"] is None
            if qualify:
                assert state["backend_xmin"] is None
                assert int(data["xid"]) < int(state["snapshot_xmin"]) <= 0xFFFFFFFF
            data["release"]["released"] = state

        # The bulk pgbench initialization can lap the entire page ring.
        # Build the first image after seeding and before measured writes.
        def prepare() -> None:
            synchronize("image")
            report("first")
            observe("after_first")
            report("repeat")
            pending.execute("BEGIN")
            pending.execute("INSERT INTO warmup VALUES (-1)")
            xid = query_scalar(pending, "SELECT pg_current_xact_id()::text")
            writer.execute("INSERT INTO warmup VALUES (-2)")
            synchronize("pending")
            rows = query_scalar(monitor, "SELECT array_agg(i) FROM warmup WHERE i<0")
            assert rows == [-2]
            if qualify:
                data["catchups"][-1]["rows"] = rows
            data["xid"] = xid
            if observe_writer:
                data["writer_pid"] = pending.connection.get_backend_pid()
                data["release"] = {}
                if layout:
                    data["release"]["before"] = held_state()
            report("pending")

        @contextmanager
        def mix(phase: str) -> Iterator[None]:
            stop = threading.Event()
            window = dict(start_us=time.time_ns() // 1000, pid=reader.connection.get_backend_pid())

            def repeat() -> None:
                due = time.monotonic() + 0.1
                sent = 0
                while not stop.wait(max(0, due - time.monotonic())):
                    report(phase)
                    sent += 1
                    # Finishing the WAL ingest check can outlast pgbench.
                    # No extra reports are due after the final 59.6 s slot.
                    if qualify and phase == "steady" and sent == 120:
                        return
                    due += 0.5

            with ThreadPoolExecutor(max_workers=1) as pool:
                job = pool.submit(repeat)
                try:
                    yield
                finally:
                    stop.set()
                    job.result(timeout=65)
                    window["end_us"] = time.time_ns() // 1000
                    data[phase] = window

        measure_tp(
            primary,
            pg_bin,
            zenbenchmark,
            test_output_dir,
            mix("mixed"),
            after_warmup=prepare,
            held_layout=layout,
        )
        assert query_scalar(pending, "SELECT pg_current_xact_id()::text") == data["xid"]
        if observe_writer:
            data["release"]["held"] = held_state()
        if release_writer:
            commit_writer()
            data["release"]["marker"] = _visible_marker(
                writer, monitor, prompt("release") if qualify else None
            )
            check_idle()
        elif layout:
            data["release"]["marker"] = _visible_marker(
                writer, monitor, prompt("held"), pending=True
            )
        if steady:
            # Keep the same reader and its image. No markers inside the timed stream.
            def replayed_lsn() -> str:
                return str(Lsn(query_scalar(monitor, "SELECT pg_last_wal_replay_lsn()")))

            accounts()
            before = replayed_lsn()
            _steady(primary, pg_bin, test_output_dir, mix("steady"))
            data["steady_replay"] = [before, replayed_lsn()]
            accounts()
            if not release_writer:
                data["steady_xid"] = query_scalar(pending, "SELECT pg_current_xact_id()::text")
                assert data["steady_xid"] == data["xid"]
        if layout:
            data["release"]["after"] = held_state()
            data["release"]["pending"] = _visibility(monitor, time.time_ns() // 1000, pending=True)
            commit_writer()
        if observe_writer:
            data["resolved_marker"] = _visible_marker(
                writer, monitor, prompt("final") if qualify else None
            )
            data["resolved_lsn"] = data["resolved_marker"]["target"]
            if layout:
                check_idle()
        else:
            pending.execute("COMMIT")
            data["resolved_lsn"] = str(catch_up(writer, monitor))
            assert query_scalar(monitor, "SELECT count(*) FROM warmup WHERE i<0") == 2
        report("resolved")
    data["samples"] = samples
    save()
