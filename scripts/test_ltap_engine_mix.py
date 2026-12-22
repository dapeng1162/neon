"""Reject plausible but incomplete replica-only mixed workload records."""

from __future__ import annotations

import argparse
import json
import re
import sys
import tempfile
from copy import deepcopy
from itertools import pairwise
from pathlib import Path
from typing import Any
from unittest.mock import Mock, patch

from ltap_engine_mix import (
    FORMAT_VERSION,
    HELD_LAYOUTS,
    HELD_VERSION,
    PAGE_COUNTERS,
    PROMPT_VERSION,
    QUALIFIED_VERSION,
    RELEASE_VERSION,
    check_accounts,
    check_barrier_clocks,
    check_barriers,
    check_initialization,
    check_layout,
    check_pages,
    check_release,
    compare,
    profile_version,
    read,
    summarize,
    values,
)


def check_prompt() -> None:
    """Drive the actual client loop across the 8th and 9th query boundary."""
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "test_runner"))
    try:
        from fixtures.ltap import REPLAY_MARKER
        from performance import test_ltap_engine_mix as collector
    finally:
        sys.path.pop(0)

    def exercise(
        count: int, fault: str = "", error: type[Exception] | None = None
    ) -> dict[str, Any]:
        now = 1
        attempts = 0
        writer, monitor, clock = Mock(), Mock(), Mock()

        def query(cur: Any, sql: str) -> str | None:
            nonlocal attempts, now
            if cur is writer:
                assert sql == REPLAY_MARKER and attempts == 0
                if fault == "null_marker":
                    return None
                return "0/3"
            assert cur is monitor and sql == "SELECT pg_last_wal_replay_lsn()"
            attempts += 1
            assert attempts <= count
            now += 100
            if fault == "regression":
                return "0/2" if attempts == 1 else "0/1"
            if attempts < count:
                return "0/1"
            if fault == "sql":
                raise RuntimeError("SQL failed")
            if fault == "null":
                return None
            if fault in ("0/0", "0/ZZ", "0/100000000"):
                return fault
            if fault == "before_sleep":
                now = 20_000_000_000 - 4_999_999
                return "0/1"
            if fault == "oversleep":
                return "0/1"
            if fault == "late":
                now = 20_000_000_002
            return "0/3"

        def sleep(seconds: float) -> None:
            nonlocal now
            assert attempts >= 8 and seconds == 0.005
            now += 20_000_000_000 if fault == "oversleep" else 5_000_000

        clock.sleep.side_effect = sleep
        clock.monotonic_ns.side_effect = lambda: now
        clock.thread_time_ns.side_effect = [10, 11]
        with (
            patch.object(collector, "time", clock),
            patch.object(collector, "query_scalar", side_effect=query) as execute,
        ):
            try:
                trace = collector._prompt_barrier(writer, monitor)
            except (TimeoutError, ValueError, RuntimeError) as exc:
                if error is None or not isinstance(exc, error):
                    raise
                trace = {}
            else:
                if error:
                    raise ValueError(f"Expected a client failure on {fault}")
            assert execute.call_count == count + 1 and attempts == count
            assert clock.sleep.call_count == max(0, count - 8) + int(fault == "oversleep")
        return trace

    for count in (1, 8, 9, 10):
        trace = exercise(count)
        check_barriers([trace], PROMPT_VERSION, 4)
        assert trace["attempts"] == count and trace["thread_cpu_ns"] == 1
    for invalid in ("null", "0/0", "0/ZZ", "0/100000000"):
        exercise(1, invalid, ValueError)
    exercise(0, "null_marker", ValueError)
    exercise(1, "sql", RuntimeError)
    exercise(1, "late", TimeoutError)
    exercise(2, "regression", ValueError)
    exercise(8, "before_sleep", TimeoutError)
    exercise(8, "oversleep", TimeoutError)

    for index, fields in (
        (7, dict(sleep_ns=5_000_000)),
        (8, dict(sleep_ns=0)),
        (8, dict(gap_ns=4_999_999, start_ns=trace["polls"][8]["start_ns"] - 1)),
        (9, dict(gap_ns=4_999_999, start_ns=trace["polls"][9]["start_ns"] - 1)),
    ):
        changed = deepcopy(trace)
        changed["polls"][index].update(fields)
        try:
            check_barriers([changed], PROMPT_VERSION, 4)
        except ValueError:
            continue
        raise ValueError(f"Accepted invalid retry at poll {index + 1}")
    print("Checked prompt retries, deadlines, SQL failures and invalid LSNs")


def check_polling() -> None:
    # Real smoke runs can reach both targets on the first poll. Exercise a
    # retry exactly at the 5 ms boundary and one with scheduling delay.
    def poll(start: int, actual: int, target: int) -> dict[str, Any]:
        return dict(
            start_ns=start,
            end_ns=start + 1,
            replay_lsn=f"0/{actual}",
            target=f"0/{target}",
            success=actual >= target,
        )

    first = dict(
        target="0/3",
        start_ns=1,
        elapsed_ns=10_000_010,
        attempts=3,
        polls=[poll(2, 1, 3), poll(5_000_003, 2, 3), poll(10_000_004, 3, 3)],
    )
    repeat = dict(
        target="0/5",
        start_ns=11_000_000,
        elapsed_ns=5_000_010,
        attempts=2,
        polls=[poll(11_000_001, 4, 5), poll(16_000_003, 5, 5)],
    )
    check_barriers([first, repeat], FORMAT_VERSION, 6)
    changes: list[tuple[list[str | int], Any]] = [
        ([0, "attempts"], True),
        ([0, "attempts"], 2),
        ([0, "start_ns"], 3),
        ([0, "elapsed_ns"], 10_000_003),
        ([1, "start_ns"], 10_000_000),
        ([0, "polls", 0, "end_ns"], 2),
        ([0, "polls", 1, "start_ns"], 5_000_002),
        ([0, "polls", 1, "replay_lsn"], "0/0"),
        ([0, "polls", 1, "replay_lsn"], None),
        ([0, "polls", 1, "replay_lsn"], "0/ZZ"),
        ([0, "polls", 1, "target"], "0/4"),
        ([0, "polls", 1, "success"], True),
        ([0, "polls", 1], poll(5_000_003, 3, 3)),
        ([1, "polls", 0, "replay_lsn"], "0/2"),
        ([1, "polls", 1], poll(16_000_003, 4, 5)),
        ([1, "polls", 1, "success"], 1),
        ([1, "polls", 1, "replay_lsn"], "0/7"),
        (
            [1],
            dict(repeat, elapsed_ns=20_000_000_002, attempts=1, polls=[poll(20_011_000_001, 5, 5)]),
        ),
    ]
    for path, replacement in changes:
        changed = deepcopy([first, repeat])
        item: Any = changed
        for key in path[:-1]:
            item = item[key]
        item[path[-1]] = replacement
        try:
            check_barriers(changed, FORMAT_VERSION, 6)
        except ValueError:
            continue
        raise ValueError(f"Accepted corrupt replay poll at {path}")
    print(f"Rejected {len(changes)} invalid replay traces")


def check_steady_metrics() -> None:
    runs = {
        metric: {key: [100.0] * 4 for key in "ABMNH"}
        for metric in ("steady.tps", "steady.ingest_bytes_per_second", "steady.p99_us")
    }
    runs["steady_ms"] = {"H": [50.0] * 4, "M": [100.0] * 4, "N": [100.0] * 4}
    if compare(runs, False)["failures"]:
        raise ValueError("Rejected valid steady controls")
    for metric, regression in (
        ("steady.tps", 79.0),
        ("steady.ingest_bytes_per_second", 79.0),
        ("steady.p99_us", 121.0),
        ("steady_ms", 100.0),
    ):
        changed = deepcopy(runs)
        changed[metric]["H"] = [regression] * 4
        failures = compare(changed, False)["failures"]
        if len(failures) != 2 or not all(message.startswith(metric) for message in failures):
            raise ValueError(f"Incorrect comparisons for {metric}")


def check_long(directory: Path, data: dict[str, Any], deferred: bool) -> None:
    # Keep all original evidence intact, including the raw completion logs.
    timed = json.loads((directory / "long.json").read_text())
    with tempfile.TemporaryDirectory() as tmp:
        case = Path(tmp)
        for name in ("tp.json", "pgbench_*.stdout", "pgbench_*.stderr", "txn.*", "steady.*"):
            for path in directory.glob(name):
                (case / path.name).symlink_to(path.resolve())
        for field, bad in (
            ("tenant", data["timeline"]),
            ("timeline", data["tenant"]),
            ("flush_lsn", ["0/1", timed["flush_lsn"][1]]),
            ("last_record_lsn", ["0/1", timed["last_record_lsn"][1]]),
            ("elapsed_ns", 59_999_999_999),
            ("transactions", timed["transactions"] - 1),
            ("metrics", dict(timed["metrics"], tps=0)),
        ):
            (case / "long.json").write_text(json.dumps({**timed, field: bad}))
            try:
                values(
                    case,
                    data,
                    "H",
                    1,
                    True,
                    deferred,
                    data.get("format_version", 1),
                    data.get("held_layout"),
                )
            except ValueError:
                continue
            raise ValueError(f"Accepted corrupted steady workload {field}")


def check_timing(directory: Path, data: dict[str, Any], deferred: bool) -> None:
    timed = json.loads((directory / "long.json").read_text())
    starts = [s["start_us"] for s in data["samples"] if s["phase"] == "steady"]
    (raw,) = directory.glob("steady.*")
    (stdout,) = [
        p
        for p in directory.glob("pgbench_*.stdout")
        if "--random-seed=42 -T60 -l " in p.read_text()
    ]
    original = stdout.read_text()
    with tempfile.TemporaryDirectory() as tmp:
        case = Path(tmp)
        for pattern in ("tp.json", "pgbench_*.stdout", "pgbench_*.stderr", "txn.*"):
            for path in directory.glob(pattern):
                if path != stdout:
                    (case / path.name).symlink_to(path.resolve())
        log = case / raw.name
        result = case / stdout.name
        result.write_text(original)
        (case / "long.json").write_text(json.dumps(timed))

        def reject(reason: str) -> None:
            try:
                values(
                    case,
                    data,
                    "H",
                    1,
                    True,
                    deferred,
                    data.get("format_version", 1),
                    data.get("held_layout"),
                )
            except ValueError as exc:
                if str(exc) != reason:
                    raise
                return
            raise ValueError(f"Accepted corrupt timestamps despite {reason}")

        # Keep all four sequences, latency values, row count and WAL intact.
        with raw.open() as source:
            first = next(source).split()
        origin = int(first[4]) * 1_000_000 + int(first[5])
        for change, reason in (
            ("compress", "Incorrect steady transaction span"),
            ("reverse", "Out-of-order steady client timestamps"),
            ("shift", "Steady report started outside a transaction"),
            ("gap", "Steady report started outside a transaction"),
        ):
            with raw.open() as source, log.open("w") as target:
                for i, line in enumerate(source):
                    client, seq, latency, script, sec, us = map(int, line.split())
                    end = sec * 1_000_000 + us
                    if change == "compress":
                        end = origin + 156_000 * i // timed["transactions"]
                    elif change == "reverse" and client == 0 and seq == 100:
                        end = origin
                    elif change == "shift":
                        end += 1_000_000
                    elif change == "gap" and starts[60] <= end < starts[61]:
                        end = starts[60] - 1
                    sec, us = divmod(end, 1_000_000)
                    target.write(f"{client} {seq} {latency} {script} {sec} {us}\n")
            reject(reason)

        log.write_bytes(raw.read_bytes())
        result.write_text(original.replace("duration: 60 s", "duration: 59 s"))
        reject("Incorrect steady duration")
        result.write_text(
            re.sub(
                r"initial connection time = [\d.]+", "initial connection time = 61000.000", original
            )
        )
        reject("Inconsistent steady alarm or elapsed time")
        # A shorter run with consistent printed and recorded TPS must fail too.
        rate = f"{timed['transactions'] / 59:.6f}"
        result.write_text(re.sub(r"tps = [\d.]+", f"tps = {rate}", original))
        timed["metrics"]["tps"] = float(rate)
        (case / "long.json").write_text(json.dumps(timed))
        reject("Inconsistent steady alarm or elapsed time")
    print("Rejected seven malformed steady clocks and transaction logs")


def check_pure_controls(data: dict[str, Any]) -> None:
    # The CI smoke collects H only. Exercise the A/B schema independently
    # with one read-side field at a time from that same cell.
    mixed = {
        "replica_ns",
        "reader_preload",
        "plan",
        "barriers",
        "catchups",
        "mappings",
        "monitor",
        "samples",
        "release",
        "writer_pid",
        "xid",
        "mixed",
        "steady",
        "steady_replay",
        "resolved_lsn",
        "resolved_marker",
    }
    if data["format_version"] == HELD_VERSION:
        mixed.update(("steady_xid", "replica_layout"))
    for arm in ("A", "B"):
        control = {k: v for k, v in data.items() if k not in mixed}
        control["arm"] = arm
        check_release(control, {}, {})
        for field in sorted(mixed):
            try:
                check_release({**control, field: data[field]}, {}, {})
            except ValueError:
                continue
            raise ValueError(f"Accepted {field} in pure TP control {arm}")
    print(f"Rejected {len(mixed)} mixed fields in each pure TP control")


def shifted_trace(trace: dict[str, Any], delta: int) -> dict[str, Any]:
    """Keep every individual duration and polling gap intact while moving the entire wait."""
    changed = deepcopy(trace)
    changed["start_ns"] += delta
    for poll in changed["polls"]:
        poll["start_ns"] += delta
        poll["end_ns"] += delta
    return changed


def check_clock_boundaries() -> None:
    # Each end falls on the last ns of its truncated wall timestamp.
    # The two successive gaps have exactly enough room for the streams.
    traces: list[dict[str, Any]] = [
        dict(start_us=100 + i * 10, end_us=101 + i * 10, start_ns=1 + i * 10000, elapsed_ns=1999)
        for i in range(7)
    ]
    check_barrier_clocks(traces, 8001, 8001)
    for mixed, steady in ((8002, 8001), (8001, 8002)):
        try:
            check_barrier_clocks(traces, mixed, steady)
        except ValueError:
            continue
        raise ValueError("Accepted a stream longer than the gap between waits")
    traces[0]["start_ns"] += 1
    try:
        check_barrier_clocks(traces, 8001, 8001)
    except ValueError:
        return
    raise ValueError("Accepted disjoint wall clock offsets")


def check_held_inputs(directory: Path, data: dict[str, Any]) -> None:
    layout = data["held_layout"]
    for flags in (
        (False, True, True, False, layout),
        (True, False, True, False, layout),
        (True, True, False, False, layout),
        (True, True, True, True, layout),
        (True, True, True, False, "custom"),
    ):
        try:
            profile_version(*flags)
        except ValueError:
            continue
        raise ValueError(f"Accepted invalid held writer flags {flags}")

    (init,) = [p for p in directory.glob("pgbench_*.stderr") if "pgbench -i " in p.read_text()]
    raw = init.read_text()
    option = {"original": "", "buffers": "", "hot": " -F10", "ff30": " -F30"}[layout]
    invalid_options = ("", " -F10", " -F30", " -F100", " -F30 -F30", " -F10 -F30", " -F30 -F10")
    with tempfile.TemporaryDirectory() as tmp:
        case = Path(tmp)
        for stdout in directory.glob("pgbench_*.stdout"):
            (case / stdout.name).write_bytes(stdout.read_bytes())
        for bad in (
            "",
            raw.replace("-s1 ", "-s2 "),
            raw.replace("-I dtGvp", "-I dtGvp -F90"),
            raw.replace("done in ", "incomplete "),
            *(
                raw.replace(f"-I dtGvp{option} ", f"-I dtGvp{bad_option} ", 1)
                for bad_option in invalid_options
                if bad_option != option
            ),
        ):
            (case / init.name).write_text(bad)
            try:
                check_initialization(case, HELD_LAYOUTS[layout][1])
            except ValueError:
                continue
            raise ValueError("Accepted corrupted initialization evidence")
        (case / init.name).write_text(raw)
        check_initialization(case, HELD_LAYOUTS[layout][1])
        for duration in ("-t2500", "-T60"):
            (path,) = [p for p in case.glob("pgbench_*.stdout") if duration in p.read_text()]
            original = path.read_text()
            for invalid in (
                re.sub(r" port=\d+", " port=0", original, count=1),
                original.replace("/pgbench -N", "/different/pgbench -N"),
            ):
                path.write_text(invalid)
                try:
                    check_initialization(case, HELD_LAYOUTS[layout][1])
                except ValueError:
                    continue
                raise ValueError(f"Accepted inconsistent pgbench command for {duration}")
            path.write_text(original)

    # Even mutually consistent copies of the measured reloptions must
    # agree with the chosen profile and the independent pgbench log.
    tp = json.loads((directory / "tp.json").read_text())
    for factor in (10, 30, 100):
        if factor == HELD_LAYOUTS[layout][1]:
            continue
        wrong = dict(data["primary_layout"], reloptions=[f"fillfactor={factor}"])
        try:
            check_layout(
                directory, dict(data, primary_layout=wrong), dict(tp, primary_layout=wrong)
            )
        except ValueError:
            continue
        raise ValueError(f"Accepted fillfactor {factor} in {layout}")

    # A cache-resident interval can have zero getpage waits. Even a
    # counted wait can take zero microseconds on a prefetch hit.
    first, last = deepcopy(data["accounts"])
    deltas = data["page_deltas"].copy()
    wait = "getpage_wait_seconds_sum"
    count = "getpage_wait_seconds_count"
    for name in (wait, count):
        last[name] = first[name]
        deltas[name] = last[name] - first[name]
    check_pages([first, last], deltas)
    last[count] += 1
    deltas[count] += 1
    check_pages([first, last], deltas)
    for name in ("heap_blks_read", "heap_blks_hit"):
        last[name] = first[name] + 1
        deltas[name] = 1
    try:
        check_pages([first, last], deltas)
    except ValueError:
        return
    raise ValueError("Accepted fewer heap accesses than account updates")


def held_changes(data: dict[str, Any]) -> list[tuple[list[str | int], Any]]:
    release = data["release"]
    accounts = data["accounts"]
    changes: list[tuple[list[str | int], Any]] = [
        (["format_version"], QUALIFIED_VERSION),
        (["writer_policy"], "release-writer"),
        (["primary_layout", "shared_buffers_bytes"], 64 << 20),
        (["primary_layout", "lfc_bytes"], 256 << 20),
        (["primary_layout", "reloptions"], ["fillfactor=90"]),
        (["primary_layout", "heap_bytes"], 0),
        (["primary_layout", "index_bytes"], 0),
        (["replica_layout", "shared_buffers_bytes"], 256 << 20),
        (["replica_layout", "lfc_bytes"], 0),
        (["release", "before", "at_us"], data["mixed"]["start_us"]),
        (["release", "after", "at_us"], data["steady"]["start_us"]),
        (["release", "pending", "monitor_pid"], data["writer_pid"]),
        (["release", "pending", "replay_lsn"], "0/1"),
        (["release", "pending", "replay_lsn"], data["resolved_lsn"]),
        (["release", "pending", "rows"], [-2, -1]),
        (["release", "pending", "start_us"], data["steady"]["end_us"] - 1),
        (["release", "pending", "end_us"], release["commit_start_us"] + 1),
        (["release", "commit_start_us"], data["steady"]["start_us"]),
        (["release", "released", "at_us"], data["resolved_marker"]["start_us"]),
        (["catchups", 3, "phase"], "release"),
        (["accounts", 1, "getpage_wait_seconds_sum"], float("nan")),
        (["accounts", 1, "getpage_wait_seconds_count"], True),
        (["accounts", 1, "heap_blks_hit"], accounts[0]["heap_blks_hit"] - 1),
        (["accounts"], [dict(a, n_tup_upd=a["n_tup_upd"] + 1_000_000) for a in accounts]),
        (["page_deltas"], {}),
    ]
    for other in HELD_LAYOUTS:
        if other != data["held_layout"]:
            changes.append((["held_layout"], other))
    for i, account in enumerate(accounts):
        for size in ("heap_bytes", "index_bytes"):
            changes.append((["accounts", i, size], 1))
            changes.append((["accounts", i, size], account[size] + 1))
    for checkpoint in ("before", "held", "after"):
        for name, value in (
            ("pid", data["writer_pid"] + 1),
            ("assigned_xid", None),
            ("backend_xid", None),
            ("snapshot_xmin", str(int(data["xid"]) - 1)),
            ("state", "idle"),
        ):
            changes.append((["release", checkpoint, name], value))
    for name in PAGE_COUNTERS:
        changes.append((["page_deltas", name], data["page_deltas"][name] + 1))
    return changes


def check(
    root: Path,
    steady: bool = False,
    deferred: bool = False,
    prompt_retry: bool = False,
    release_writer: bool = False,
    held_layout: str | None = None,
) -> None:
    replay = summarize(root, True, steady, deferred, prompt_retry, release_writer, held_layout)
    observe_writer = release_writer or held_layout is not None
    if replay != json.loads((root / "summary.json").read_text()):
        raise ValueError("Smoke replay differs")
    manifest = json.loads((root / "manifest.json").read_text())
    version = manifest.get("format_version", 1)
    directory, data = read(root, "H", 1, manifest["suffix"])
    samples = data["samples"]
    too_small = deepcopy(samples[3])
    too_small["stats"].update(groups=2, batches=2, max_batch=23680)
    too_small["engine"]["fact_batches"] = 2
    changes: list[tuple[list[str | int], Any]] = [
        (["samples", 3, "stats", "max_batch"], 0),
        (["samples", 3, "stats", "max_batch"], 30000),
        (["samples", 3, "engine", "weight_batches"], True),
        (["samples", 3], too_small),
        (["arm"], "N"),
        (["writer_preload"], "neon,pg_duckdb"),
        (["reader_preload"], "neon"),
        (["extension_ns"], 1),
        (["barriers", 1, "target"], data["barriers"][0]["target"]),
        (["plan"], {}),
        (["samples"], [s for s in samples if s["phase"] != "mixed"]),
        (["samples", 3, "engine", "fact_batches"], 0),
        (["samples", 3, "engine", "join_rows"], 65536 * 32),
        (["samples", 3, "stats", "refreshed"], 1),
        (["samples", 3, "action"], "hit"),
        (["samples", 3, "action"], "bypass"),
        (["samples", 3, "rows"], []),
        (["samples", 3, "elapsed_ns"], 0),
        (["samples", 3, "start_us"], 0),
    ]
    if prompt_retry:
        check_prompt()
        phases = ["first", "repeat"]
        traces = data["barriers"].copy()
        if observe_writer:
            phases.extend(
                ("warmup", "image", "pending", "held" if held_layout else "release", "final")
            )
            traces.extend(data["catchups"])
        if len(replay["polling"]) != 5 * len(phases):
            raise ValueError("Incomplete prompt retry costs")
        for phase, barrier in zip(phases, traces, strict=True):
            polls = barrier["polls"]
            for field, amount in (
                ("thread_cpu_ns", barrier["thread_cpu_ns"]),
                ("queries", len(barrier["polls"])),
                ("extra_queries", len(barrier["polls"]) - 1),
                ("sql_ns", sum(p["end_ns"] - p["start_ns"] for p in polls)),
                ("gap_ns", sum(b["start_ns"] - a["end_ns"] for a, b in pairwise(polls))),
            ):
                if replay["polling"][f"{phase}.{field}"]["H"] != dict(median=amount, raw=[amount]):
                    raise ValueError("Incorrect prompt retry costs")
        changes.extend(
            [
                (["retry_policy"], "interval"),
                (["format_version"], FORMAT_VERSION),
                (["barriers", 0, "thread_cpu_ns"], 0),
                (["barriers", 0, "thread_cpu_ns"], True),
                (["barriers", 1, "thread_cpu_ns"], data["barriers"][1]["elapsed_ns"] + 1),
                (["barriers", 1, "elapsed_ns"], 20_000_000_001),
                (["barriers", 1, "polls", 0, "sleep_ns"], 5_000_000),
                (["barriers", 1, "polls", 0, "gap_ns"], -1),
            ]
        )
    if version in (
        FORMAT_VERSION,
        PROMPT_VERSION,
        RELEASE_VERSION,
        QUALIFIED_VERSION,
        HELD_VERSION,
    ):
        check_polling()
        changes.extend(
            [
                (["format_version"], 1),
                (["barriers", 0, "polls"], []),
                (["barriers", 1, "attempts"], 0),
                (["barriers", 1, "polls", -1, "success"], False),
                (
                    ["barriers"],
                    [
                        dict(target=b["target"], elapsed_ns=b["elapsed_ns"])
                        for b in data["barriers"]
                    ],
                ),
            ]
        )
        with tempfile.TemporaryDirectory() as tmp:
            case = Path(tmp)
            (case / "H1").symlink_to((root / "H1").resolve())
            invalid_manifests = [
                {k: v for k, v in manifest.items() if k != "format_version"},
                dict(manifest, format_version=FORMAT_VERSION if prompt_retry else PROMPT_VERSION),
                dict(manifest, format_version=HELD_VERSION + 1),
                dict(manifest, retry_policy="interval"),
                dict(manifest, writer_policy="held"),
            ]
            if prompt_retry:
                invalid_manifests.append({k: v for k, v in manifest.items() if k != "retry_policy"})
            if observe_writer:
                invalid_manifests.append(
                    {k: v for k, v in manifest.items() if k != "writer_policy"}
                )
            if held_layout:
                invalid_manifests.extend(
                    [
                        {k: v for k, v in manifest.items() if k != "held_layout"},
                        *(
                            dict(manifest, held_layout=other)
                            for other in HELD_LAYOUTS
                            if other != held_layout
                        ),
                        dict(manifest, format_version=QUALIFIED_VERSION),
                        dict(manifest, writer_policy="release-writer"),
                    ]
                )
            for invalid in invalid_manifests:
                (case / "manifest.json").write_text(json.dumps(invalid))
                try:
                    summarize(
                        case, True, steady, deferred, prompt_retry, release_writer, held_layout
                    )
                except ValueError:
                    continue
                raise ValueError("Accepted incorrect manifest version or retry policy")
        try:
            summarize(root, True, steady, deferred, not prompt_retry, release_writer, held_layout)
        except ValueError:
            pass
        else:
            raise ValueError("Accepted cross-policy replay")
        if deferred and steady:
            try:
                summarize(
                    root, True, steady, deferred, prompt_retry, not release_writer, held_layout
                )
            except ValueError:
                pass
            else:
                raise ValueError("Accepted cross-profile writer replay")
    if steady:
        check_steady_metrics()
        check_long(directory, data, deferred)
        check_timing(directory, data, deferred)
        start = next(i for i, s in enumerate(samples) if s["phase"] == "steady")
        mid = start + 60
        changes.extend(
            [
                (["profile"], "core"),
                (["maintenance", 0, "fact", 0], 0),
                (["maintenance", 1, "weights", 1], data["maintenance"][0]["weights"][1] + 1),
                (["steady_replay", 1], data["steady_replay"][0]),
                (["resolved_lsn"], data["steady_replay"][1]),
                (["steady_xid"], "0"),
                (["steady", "pid"], data["mixed"]["pid"] + 1),
                (["steady", "end_us"], samples[mid]["end_us"]),
                (["samples"], samples[:mid] + samples[mid + 1 :]),
                (["samples"], samples[:mid] + samples[mid - 1 :]),
                (["samples", mid, "phase"], "mixed"),
                (["samples", mid, "action"], "build" if release_writer else "hit"),
                (["samples", mid, "action"], "bypass"),
                (["samples", mid, "stats", "refreshed"], 1),
                (["samples", mid, "engine", "join_rows"], 0),
                (["samples", mid, "rows"], []),
                (["samples", -1, "action"], "build"),
            ]
        )
        if observe_writer:
            release = data["release"]
            accounts = data["accounts"]
            # Vacuum can reduce the estimate without resetting cumulative counters.
            check_accounts(
                [dict(accounts[0], n_dead_tup=1), dict(accounts[1], n_dead_tup=0)],
                pages=held_layout is not None,
            )
            changes.extend(
                [
                    (["writer_policy"], "held"),
                    (["format_version"], FORMAT_VERSION),
                    (["writer_pid"], data["writer_pid"] + 1),
                    (["release", "held", "backend_xid"], None),
                    (["release", "held", "assigned_xid"], None),
                    (["release", "held", "snapshot_xmin"], str(int(data["xid"]) + 1)),
                    (["release", "commit_start_us"], data["mixed"]["end_us"] - 1),
                    (["release", "commit_end_us"], release["marker"]["start_us"] + 1),
                    (["release", "marker", "target"], data["barriers"][1]["target"]),
                    (["release", "marker", "replay_lsn"], "0/1"),
                    (["release", "marker", "rows"], [-2, -1] if held_layout else [-2]),
                    (["release", "marker", "monitor_pid"], data["steady"]["pid"]),
                    (["release", "marker", "end_us"], data["steady"]["start_us"] + 1),
                    (["release", "released", "pid"], data["writer_pid"] + 1),
                    (["release", "released", "assigned_xid"], data["xid"]),
                    (["release", "released", "backend_xid"], data["xid"]),
                    (["release", "released", "state"], "idle in transaction"),
                    (["release", "released", "at_us"], data["steady"]["start_us"] + 1),
                    (["resolved_marker", "replay_lsn"], release["marker"]["target"]),
                    (["resolved_marker", "start_us"], data["steady"]["end_us"] - 1),
                    (["resolved_marker", "rows"], [-1, -1]),
                    (["samples", mid, "action"], "refresh"),
                    (["samples", -1, "action"], "pending_hit"),
                    (["accounts"], accounts[:1]),
                    (["accounts", 1, "oid"], str(int(accounts[0]["oid"]) + 1)),
                    (["accounts", 0, "heap_bytes"], 0),
                    (["accounts", 1, "index_bytes"], 0),
                    (["accounts", 1, "n_tup_upd"], accounts[0]["n_tup_upd"]),
                    (["accounts", 1, "n_dead_tup"], -1),
                    (["accounts", 0, "at_us"], data["steady"]["start_us"] + 1),
                ]
            )
            for field in ("backend_xid", "backend_xmin", "snapshot_xmin", "assigned_xid"):
                missing = {k: v for k, v in release["released"].items() if k != field}
                changes.append((["release", "released"], missing))
            for field in accounts[0]:
                missing = {k: v for k, v in accounts[0].items() if k != field}
                changes.append((["accounts", 0], missing))
            if prompt_retry:
                check_pure_controls(data)
                check_clock_boundaries()
                for flags in (
                    (True, False, True, True),
                    (True, True, False, True),
                    (True, True, True, False),
                ):
                    try:
                        profile_version(*flags)
                    except ValueError:
                        continue
                    raise ValueError(f"Accepted incomplete qualification flags {flags}")
                traces = data["catchups"]
                for index in (3, 4):
                    previous = traces[index - 1]
                    compressed = previous["start_ns"] + previous["elapsed_ns"] + 10_000_000
                    trace = traces[index]
                    changes.append(
                        (["catchups", index], shifted_trace(trace, compressed - trace["start_ns"]))
                    )
                changes.extend(
                    [
                        (["format_version"], RELEASE_VERSION),
                        (["format_version"], PROMPT_VERSION),
                        (["monitor", "timeout"], "2min"),
                        (["monitor", "isolation"], "repeatable read"),
                        (["barriers", 0, "monitor_pid"], data["writer_pid"]),
                        (["barriers", 0, "flush_lsn"], "0/1"),
                        (["barriers", 1, "start_us"], data["barriers"][0]["start_us"]),
                        (["samples", -2, "end_us"], data["steady"]["end_us"]),
                        (["catchups"], traces[:-1]),
                        (["catchups"], traces[::-1]),
                        (["catchups", 1, "end_us"], samples[0]["start_us"] + 1),
                        (["catchups", 2, "rows"], [-2, -1]),
                        (["catchups", 2, "start_us"], samples[1]["end_us"] - 1),
                        (["catchups", 2, "end_us"], samples[2]["start_us"] + 1),
                        (["catchups", 3, "flush_lsn"], traces[2]["target"]),
                        (["catchups", 3, "start_us"], release["marker"]["start_us"] - 1),
                        (["catchups", 4, "thread_cpu_ns"], 0),
                        (["catchups", 4, "polls", 0, "gap_ns"], -1),
                        (["catchups", 4], shifted_trace(traces[4], 10**15)),
                        (["release", "held", "backend_xmin"], "4294967299"),
                        (["release", "released", "backend_xmin"], data["xid"]),
                        (["release", "released", "snapshot_xmin"], data["xid"]),
                        (
                            ["accounts", 0, "snapshot_xmin"],
                            release["released"]["snapshot_xmin"] if held_layout else data["xid"],
                        ),
                        (
                            ["accounts", 1, "snapshot_xmin"],
                            release["released"]["snapshot_xmin"]
                            if held_layout
                            else accounts[0]["snapshot_xmin"],
                        ),
                        (["accounts", 1, "snapshot_xmin"], "4294967299"),
                        (["accounts", 1, "n_tup_upd"], accounts[1]["n_tup_upd"] + 1),
                    ]
                )
                for index, trace in enumerate(traces):
                    changes.extend(
                        [
                            (["catchups", index, "monitor_pid"], data["writer_pid"]),
                            (["catchups", index, "phase"], "repeat"),
                            (["catchups", index, "flush_lsn"], trace["target"]),
                            (["catchups", index, "polls", -1, "replay_lsn"], "0/1"),
                        ]
                    )
    if held_layout:
        check_held_inputs(directory, data)
        changes.extend(held_changes(data))
    if deferred:
        maps = data["mappings"]
        loaded = maps["after_first"]["reader"]["libraries"]
        changes.extend(
            [
                (["provider"], "pg_duckdb"),
                (["writer_preload"], "neon,ltap_replica"),
                (["reader_preload"], "neon,pg_duckdb,ltap_replica"),
                (["mappings"], {}),
                (["mappings", "before_plan", "reader", "libraries"], loaded),
                (["mappings", "after_plan", "reader", "libraries"], loaded),
                (["mappings", "after_first", "reader", "libraries"], ["ltap_replica.so"]),
                (["mappings", "after_first", "monitor", "libraries"], loaded),
                (["mappings", "after_first", "postmaster", "libraries"], loaded),
                (
                    ["mappings", "after_first", "reader", "pid"],
                    maps["before_plan"]["monitor"]["pid"],
                ),
            ]
        )
    for path, replacement in changes:
        changed = deepcopy(data)
        item: Any = changed
        for key in path[:-1]:
            item = item[key]
        item[path[-1]] = replacement
        try:
            values(directory, changed, "H", 1, steady, deferred, version, held_layout)
        except ValueError:
            continue
        raise ValueError(f"Accepted incomplete evidence at {path}")
    print(f"Rejected {len(changes)} invalid mixed runs")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--steady", action="store_true")
    parser.add_argument("--deferred", action="store_true")
    parser.add_argument("--prompt-retry", action="store_true")
    parser.add_argument("--release-writer", action="store_true")
    parser.add_argument("--held-layout", choices=HELD_LAYOUTS)
    args = parser.parse_args()
    check(
        args.root,
        args.steady,
        args.deferred,
        args.prompt_retry,
        args.release_writer,
        args.held_layout,
    )
