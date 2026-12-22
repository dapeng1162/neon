#!/usr/bin/env python3
"""Measure the replica-only provider under a continuous primary workload."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import statistics
import tempfile
from bisect import bisect_left
from pathlib import Path
from typing import Any

from ltap_baseline import check_cases, check_report, run_cases
from ltap_guard_mix import BASES, _identity, _lsn, _overlap, _transactions
from ltap_prototypes import HIGHER, LOWER, installation
from ltap_scan import SMALL, _duration, _expected

PATH = "test_runner/performance/test_ltap_engine_mix.py"
CASE = "test_ltap_engine_mix"
ORDER = "ABMNH"
BLOCKS = [ORDER[i:] + ORDER[:i] for i in range(4)]
SOURCES = [PATH, "scripts/ltap_engine_mix.py", "test_runner/fixtures/ltap_cache.py"]
STEADY_SOURCES = [
    *SOURCES,
    "test_runner/performance/test_ltap_guard_mix.py",
    "test_runner/performance/test_ltap_baseline_tp.py",
    "scripts/ltap_guard_mix.py",
]
DEFERRED_BINARIES = ("postgres", "ltap_replica.so", "ltap_engine_v1.so", "libduckdb.so")
FORMAT_VERSION = 2
PROMPT_VERSION = 3
PROMPT_POLICY = "prompt-retry"
RELEASE_VERSION = 4
RELEASE_POLICY = "release-writer"
QUALIFIED_VERSION = 5
HELD_VERSION = 6
HELD_POLICY = "held-writer"
HELD_LAYOUTS = {
    "original": (32, 100),
    "buffers": (256, 100),
    "hot": (256, 10),
    "ff30": (256, 30),
}
PAGE_COUNTERS = {
    "heap_blks_read",
    "heap_blks_hit",
    "idx_blks_read",
    "idx_blks_hit",
    "getpage_sync_requests_total",
    "getpage_prefetch_requests_total",
    "getpage_wait_seconds_count",
    "getpage_wait_seconds_sum",
}
TIMED_PHASES = ("first", "repeat")
POLL_INTERVAL_NS = 5_000_000
POLL_TIMEOUT_NS = 20_000_000_000


def catchup_phases(version: int) -> tuple[str, ...]:
    return ("warmup", "image", "pending", "held" if version == HELD_VERSION else "release", "final")


def profile_version(
    prompt_retry: bool,
    deferred: bool,
    steady: bool,
    release_writer: bool,
    held_layout: str | None = None,
) -> int:
    if held_layout is not None:
        if (
            held_layout not in HELD_LAYOUTS
            or not (deferred and steady and prompt_retry)
            or release_writer
        ):
            raise ValueError(
                "--held-layout requires --deferred --steady --prompt-retry without --release-writer"
            )
        return HELD_VERSION
    if release_writer:
        if not deferred or not steady:
            raise ValueError("--release-writer requires --deferred --steady")
        return QUALIFIED_VERSION if prompt_retry else RELEASE_VERSION
    if prompt_retry:
        if not deferred or steady:
            raise ValueError("--prompt-retry needs --deferred and a writer policy for --steady")
        return PROMPT_VERSION
    return FORMAT_VERSION


def check_version(
    record: dict[str, Any],
    prompt_retry: bool,
    deferred: bool,
    steady: bool,
    release_writer: bool,
    held_layout: str | None = None,
) -> int:
    version = record.get("format_version", 1)
    expected = profile_version(prompt_retry, deferred, steady, release_writer, held_layout)
    if type(version) is not int or (
        version != expected and not (expected == FORMAT_VERSION and version == 1)
    ):
        raise ValueError("Invalid engine evidence version")
    if version not in (QUALIFIED_VERSION, HELD_VERSION) and {"catchups", "monitor"} & record.keys():
        raise ValueError("Unexpected qualification observations")
    if (
        version != HELD_VERSION
        and {"held_layout", "primary_layout", "replica_layout", "page_deltas"} & record.keys()
    ):
        raise ValueError("Unexpected held writer layout")
    if version == HELD_VERSION:
        if record.get("writer_policy") != HELD_POLICY or record.get("held_layout") != held_layout:
            raise ValueError("Incorrect held writer policy or layout")
    elif release_writer:
        if record.get("writer_policy") != RELEASE_POLICY or "steady_xid" in record:
            raise ValueError("Incorrect released writer profile or evidence")
    elif {"writer_policy", "release", "accounts", "resolved_marker", "writer_pid"} & record.keys():
        raise ValueError("Unexpected writer release observations")
    if prompt_retry:
        if record.get("retry_policy") != PROMPT_POLICY:
            raise ValueError("Incorrect prompt retry profile or evidence")
    elif "retry_policy" in record:
        raise ValueError("Unsupported engine evidence version or retry policy")
    return version


def provider_installation(prefix: Path, deferred: bool) -> dict[str, str]:
    if not deferred:
        return installation(prefix)
    pg = prefix / "v17"
    lib = pg / "lib/postgresql"
    share = pg / "share/postgresql/extension"
    if any(lib.glob("pg_duckdb.so*")) or any(share.glob("pg_duckdb*")):
        raise ValueError("Mixed provider installation")
    result = {"prefix": str(prefix)}
    for name in DEFERRED_BINARIES:
        path = (pg / "bin" if name == "postgres" else lib) / name
        with path.open("rb") as f:
            result[name] = hashlib.file_digest(f, "sha256").hexdigest()
    return result


def check_mappings(data: dict[str, Any], steady: bool) -> None:
    maps = data["mappings"]
    stages = ("before_plan", "after_plan", "after_first")
    actors = {"postmaster", "reader", "monitor"}
    if maps.keys() != set(stages) or any(maps[s].keys() != actors for s in stages):
        raise ValueError("Missing process observations")
    pids = {actor: maps["before_plan"][actor]["pid"] for actor in actors}
    if (
        len(set(pids.values())) != 3
        or any(type(pid) is not int or pid <= 0 for pid in pids.values())
        or (steady and pids["reader"] != data["mixed"]["pid"])
    ):
        raise ValueError("Unexpected backend identity")
    for stage in stages:
        for actor, pid in pids.items():
            libraries = ["ltap_replica.so"]
            if actor == "reader" and stage == "after_first":
                libraries = ["libduckdb.so", "ltap_engine_v1.so", "ltap_replica.so"]
            if maps[stage][actor] != dict(pid=pid, libraries=libraries):
                raise ValueError(f"Unexpected deferred loading in {actor} at {stage}")


def read(root: Path, key: str, block: int, suffix: str) -> tuple[Path, dict[str, Any]]:
    (folder,) = (root / f"{key}{block}").glob("ltap-*")
    node = f"{PATH}::{CASE}[release-pg17{suffix}]"
    lines = (folder / "collection.txt").read_text().splitlines()
    check_cases([node], [line for line in lines if "::" in line])
    check_report([node], folder / "results.xml")
    (path,) = folder.glob(f"{CASE}*/engine.json")
    return path.parent, json.loads(path.read_text())


def check_steady_timing(
    directory: Path, timed: dict[str, Any], samples: list[dict[str, Any]] | None
) -> None:
    """Cross-check PG17's alarm, measured rate, raw log and scheduled reports."""
    (lines,) = [
        lines
        for path in directory.glob("pgbench_*.stdout")
        if (lines := path.read_text().splitlines()) and "--random-seed=42 -T60 -l " in lines[0]
    ]
    (connection_ms,) = [
        float(m[1])
        for line in lines
        if (m := re.fullmatch(r"initial connection time = (\d+\.\d+) ms", line))
    ]
    if [line for line in lines if line.startswith("duration:")] != ["duration: 60 s"]:
        raise ValueError("Incorrect steady duration")
    # The alarm starts before connection setup. PG17 excludes that setup
    # from TPS and prints rates with six decimal places.
    tps = timed["metrics"]["tps"]
    if not tps > 0:
        raise ValueError("Invalid steady transaction rate")
    run_us = timed["transactions"] * 1_000_000 / tps
    wall_us = run_us + connection_ms * 1000
    if not 60_000_000 - 5 <= wall_us <= timed["elapsed_ns"] / 1000 + 5:
        raise ValueError("Inconsistent steady alarm or elapsed time")

    starts = [s["start_us"] for s in samples or [] if s["phase"] == "steady"][:120]
    if samples is not None and (len(starts) != 120 or starts != sorted(starts)):
        raise ValueError("Incomplete steady report schedule")
    covered = [False] * len(starts)
    ends = [0] * 4
    first = None
    (raw,) = directory.glob("steady.*")
    with raw.open() as log:
        for line in log:
            client, _, latency, _, sec, us = map(int, line.split())
            end = sec * 1_000_000 + us
            if end < ends[client]:
                raise ValueError("Out-of-order steady client timestamps")
            ends[client] = end
            start = end - latency
            if first is None or start < first:
                first = start
            # A report starting in a gap between transactions has no
            # demonstrated overlap even if it falls between the log bounds.
            index = bisect_left(starts, start)
            while index < len(starts) and starts[index] <= end:
                covered[index] = True
                index += 1
    if first is None or abs(max(ends) - first - run_us) > 100_000:
        raise ValueError("Incorrect steady transaction span")
    if not all(covered):
        raise ValueError("Steady report started outside a transaction")


def position(lsn: Any, strict: bool = True) -> int:
    if not isinstance(lsn, str) or not re.fullmatch("[0-9A-F]{1,8}/[0-9A-F]{1,8}", lsn):
        raise ValueError("Missing or malformed replay LSN")
    value = _lsn(lsn)
    if strict and (not value or lsn != f"{value >> 32:X}/{value & 0xFFFFFFFF:X}"):
        raise ValueError("Invalid replay LSN")
    return value


def check_barriers(barriers: list[dict[str, Any]], version: int, flush: int) -> None:
    if version == 1:
        if any(b.keys() != {"target", "elapsed_ns"} for b in barriers):
            raise ValueError("Unexpected legacy barrier fields")
        return
    prompt = version in (PROMPT_VERSION, QUALIFIED_VERSION, HELD_VERSION)
    immediate = 8 if prompt else 1

    previous_end = 0
    previous_lsn = 0
    for barrier in barriers:
        start = barrier.get("start_ns")
        elapsed = barrier.get("elapsed_ns")
        attempts = barrier.get("attempts")
        polls = barrier.get("polls")
        target = position(barrier.get("target"), prompt)
        if (
            type(start) is not int
            or start <= previous_end
            or type(elapsed) is not int
            or elapsed <= 0
            or type(attempts) is not int
            or not 1 <= attempts <= immediate + POLL_TIMEOUT_NS // POLL_INTERVAL_NS
            or not isinstance(polls, list)
            or len(polls) != attempts
            or not previous_lsn < target < flush
        ):
            raise ValueError("Invalid replay barrier or attempt count")
        if prompt:
            cpu = barrier.get("thread_cpu_ns")
            if type(cpu) is not int or not 0 < cpu <= elapsed <= POLL_TIMEOUT_NS:
                raise ValueError("Invalid prompt retry deadline or thread CPU time")
        elif "thread_cpu_ns" in barrier:
            raise ValueError("Unexpected prompt retry timing")
        prior = start
        for number, poll in enumerate(polls, 1):
            begin = poll.get("start_ns")
            end = poll.get("end_ns")
            actual = position(poll.get("replay_lsn"), prompt)
            sleep = 0 if number <= immediate else POLL_INTERVAL_NS
            if (
                type(begin) is not int
                or type(end) is not int
                or not prior + sleep <= begin < end <= start + elapsed
                or begin - start > POLL_TIMEOUT_NS
                or poll.get("target") != barrier["target"]
                or not previous_lsn <= actual <= flush
                or poll.get("success") is not (actual >= target)
                or poll["success"] != (number == attempts)
            ):
                raise ValueError("Invalid replay poll timing, progression or result")
            if prompt:
                if (
                    type(poll.get("gap_ns")) is not int
                    or poll["gap_ns"] != begin - prior
                    or type(poll.get("sleep_ns")) is not int
                    or poll["sleep_ns"] != sleep
                ):
                    raise ValueError("Inconsistent prompt retry schedule")
            elif "gap_ns" in poll or "sleep_ns" in poll:
                raise ValueError("Unexpected prompt retry schedule")
            previous_lsn = actual
            prior = end
        previous_end = start + elapsed


def check_initialization(directory: Path, fillfactor: int) -> None:
    # PG17 reports initialization on stderr. The capture utility removes
    # empty stdout files and prefixes nonempty output with the command.
    (init,) = [
        lines
        for path in directory.glob("pgbench_*.stderr")
        if (lines := path.read_text().splitlines()) and "pgbench -i " in lines[0]
    ]
    runs = [path.read_text().splitlines() for path in directory.glob("pgbench_*.stdout")]
    (warmup,) = [lines for lines in runs if lines and " -t250 " in lines[0]]
    common = " -N -n -c4 -j1 --random-seed=42 "
    binary, sep, dsn = warmup[0].partition(common + "-t250 ")
    if fillfactor not in {factor for _, factor in HELD_LAYOUTS.values()}:
        raise ValueError("Unknown initialization fillfactor")
    option = "" if fillfactor == 100 else f" -F{fillfactor}"
    if (
        not sep
        or not dsn
        or not binary.endswith("/pgbench")
        or init[0] != f"{binary} -i -s1 -I dtGvp{option} {dsn}"
        or not any(line.startswith("done in ") for line in init)
        or "number of transactions actually processed: 1000/1000" not in warmup
    ):
        raise ValueError("Incorrect pgbench initialization or warmup")
    for duration, log in (("-t2500", "txn"), ("-T60", "steady")):
        (header,) = [lines[0] for lines in runs if lines and f" {duration} " in lines[0]]
        if not header.startswith(
            f"{binary}{common}{duration} -l --log-prefix="
        ) or not header.endswith(f"/{log} {dsn}"):
            raise ValueError("Changed pgbench executable, arguments or endpoint between streams")


def check_layout(directory: Path, data: dict[str, Any], tp: dict[str, Any]) -> None:
    name = data["held_layout"]
    buffers, fillfactor = HELD_LAYOUTS[name]
    check_initialization(directory, fillfactor)
    layout = data.get("primary_layout")
    initial = data["accounts"][0]
    if (
        not isinstance(layout, dict)
        or tp.get("held_layout") != name
        or tp.get("primary_layout") != layout
        or layout.get("oid") != initial["oid"]
        or layout.get("reloptions") != [f"fillfactor={fillfactor}"]
        or layout.get("shared_buffers_bytes") != buffers << 20
        or type(layout.get("lfc_bytes")) is not int
        or layout["lfc_bytes"] != 0
        or layout.get("synchronous_commit") != "on"
        or layout.get("fsync") != "off"
        or any(
            type(layout.get(k)) is not int
            or layout[k] <= 0
            or layout[k] % 8192
            # Maintenance can shrink the heap between observations.
            # Check both sizes against their initial allocation.
            or any(stats[k] < layout[k] or stats[k] % 8192 for stats in data["accounts"])
            for k in ("heap_bytes", "index_bytes")
        )
    ):
        raise ValueError("Incorrect primary layout or initial account sizes")
    if data["arm"] in ("M", "N", "H") and data.get("replica_layout") != dict(
        shared_buffers_bytes=32 << 20, lfc_bytes=256 << 20
    ):
        raise ValueError("Incorrect replica buffers or LFC")


def check_pages(accounts: list[dict[str, Any]], deltas: Any) -> None:
    initial, final = accounts
    if not isinstance(deltas, dict) or deltas.keys() != PAGE_COUNTERS:
        raise ValueError("Missing page measurements")
    for sample in (initial, final, deltas):
        for name in PAGE_COUNTERS:
            value = sample.get(name)
            if name == "getpage_wait_seconds_sum":
                if type(value) is not float or not math.isfinite(value) or value < 0:
                    raise ValueError("Invalid getpage wait time")
            elif type(value) is not int or value < 0:
                raise ValueError("Missing or invalid page counter")
        # A prefetch hit can record a wait of zero microseconds.
        if not sample["getpage_wait_seconds_count"] and sample["getpage_wait_seconds_sum"]:
            raise ValueError("Wait time without any getpage observations")
    updates = final["n_tup_upd"] - initial["n_tup_upd"]
    if (
        any(deltas[k] != final[k] - initial[k] for k in PAGE_COUNTERS)
        or initial["n_tup_upd"] != 1000 + 10000
        or deltas["heap_blks_read"] + deltas["heap_blks_hit"] < updates
        or not deltas["idx_blks_read"] + deltas["idx_blks_hit"]
        or sum(final[k] - initial[k] for k in ("n_tup_hot_upd", "n_tup_newpage_upd")) > updates
    ):
        raise ValueError("Inconsistent account and getpage deltas")


def check_accounts(accounts: Any, *, pages: bool = False) -> None:
    counters = {
        "n_tup_upd",
        "n_tup_hot_upd",
        "n_tup_newpage_upd",
        "vacuum_count",
        "autovacuum_count",
        "analyze_count",
        "autoanalyze_count",
    }
    positive = {"heap_bytes", "index_bytes", "at_us"}
    if not isinstance(accounts, list) or len(accounts) != 2:
        raise ValueError("Missing account statistics")
    fields = counters | positive | {"oid", "n_dead_tup", "snapshot_xmin"}
    if pages:
        fields.update(PAGE_COUNTERS)
    for stats in accounts:
        if (
            not isinstance(stats, dict)
            or stats.keys() != fields
            or not isinstance(stats["oid"], str)
            or not re.fullmatch("[1-9][0-9]{0,9}", stats["oid"])
            or int(stats["oid"]) > 0xFFFFFFFF
            or any(type(stats[k]) is not int or stats[k] < 0 for k in counters | {"n_dead_tup"})
            or any(type(stats[k]) is not int or stats[k] <= 0 for k in positive)
            or not valid_xid(stats["snapshot_xmin"])
            or stats["n_tup_hot_upd"] + stats["n_tup_newpage_upd"] > stats["n_tup_upd"]
        ):
            raise ValueError("Invalid account statistics")
    initial, final = accounts
    if (
        initial["oid"] != final["oid"]
        or initial["n_tup_upd"] >= final["n_tup_upd"]
        or any(initial[k] > final[k] for k in counters)
    ):
        raise ValueError("Changed account relation or regressed update counters")


def valid_xid(value: Any) -> bool:
    return isinstance(value, str) and bool(re.fullmatch("[1-9][0-9]*", value)) and int(value) >= 3


def check_release(data: dict[str, Any], tp: dict[str, Any], timed: dict[str, Any]) -> None:
    """Tie the pending writer and replica visibility to the two transaction streams."""
    held_open = data.get("format_version") == HELD_VERSION
    if data["arm"] in ("A", "B"):
        if data.get("format_version") == QUALIFIED_VERSION or held_open:
            fields = {
                "format_version",
                "arm",
                "profile",
                "provider",
                "block",
                "tenant",
                "timeline",
                "primary_ns",
                "role_ns",
                "writer_preload",
                "extension_ns",
                "retry_policy",
                "writer_policy",
                "maintenance",
                "accounts",
            }
            if held_open:
                fields.update(("primary_layout", "held_layout", "page_deltas"))
            if data.keys() != fields:
                raise ValueError("Incorrect fields in qualified pure TP control")
        elif {
            "release",
            "writer_pid",
            "xid",
            "mixed",
            "steady",
            "steady_replay",
            "resolved_lsn",
            "resolved_marker",
            "monitor",
            "catchups",
        } & data.keys():
            raise ValueError("Unexpected writer or marker in pure TP control")
        return

    release = data.get("release")
    pid = data.get("writer_pid")
    xid = data.get("xid")
    fields = {"held", "commit_start_us", "commit_end_us", "marker", "released"}
    if held_open:
        fields.update(("before", "after", "pending"))
    if (
        not isinstance(release, dict)
        or release.keys() != fields
        or type(pid) is not int
        or pid <= 0
        or not isinstance(xid, str)
        or not valid_xid(xid)
        or "resolved_marker" not in data
    ):
        raise ValueError("Missing pending writer or release")
    held, released = release["held"], release["released"]
    checkpoints = ("before", "held", "after", "released") if held_open else ("held", "released")
    for checkpoint in checkpoints:
        state = release[checkpoint]
        expected_xid = None if checkpoint == "released" else xid
        status = "idle" if expected_xid is None else "idle in transaction"
        if (
            not isinstance(state, dict)
            or state.keys()
            != {
                "pid",
                "state",
                "assigned_xid",
                "backend_xid",
                "backend_xmin",
                "snapshot_xmin",
                "at_us",
            }
            or type(state["pid"]) is not int
            or state["pid"] != pid
            or state["state"] != status
            or state["assigned_xid"] != expected_xid
            or state["backend_xid"] != expected_xid
            or (state["backend_xmin"] is not None and not valid_xid(state["backend_xmin"]))
            or not valid_xid(state["snapshot_xmin"])
            or (held_open and expected_xid is not None and state["snapshot_xmin"] != xid)
            or (
                held_open
                and state["backend_xmin"] is not None
                and int(state["backend_xmin"]) > 0xFFFFFFFF
            )
        ):
            raise ValueError("Incorrect writer activity or transaction horizon")
    first, final = release["marker"], data["resolved_marker"]
    for marker, rows in ((first, [-2] if held_open else [-2, -1]), (final, [-2, -1])):
        if (
            not isinstance(marker, dict)
            or marker.keys()
            != {"monitor_pid", "start_us", "end_us", "target", "replay_lsn", "rows"}
            or marker["rows"] != rows
            or type(marker["monitor_pid"]) is not int
            or marker["monitor_pid"] <= 0
            or any(
                not isinstance(marker[k], str)
                or not re.fullmatch("[0-9A-F]{1,8}/[0-9A-F]{1,8}", marker[k])
                for k in ("target", "replay_lsn")
            )
            or _lsn(marker["replay_lsn"]) < _lsn(marker["target"])
        ):
            raise ValueError("Missing marker replay or committed rows")
    monitor = first["monitor_pid"]
    first_replay, last_replay = map(_lsn, data["steady_replay"])
    if (
        len({monitor, pid, data["mixed"]["pid"]}) != 3
        or monitor != final["monitor_pid"]
        or (data["arm"] == "H" and monitor != data["mappings"]["after_first"]["monitor"]["pid"])
        or int(held["snapshot_xmin"]) > int(xid)
        or _lsn(tp["flush_lsn"][1]) >= _lsn(first["target"])
        or _lsn(first["replay_lsn"]) > first_replay
        or max(_lsn(timed["flush_lsn"][1]), last_replay) >= _lsn(final["target"])
        or final["target"] != data["resolved_lsn"]
    ):
        raise ValueError("Incorrect writer identity, horizon or marker progression")
    times = [data["mixed"]["end_us"], held["at_us"]]
    commit = [release["commit_start_us"], release["commit_end_us"]]
    if not held_open:
        times.extend(commit)
    times.extend((first["start_us"], first["end_us"]))
    if not held_open:
        times.append(released["at_us"])
    times.extend(
        [
            data["accounts"][0]["at_us"],
            data["steady"]["start_us"],
            data["steady"]["end_us"],
            data["accounts"][1]["at_us"],
        ]
    )
    if held_open:
        probe = release["pending"]
        if (
            not isinstance(probe, dict)
            or probe.keys() != {"monitor_pid", "start_us", "end_us", "replay_lsn", "rows"}
            or type(probe["monitor_pid"]) is not int
            or probe["monitor_pid"] != monitor
            or probe["rows"] != [-2]
            or not last_replay <= position(probe["replay_lsn"]) < position(final["target"])
        ):
            raise ValueError("Missing pending-row observation after the steady stream")
        times.extend([release["after"]["at_us"], probe["start_us"], probe["end_us"], *commit])
    times.extend((final["start_us"], final["end_us"]))
    if held_open:
        times.append(released["at_us"])
    times.append(data["samples"][-1]["start_us"])
    if any(type(t) is not int or t <= 0 for t in times) or times != sorted(times):
        raise ValueError("Unordered writer release, replay or steady stream")
    if held_open and (
        release["pending"]["start_us"] >= release["pending"]["end_us"]
        or release["commit_start_us"] >= release["commit_end_us"]
    ):
        raise ValueError("Missing pending read or writer commit duration")


def check_barrier_clocks(traces: list[dict[str, Any]], mixed_ns: int, steady_ns: int) -> None:
    """Bind the seven monotonic waits to the wall clock and the intervening streams."""
    pending, release, final = traces[-3:]
    for before, after, elapsed in ((pending, release, mixed_ns), (release, final, steady_ns)):
        gap = after["start_ns"] - (before["start_ns"] + before["elapsed_ns"])
        if type(elapsed) is not int or not 0 < elapsed <= gap:
            raise ValueError("Replay waits do not bracket the measured transaction stream")

    # The collector samples wall time outside each wait. A single offset
    # must place every monotonic interval inside its own wall interval.
    # Wall timestamps are truncated to microseconds, so the upper bound
    # is exclusive at the beginning of the following microsecond.
    earliest = max(t["start_us"] * 1000 - t["start_ns"] for t in traces)
    latest = min((t["end_us"] + 1) * 1000 - t["start_ns"] - t["elapsed_ns"] for t in traces)
    if earliest >= latest:
        raise ValueError("Replay waits disagree with their wall timestamps")


def check_qualification(data: dict[str, Any], tp: dict[str, Any], timed: dict[str, Any]) -> None:
    """Cross-check horizons and all seven replay observations against the two streams."""
    initial, final = data["accounts"]
    version = data["format_version"]
    held_open = version == HELD_VERSION
    pinned = held_open and data["arm"] in ("M", "N", "H")
    if (
        final["n_tup_upd"] - initial["n_tup_upd"] != timed["transactions"]
        or (pinned and not initial["snapshot_xmin"] == final["snapshot_xmin"] == data["xid"])
        or (
            not pinned
            and not int(initial["snapshot_xmin"]) < int(final["snapshot_xmin"]) <= 0xFFFFFFFF
        )
    ):
        raise ValueError("Incorrect steady updates or transaction horizon")
    if data["arm"] in ("A", "B"):
        return

    release = data["release"]
    released = release["released"]
    # The activity view reports 32-bit XIDs, while a snapshot exposes full XIDs.
    # Only the first epoch of a fresh fixture permits direct comparison.
    held_xmin = release["held"]["backend_xmin"]
    if (
        (held_xmin is not None and int(held_xmin) > 0xFFFFFFFF)
        or released["backend_xmin"] is not None
        or not int(data["xid"]) < int(released["snapshot_xmin"]) <= 0xFFFFFFFF
        or (not held_open and int(released["snapshot_xmin"]) > int(initial["snapshot_xmin"]))
    ):
        raise ValueError("Writer release did not advance the transaction horizon")
    samples = data["samples"]
    if sum(s["phase"] == "steady" for s in samples) != 120:
        raise ValueError("Expected exactly 120 steady reports")
    pid = release["marker"]["monitor_pid"]
    if (
        data.get("monitor") != dict(pid=pid, isolation="read committed", timeout="5s")
        or type(data["monitor"]["pid"]) is not int
    ):
        raise ValueError("Incorrect monitor identity, isolation or statement timeout")

    auxiliary = data.get("catchups")
    phases = catchup_phases(version)
    if not isinstance(auxiliary, list) or len(auxiliary) != len(phases):
        raise ValueError("Incomplete catch-up evidence")
    traces = [*data["barriers"], *auxiliary]
    # A single pass checks monotonic time and LSN across all waits. The
    # individual stage ceilings below differ after the first pgbench run.
    check_barriers(traces, version, 1 << 64)
    previous_end = 0
    previous_lsn = 0
    for phase, trace in zip((*TIMED_PHASES, *phases), traces, strict=True):
        start, end = trace.get("start_us"), trace.get("end_us")
        target = position(trace["target"])
        actual = position(trace["polls"][-1]["replay_lsn"])
        if (
            trace.get("phase") != phase
            or type(trace.get("monitor_pid")) is not int
            or trace["monitor_pid"] != pid
            or type(start) is not int
            or type(end) is not int
            or start <= 0
            or not previous_end <= start < end
            or trace["elapsed_ns"] > (end - start + 1) * 1000
        ):
            raise ValueError("Unexpected monitor, barrier order or duration")
        if phase in phases:
            flushed = position(trace.get("flush_lsn"))
            if not previous_lsn <= flushed < target:
                raise ValueError("Catch-up marker did not follow the primary flush")
        elif "flush_lsn" in trace:
            raise ValueError("Unexpected pre-query in a timed barrier")
        if phase not in ("release", "held", "final"):
            if not target < position(tp["flush_lsn"][0]) or actual > position(tp["flush_lsn"][0]):
                raise ValueError("Late setup barrier")
        else:
            stream, marker = (
                (timed, data["resolved_marker"]) if phase == "final" else (tp, release["marker"])
            )
            if (
                position(trace["flush_lsn"]) < position(stream["flush_lsn"][1])
                or trace["target"] != marker["target"]
                or start != marker["start_us"]
                or end > marker["end_us"]
                or actual > position(marker["replay_lsn"])
            ):
                raise ValueError("Release or final marker does not match the replay wait")
        previous_end = end
        previous_lsn = actual

    check_barrier_clocks(traces, tp["elapsed_ns"], timed["elapsed_ns"])
    _, image, pending, _, resolved = auxiliary
    before, after = map(position, data["steady_replay"])
    if held_open:
        observed = release["before"]["at_us"]
        last = position(release["pending"]["replay_lsn"])
        if (
            type(observed) is not int
            or not pending["end_us"] <= observed <= samples[2]["start_us"]
            or last > position(resolved["polls"][0]["replay_lsn"])
            or last > position(resolved["flush_lsn"])
        ):
            raise ValueError("Pending writer and final replay observations out of order")
    if (
        image["end_us"] > samples[0]["start_us"]
        or pending["start_us"] < samples[1]["end_us"]
        or pending["end_us"] > samples[2]["start_us"]
        or pending.get("rows") != [-2]
        or not before < after <= position(resolved["polls"][0]["replay_lsn"])
    ):
        raise ValueError("Incorrect initial image, pending visibility or final replay position")


def values(
    directory: Path,
    data: dict[str, Any],
    key: str,
    block: int,
    steady: bool = False,
    deferred: bool = False,
    version: int | None = None,
    held_layout: str | None = None,
) -> dict[str, float]:
    release_writer = version in (RELEASE_VERSION, QUALIFIED_VERSION)
    held_open = version == HELD_VERSION
    qualified = version in (QUALIFIED_VERSION, HELD_VERSION)
    actual_version = check_version(
        data, version == PROMPT_VERSION or qualified, deferred, steady, release_writer, held_layout
    )
    if version is not None and actual_version != version:
        raise ValueError("Incorrect engine evidence version")
    tp = json.loads((directory / "tp.json").read_text())
    if not held_open and {"held_layout", "primary_layout"} & tp.keys():
        raise ValueError("Unexpected layout in a legacy transaction stream")
    bounds = {"mixed": _transactions(directory, "mixed", tp)}
    if (
        key not in ORDER
        or data["arm"] != key
        or data["block"] != block
        or data["extension_ns"] != 0
        or "pg_duckdb" in data["writer_preload"]
        or "ltap_replica" in data["writer_preload"]
        or data.get("provider", "pg_duckdb") != ("ltap_replica" if deferred else "pg_duckdb")
        or ("mappings" in data) != (deferred and key == "H")
        or any(
            data[k] != tp[k] or not re.fullmatch("[0-9a-f]{32}", data[k])
            for k in ("tenant", "timeline")
        )
        or data["role_ns"] <= 0
        or ("samples" in data) != (key in "MNH")
        or ("barriers" in data) != (key in "MNH")
        or data.get("profile", "core") != ("steady" if steady else "core")
        or (directory / "long.json").exists() != steady
    ):
        raise ValueError("Incorrect writer, workload or arm")
    if deferred and key == "H":
        check_mappings(data, steady)
    metrics = {k: tp["metrics"][k] for k in sorted(HIGHER | LOWER)}
    metrics["primary_ms"] = _duration(data["primary_ns"])
    if steady:
        initial, final = data["maintenance"]
        if (
            initial.keys() != {"fact", "weights"}
            or initial != final
            or any(
                len(stats) != 3 or stats[0] != 1 or any(type(v) is not int or v < 0 for v in stats)
                for stats in initial.values()
            )
        ):
            raise ValueError("Missing initial VACUUM or maintenance during the stream")
        timed = json.loads((directory / "long.json").read_text())
        if release_writer or held_open:
            check_accounts(data.get("accounts"), pages=held_open)
            check_release(data, tp, timed)
            if held_open:
                check_layout(directory, data, tp)
                check_pages(data["accounts"], data.get("page_deltas"))
            if qualified:
                check_qualification(data, tp, timed)
        if (
            any(timed[k] != tp[k] for k in ("tenant", "timeline"))
            or any(_lsn(timed[k][0]) < _lsn(tp[k][1]) for k in ("flush_lsn", "last_record_lsn"))
            or any(timed["counters"][0][k] < v for k, v in tp["counters"][1].items())
        ):
            raise ValueError("Changed writer or regressed WAL between streams")
        bounds["steady"] = _transactions(directory, "steady", timed)
        check_steady_timing(directory, timed, data.get("samples"))
        if bounds["steady"][0] <= bounds["mixed"][1]:
            raise ValueError("Unordered transaction streams")
        if (release_writer or held_open) and not (
            bounds["mixed"][1] <= data["accounts"][0]["at_us"] <= bounds["steady"][0]
            and bounds["steady"][1] <= data["accounts"][1]["at_us"]
        ):
            raise ValueError("Account statistics overlap the transaction streams")
        for name in sorted(HIGHER | LOWER):
            metrics["steady." + name] = timed["metrics"][name]
    if key in "AB":
        return metrics

    engine = key == "H"
    first, repeat = data["barriers"]
    if not qualified:
        check_barriers(data["barriers"], actual_version, _lsn(tp["flush_lsn"][0]))
    if (
        not 0 < _lsn(first["target"]) < _lsn(repeat["target"]) < _lsn(tp["flush_lsn"][0])
        or int(data["xid"]) < 3
        or ("pg_duckdb" in data["reader_preload"]) != (engine and not deferred)
        or ("ltap_replica" in data["reader_preload"]) != (engine and deferred)
        or data["plan"].get("Custom Plan Provider") != ("LTAPReport" if engine else None)
    ):
        raise ValueError("Wrong replica or unordered barriers")
    metrics["replica_ms"] = _duration(data["replica_ns"])
    metrics["replay_ms"] = _duration(first["elapsed_ns"])
    metrics["repeat_replay_ms"] = _duration(repeat["elapsed_ns"])
    samples = data["samples"]
    phases = [s["phase"] for s in samples]
    if phases != [
        "first",
        "repeat",
        "pending",
        *(["mixed"] * phases.count("mixed")),
        *(["steady"] * phases.count("steady") if steady else []),
        "resolved",
    ]:
        raise ValueError("Missing report phase")
    if steady:
        before, after = map(_lsn, data["steady_replay"])
        start, end = map(_lsn, timed["flush_lsn"])
        if (
            (not release_writer and data.get("steady_xid") != data["xid"])
            or not _lsn(repeat["target"]) <= before <= start < after < _lsn(data["resolved_lsn"])
            or end >= _lsn(data["resolved_lsn"])
            or data["mixed"]["pid"] != data["steady"]["pid"]
            or data["steady"]["pid"] <= 0
            or not samples[2]["end_us"] <= data["mixed"]["start_us"]
            or data["mixed"]["end_us"] > data["steady"]["start_us"]
            or data["steady"]["end_us"] > samples[-1]["start_us"]
            or phases.count("steady") < 120
        ):
            raise ValueError("Lost reader, pending transaction or WAL replay progress")
        for phase, (begin, finish) in bounds.items():
            window = data[phase]
            if not window["start_us"] <= begin < finish <= window["end_us"] or any(
                s["start_us"] < window["start_us"] or s["end_us"] > window["end_us"]
                for s in samples
                if s["phase"] == phase
            ):
                raise ValueError(f"Timing outside {phase} window")
    expected = [[b, a * 528] for b, a in _expected(SMALL)]
    last = 0
    for sample in samples:
        phase = sample["phase"]
        if (
            sample["rows"] != expected
            or sample["client"] != 0
            or not last <= sample["start_us"] <= sample["end_us"]
            or not 0 < sample["elapsed_ns"] <= (sample["end_us"] - sample["start_us"] + 1) * 1000
        ):
            raise ValueError("Incorrect report, timing or client")
        last = sample["end_us"]
        if phase not in bounds:
            metrics[phase + "_ms"] = _duration(sample["elapsed_ns"])
        stats = sample["stats"]
        if engine:
            actions = {
                "first": ("build",),
                "repeat": ("hit",),
                "pending": ("pending_hit",),
                "mixed": ("pending_hit",),
                "steady": ("hit", "pending_hit") if release_writer else ("pending_hit",),
                "resolved": ("hit",),
            }
            if (
                sample["action"] not in actions[phase]
                or any(
                    type(v) is not int or v < 0
                    for v in [*stats.values(), *sample["engine"].values()]
                )
                or not 4096 <= stats["max_batch"] <= 128 * 291
                or stats["groups"] * stats["max_batch"] < SMALL
                or any(stats[k] != samples[0]["stats"][k] for k in ("groups", "max_batch"))
                or stats["events"] != 0
                or stats["facts"] != SMALL
                or stats["products"] != 32
                or not 2 <= stats["groups"] <= 4
                or stats["batches"] != stats["groups"]
                or stats["refreshed"] != (stats["groups"] if phase == "first" else 0)
                or sample["engine"]
                != dict(
                    fact_rows=SMALL,
                    fact_batches=stats["groups"],
                    weight_rows=1024,
                    weight_batches=1,
                    join_rows=32,
                )
            ):
                raise ValueError("Missing actual Arrow report or unexpected refresh")
        elif sample["action"] != "native" or stats or sample["engine"]:
            raise ValueError("Unexpected acceleration in native control")
    for phase, interval in bounds.items():
        latencies = _overlap(samples, phase, 1, interval)
        if qualified and phase == "steady" and len(latencies) != 120:
            raise ValueError("Steady report did not finish within the measured stream")
        metrics[phase + "_ms"] = statistics.median(latencies)
    return metrics


def summarize(
    root: Path,
    smoke: bool,
    steady: bool = False,
    deferred: bool = False,
    prompt_retry: bool = False,
    release_writer: bool = False,
    held_layout: str | None = None,
) -> dict[str, Any]:
    manifest = json.loads((root / "manifest.json").read_text())
    version = check_version(manifest, prompt_retry, deferred, steady, release_writer, held_layout)
    blocks = ["H"] if smoke else BLOCKS
    if manifest["blocks"] != blocks or manifest.get("profile", "core") != (
        "steady" if steady else "core"
    ):
        raise ValueError("Incomplete comparison")
    hashes = [manifest["sources"][p] for p in (STEADY_SOURCES if steady else SOURCES)]
    binaries = DEFERRED_BINARIES if deferred else ("postgres", "libduckdb.so", "pg_duckdb.so")
    if manifest.get("provider", "pg_duckdb") != (
        "ltap_replica" if deferred else "pg_duckdb"
    ) or manifest["pg"].keys() != {"prefix", *binaries}:
        raise ValueError("Unexpected provider binaries")
    hashes.extend(manifest["pg"][p] for p in binaries)
    for k in "B" if smoke else "AB":
        for binary in ("pageserver", "safekeeper"):
            server = manifest["servers"][k]
            if not smoke and BASES[k] not in server[binary]:
                raise ValueError("Wrong service build")
            hashes.append(server[binary + "_sha256"])
    if not all(re.fullmatch("[0-9a-f]{64}", h) for h in hashes):
        raise ValueError("Invalid digest")
    tenants = set()
    runs: dict[str, dict[str, list[float]]] = {}
    costs: dict[str, dict[str, list[int]]] = {}
    for block, sequence in enumerate(blocks, 1):
        for key in sequence:
            case, data = read(root, key, block, manifest["suffix"])
            if data["tenant"] in tenants:
                raise ValueError("Tenant reused")
            tenants.add(data["tenant"])
            for name, value in values(
                case, data, key, block, steady, deferred, version, held_layout
            ).items():
                runs.setdefault(name, {}).setdefault(key, []).append(value)
            if prompt_retry and key in "MNH":
                phases: tuple[str, ...] = TIMED_PHASES
                barriers = data["barriers"]
                if version in (QUALIFIED_VERSION, HELD_VERSION):
                    phases = (*TIMED_PHASES, *catchup_phases(version))
                    barriers = [*barriers, *data["catchups"]]
                for phase, barrier in zip(phases, barriers, strict=True):
                    extra = dict(
                        queries=barrier["attempts"],
                        extra_queries=barrier["attempts"] - 1,
                        thread_cpu_ns=barrier["thread_cpu_ns"],
                        sql_ns=sum(p["end_ns"] - p["start_ns"] for p in barrier["polls"]),
                        gap_ns=sum(p["gap_ns"] for p in barrier["polls"][1:]),
                    )
                    for field, amount in extra.items():
                        costs.setdefault(f"{phase}.{field}", {}).setdefault(key, []).append(amount)
    result = compare(runs, smoke)
    if prompt_retry:
        result["polling"] = {
            name: {k: dict(median=statistics.median(v), raw=v) for k, v in arms.items()}
            for name, arms in costs.items()
        }
    return result


def compare(runs: dict[str, dict[str, list[float]]], smoke: bool) -> dict[str, Any]:
    metrics = {}
    failures = []
    for name, arms in runs.items():
        medians = {k: statistics.median(v) for k, v in arms.items()}
        stats = {
            k: dict(median=medians[k], minimum=min(v), maximum=max(v), raw=v)
            for k, v in arms.items()
        }
        changes = {}
        for candidate in ("MNH" if "A" in arms else "H") if not smoke else "":
            for base in "AB" if "A" in arms else "MN":
                pct = (medians[candidate] / medians[base] - 1) * (
                    -100 if name.removeprefix("steady.") in HIGHER else 100
                )
                changes[f"{candidate}/{base}"] = pct
                if pct > 20:
                    failures.append(f"{name} {candidate}/{base} degraded {pct:.3f}%")
                if (
                    name
                    in (
                        "first_ms",
                        "repeat_ms",
                        "pending_ms",
                        "mixed_ms",
                        "steady_ms",
                        "resolved_ms",
                    )
                    and pct >= 0
                ):
                    failures.append(f"{name} no gain over {base}")
        metrics[name] = dict(values=stats, degradation_percent=changes)
    return dict(metrics=metrics, failures=failures)


def run(
    smoke: bool,
    fixed: Path | None,
    steady: bool = False,
    deferred: bool = False,
    prompt_retry: bool = False,
    release_writer: bool = False,
    held_layout: str | None = None,
) -> Path:
    version = profile_version(prompt_retry, deferred, steady, release_writer, held_layout)
    prefix = Path(os.environ["POSTGRES_DISTRIB_DIR"]).resolve()
    bins = {"B": Path(os.environ["NEON_BIN"]).resolve()}
    if not smoke:
        if fixed is None:
            raise ValueError("Pass --fixed-bin for a full campaign")
        bins["A"] = fixed.resolve()
    parent = Path(os.environ.get("TEST_OUTPUT", "test_output")).resolve()
    parent.mkdir(parents=True, exist_ok=True)
    root = Path(tempfile.mkdtemp(prefix="engine-mix-", dir=parent))
    print(f"Engine mix under {root}", flush=True)
    blocks = ["H"] if smoke else BLOCKS
    pg = provider_installation(prefix, deferred)
    suffix = "-std-fs" if os.getenv("PAGESERVER_VIRTUAL_FILE_IO_ENGINE") == "std-fs" else ""
    servers = {k: _identity(v, None if smoke else BASES[k]) for k, v in bins.items()}
    manifest = dict(
        format_version=version,
        blocks=blocks,
        profile="steady" if steady else "core",
        provider="ltap_replica" if deferred else "pg_duckdb",
        pg=pg,
        servers=servers,
        suffix=suffix,
        sources={
            p: hashlib.sha256(Path(p).read_bytes()).hexdigest()
            for p in (STEADY_SOURCES if steady else SOURCES)
        },
    )
    if prompt_retry:
        manifest["retry_policy"] = PROMPT_POLICY
    if release_writer:
        manifest["writer_policy"] = RELEASE_POLICY
    if held_layout:
        manifest.update(held_layout=held_layout, writer_policy=HELD_POLICY)
    (root / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    for block, sequence in enumerate(blocks, 1):
        for key in sequence:
            if provider_installation(prefix, deferred) != pg:
                raise ValueError("Changed installation")
            service = "A" if key in "AM" else "B"
            os.environ.update(
                NEON_BIN=str(bins[service]),
                LTAP_ENGINE_MIX=key,
                LTAP_ENGINE_STEADY=str(int(steady)),
                LTAP_ENGINE_DEFERRED=str(int(deferred)),
                LTAP_ENGINE_PROMPT_RETRY=str(int(prompt_retry)),
                LTAP_ENGINE_RELEASE_WRITER=str(int(release_writer)),
                LTAP_ENGINE_HELD_LAYOUT=held_layout or "",
                TEST_OUTPUT=str(root / f"{key}{block}"),
                LTAP_ENGINE_BLOCK=str(block),
            )
            run_cases({PATH: (CASE,)}, lfc=True)
            directory, data = read(root, key, block, suffix)
            values(directory, data, key, block, steady, deferred, version, held_layout)
    return root


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument(
        "--deferred", action="store_true", help="Use the standalone LTAP replica provider"
    )
    parser.add_argument(
        "--steady", action="store_true", help="Append a 60-second stream in every cell"
    )
    parser.add_argument(
        "--prompt-retry", action="store_true", help="Poll up to eight times before sleeping"
    )
    parser.add_argument(
        "--release-writer",
        action="store_true",
        help="Commit the pending writer before the 60-second stream",
    )
    parser.add_argument("--fixed-bin", type=Path)
    parser.add_argument(
        "--held-layout", choices=HELD_LAYOUTS, help="Keep the pending writer through both streams"
    )
    parser.add_argument("--replay", type=Path)
    args = parser.parse_args()
    root = args.replay or run(
        args.smoke,
        args.fixed_bin,
        args.steady,
        args.deferred,
        args.prompt_retry,
        args.release_writer,
        args.held_layout,
    )
    result = summarize(
        root,
        args.smoke,
        args.steady,
        args.deferred,
        args.prompt_retry,
        args.release_writer,
        args.held_layout,
    )
    path = root / "summary.json"
    if args.replay:
        if json.loads(path.read_text()) != result:
            raise SystemExit("Summary mismatch")
    else:
        path.write_text(json.dumps(result, indent=2) + "\n")
    if result["failures"]:
        raise SystemExit("\n".join(result["failures"]))
