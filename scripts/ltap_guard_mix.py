#!/usr/bin/env python3
"""Run four serial PG17 guard comparisons. Every run gets its own tenant and logs."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import statistics
import subprocess
import tempfile
from pathlib import Path
from typing import Any

from ltap_baseline import run_cases
from ltap_prototypes import HIGHER, LOWER, RC, check_pair, installation

MIX = {"test_runner/performance/test_ltap_guard_mix.py": ("test_ltap_guard_mix",)}
BASES = {
    "A": "b3df668d9093a4daf601b6da6b990c0fa6ea3e7c",
    "B": "0ffd47bb738c88b459eb024e61fee6662e8010bb",
}
MODES = {
    "A": "pure",
    "B": "pure",
    "C": "pure",
    "P": "preload",
    "N": "native",
    "L": "lfc",
    "D": "disabled",
    "O": "old",
    "G": "guard",
}
PROFILES = {
    "core": ("core",),
    "steady": ("steady",),
    "large": ("large",),
    "scale": ("t1", "t4", "m512", "c2", "c4"),
}


def _blocks(profile: str) -> list[str]:
    keys = "NLOG" if profile == "large" else "ABCPNLDOG"
    return [keys[i:] + keys[:i] for i in range(4)]


def _identity(folder: Path, required: str | None) -> dict[str, str]:
    result = {"path": str(folder)}
    for name in ("pageserver", "safekeeper"):
        binary = folder / name
        banner = subprocess.check_output([binary, "--version"], text=True).strip()
        if required and required not in banner:
            raise ValueError(f"Expected {required} in {banner}")
        result[name] = banner
        with binary.open("rb") as source:
            result[name + "_sha256"] = hashlib.file_digest(source, "sha256").hexdigest()
    return result


def _lsn(value: str) -> int:
    hi, lo = value.split("/")
    return (int(hi, 16) << 32) + int(lo, 16)


def _transactions(directory: Path, phase: str, tp: dict[str, Any]) -> tuple[int, int]:
    """Validate the independent PG17 completion, latency and WAL measurements."""
    fixed = phase == "mixed"
    (raw,) = directory.glob(("txn" if fixed else "steady") + ".*")
    count = tp["transactions"]
    if (fixed and count != 10000) or (not fixed and tp["elapsed_ns"] < 60_000_000_000):
        raise ValueError(f"Incomplete transaction stream in {directory}")
    counts = [0] * 4
    times = []
    latencies = []
    for line in raw.read_text().splitlines():
        client, seq, latency, script, sec, us = map(int, line.split())
        if not (
            0 <= client < 4
            and seq == counts[client] + 1
            and latency > 0
            and script == 0
            and sec > 0
            and 0 <= us < 1000000
        ):
            raise ValueError(f"Invalid transaction in {raw}: {line}")
        counts[client] += 1
        times.append(sec * 1000000 + us)
        latencies.append(latency)
    if len(times) != count or min(counts) < 1 or (fixed and counts != [2500] * 4):
        raise ValueError(f"Incomplete client sequences in {raw}")

    length = "-t2500" if fixed else "-T60"
    (lines,) = [
        lines
        for path in directory.glob("pgbench_*.stdout")
        if (lines := path.read_text().splitlines())
        and f"-N -n -c4 -j1 --random-seed=42 {length} -l " in lines[0]
    ]
    expected_count = "10000/10000" if fixed else str(count)
    if not {
        "transaction type: <builtin: simple update>",
        "scaling factor: 1",
        "number of clients: 4",
        "number of threads: 1",
        "number of failed transactions: 0 (0.000%)",
        f"number of transactions actually processed: {expected_count}",
    }.issubset(lines):
        raise ValueError(f"Incorrect PG17 workload in {directory}")
    (tps,) = [
        float(m[1])
        for line in lines
        if (m := re.fullmatch(r"tps = ([0-9.]+) \(without initial connection time\)", line))
    ]
    start, end = map(_lsn, tp["flush_lsn"])
    before, after = map(_lsn, tp["last_record_lsn"])
    wal = end - start
    if (
        wal <= 0
        or not (start <= before < after and end <= after)
        or (fixed and wal != tp["wal_bytes"])
        or tp["elapsed_ns"] <= (max(times) - min(times)) * 1000
    ):
        raise ValueError(f"Inconsistent timing or LSN in {directory}")
    initial, final = tp["counters"]
    for key in (
        "pageserver_wal_ingest_bytes_received_total",
        "pageserver_wal_ingest_records_committed_total",
    ):
        delta = final[key] - initial[key]
        if not math.isfinite(delta) or delta <= 0 or (fixed and tp["metrics"][key] != delta):
            raise ValueError(f"Inconsistent WAL counters in {directory}")
    latencies.sort()
    expected = {
        "tps": tps,
        "wal_bytes_per_commit": wal / count,
        "ingest_bytes_per_second": wal * 1e9 / tp["elapsed_ns"],
        **{f"p{p}_us": latencies[(p * count - 1) // 100] for p in (50, 95, 99)},
    }
    if any(tp["metrics"][name] != value for name, value in expected.items()):
        raise ValueError(f"Metric does not match raw data in {directory}")
    return min(times), max(times)


def _overlap(
    samples: list[dict[str, Any]], phase: str, clients: int, bounds: tuple[int, int]
) -> list[float]:
    first, last = bounds
    # The driver schedules one report per client after 100 ms and then
    # every 500 ms. The first pgbench completion is slightly later than
    # scheduling starts. Check the cadence before filtering edge reports.
    for client in range(clients):
        starts = [s["start_us"] for s in samples if s["phase"] == phase and s["client"] == client]
        if (
            not starts
            or abs(starts[0] - first - 100_000) > 100_000
            or last - starts[-1] > 500_000
            or any(abs(start - starts[0] - i * 500_000) > 100_000 for i, start in enumerate(starts))
        ):
            raise ValueError(f"Incomplete report cadence in {phase} for client {client}")
    matched = [
        s for s in samples if s["phase"] == phase and first <= s["start_us"] <= s["end_us"] <= last
    ]
    if {s["client"] for s in matched} != set(range(clients)):
        raise ValueError(f"Incomplete overlap in {phase}")
    return [s["elapsed_ns"] / 1e6 for s in matched]


def _configuration(result: dict[str, Any], key: str, profile: str) -> None:
    if (
        profile not in {p for group in PROFILES.values() for p in group}
        or key not in _blocks(profile)[0]
    ):
        raise ValueError(f"Unexpected mode {key} for profile {profile}")
    clients = {"c2": 2, "c4": 4}.get(profile, 1)
    threads = {"t1": 1, "t4": 4}.get(profile, 2)
    memory = 512 if profile == "m512" else 256
    if (
        result["mode"] != MODES[key]
        or result["profile"] != profile
        or result["clients"] != clients
        or result["threads"] != threads
        or result["memory_mib"] != memory
        or (result["heap_bytes"] > 96 * 1024 * 1024) != (profile == "large")
    ):
        raise ValueError(f"Configuration mismatch for {profile}/{key}")
    endpoint = result.get("endpoint_ns", 0)
    extension = result.get("extension_ns", -1)
    if not 0 < endpoint <= result["primary_ns"] or (
        (extension <= 0 or endpoint + extension != result["primary_ns"])
        if key in "PDOG"
        else extension != 0
    ):
        raise ValueError("Inconsistent startup measurements")
    if key not in "NLDOG":
        return
    if (
        not 0 < _lsn(result.get("target", "0/0")) < _lsn(result.get("repeat_target", "0/0"))
        or result.get("repeat_replay_ns", 0) <= 0
    ):
        raise ValueError("Incomplete replay barriers")
    cache = result.get("cache", [])
    if len(cache) != 4 or any(len(c) != 3 or min(c) < 0 for c in cache):
        raise ValueError("Missing cache measurements")
    before, cold, warm, refill = cache
    if (
        cold[0] <= before[0]
        or refill[0] <= warm[0]
        or (profile == "large" and warm[0] <= cold[0])
        or (
            profile != "large"
            and (warm[0] != cold[0] or warm[1] <= cold[1] or (refill[2] > warm[2]) != (key != "N"))
        )
    ):
        raise ValueError("Inconsistent cache measurements")
    fast = key in "OG"
    if (result["plan"].get("Custom Plan Provider") == "DuckDBScan") != fast:
        raise ValueError("Unexpected plan provider")
    for field in ("resources_before", "resources_after"):
        readings = result[field]
        if len(readings) != clients or any(
            r["VmHWM"] <= 0 or min(r["read_bytes"], r["write_bytes"]) < 0 for r in readings
        ):
            raise ValueError("Missing resource measurements")
    if fast and any(r["Threads"] != threads for r in result["resources_after"]):
        raise ValueError("Unexpected number of backend threads")
    phases = {"cold", "warm", "refill"}
    if profile != "large":
        phases.add("mixed")
    if profile == "steady":
        phases.add("steady")
    samples = result["samples"]
    if {s["phase"] for s in samples} != phases:
        raise ValueError("Incorrect report phases")
    ends = [0] * clients
    for s in samples:
        client = s["client"]
        if (
            s["scans"] != (2 if fast else 0)
            or not 0 <= client < clients
            or s["start_us"] < ends[client]
            or not 0 < s["elapsed_ns"] <= (s["end_us"] - s["start_us"] + 1) * 1000
        ):
            raise ValueError("Invalid execution sample")
        ends[client] = s["end_us"]


def _run_values(directory: Path, key: str, profile: str) -> dict[str, float]:
    result = json.loads((directory / "mix.json").read_text())
    _configuration(result, key, profile)
    values = {"primary_start_ms": result["primary_ns"] / 1e6}
    cases = [] if profile == "large" else [("tp.json", "mixed")]
    if profile == "steady":
        cases.append(("long.json", "steady"))
    for filename, phase in cases:
        tp = json.loads((directory / filename).read_text())
        bounds = _transactions(directory, phase, tp)
        for metric in sorted(HIGHER | LOWER):
            values[phase + "." + metric] = tp["metrics"][metric]
        if key in "NLDOG":
            overlap = _overlap(result["samples"], phase, result["clients"], bounds)
            values[phase + ".report_ms"] = statistics.median(overlap)
    if key in "NLDOG":
        values["replica_start_ms"] = result["replica_ns"] / 1e6
        values["replay_ms"] = result["replay_ns"] / 1e6
        samples = result["samples"]
        for phase in ("cold", "warm", "refill"):
            (elapsed,) = [s["elapsed_ns"] for s in samples if s["phase"] == phase]
            values[phase + ".report_ms"] = elapsed / 1e6
    if any(not math.isfinite(v) or v <= 0 for v in values.values()):
        raise ValueError(f"Invalid measurements in {directory}")
    return values


def summarize(root: Path, profile: str) -> list[str]:
    """Rebuild medians and both directional baseline comparisons from raw runs."""
    runs: dict[str, dict[str, list[float]]] = {}
    for number, block in enumerate(_blocks(profile), 1):
        for key in block:
            (directory,) = (root / f"{key}{number}").glob("ltap-*/test_ltap_guard_mix*")
            for metric, value in _run_values(directory, key, profile).items():
                runs.setdefault(metric, {}).setdefault(key, []).append(value)
    failures = []
    summary: dict[str, Any] = {}
    for metric, values in sorted(runs.items()):
        stats = {
            key: dict(
                raw=series,
                median=statistics.median(series),
                minimum=min(series),
                maximum=max(series),
            )
            for key, series in values.items()
        }
        medians = {key: statistics.median(series) for key, series in values.items()}
        print(profile, metric, medians, flush=True)
        comparisons: list[tuple[str, str]] = []
        name = metric.split(".")[-1]
        if name in HIGHER | LOWER or (name == "primary_start_ms" and profile != "large"):
            comparisons.extend((key, base) for key in medians if key not in BASES for base in BASES)
        comparisons.append(("G", "O"))
        changes = {}
        for key, base in comparisons:
            delta = (medians[key] / medians[base] - 1) * (-100 if name in HIGHER else 100)
            changes[f"{key}/{base}"] = delta
            if delta > 20:
                failures.append(f"{profile} {metric} {key} vs {base} degraded {delta:.3f}%")
        if name == "report_ms":
            for native in "NL":
                if medians["G"] >= medians[native]:
                    failures.append(f"{profile} {metric} no acceleration over {native}")
        summary[metric] = dict(values=stats, degradation_percent=changes)
    (root / "summary.json").write_text(
        json.dumps(dict(metrics=summary, failures=failures), indent=2) + "\n"
    )
    return failures


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixed-bin", type=Path, required=True)
    parser.add_argument("--previous-bin", type=Path, required=True)
    parser.add_argument("--previous-pg-install", type=Path, required=True)
    parser.add_argument("--suite", choices=[*PROFILES, "all"], default="core")
    args = parser.parse_args()
    current = Path(os.getenv("POSTGRES_DISTRIB_DIR", "pg_install")).resolve()
    previous = args.previous_pg_install.resolve()
    builds = {"old": installation(previous), "guard": installation(current)}
    check_pair(builds["old"], builds["guard"])
    bins = {
        "A": args.fixed_bin.resolve(),
        "B": args.previous_bin.resolve(),
        "C": Path(os.getenv("NEON_BIN", "target/release")).resolve(),
    }
    servers = {key: _identity(folder, BASES.get(key)) for key, folder in bins.items()}
    parent = Path(os.getenv("TEST_OUTPUT", "test_output")).resolve()
    parent.mkdir(parents=True, exist_ok=True)
    root = Path(tempfile.mkdtemp(prefix="guard-mix-", dir=parent))
    print(f"Guard comparison under {root}", flush=True)
    profiles = (
        tuple(p for group in PROFILES.values() for p in group)
        if args.suite == "all"
        else PROFILES[args.suite]
    )
    (root / "manifest.json").write_text(
        json.dumps(
            dict(
                profiles=profiles,
                servers=servers,
                builds=builds,
                modes=MODES,
                blocks={p: _blocks(p) for p in profiles},
            ),
            indent=2,
        )
        + "\n"
    )
    failures = []
    # Matching server and DuckDB hashes cannot distinguish the early
    # phase-two plugin from the build with corrected permission errors.
    # Require the exact previous RC suite before measuring either plugin.
    os.environ.update(
        NEON_BIN=str(bins["B"]),
        POSTGRES_DISTRIB_DIR=str(previous),
        TEST_OUTPUT=str(root / "previous-rc"),
        LTAP_PROTOTYPES="1",
    )
    run_cases(RC, lfc=True)
    os.environ.pop("LTAP_PROTOTYPES")
    for profile in profiles:
        for number, block in enumerate(_blocks(profile), 1):
            for key in block:
                folder = root / profile / f"{key}{number}"
                installation_name = "old" if key == "O" else "guard"
                prefix = previous if key == "O" else current
                if installation(prefix) != builds[installation_name]:
                    raise ValueError(f"PG installation changed during {profile} {key}{number}")
                os.environ.update(
                    NEON_BIN=str(bins.get(key, bins["C"])),
                    POSTGRES_DISTRIB_DIR=str(prefix),
                    TEST_OUTPUT=str(folder),
                    LTAP_GUARD_MODE=MODES[key],
                    LTAP_GUARD_PROFILE=profile,
                )
                run_cases(MIX, lfc=True)
        failures.extend(summarize(root / profile, profile))
    if failures:
        raise SystemExit("\n".join(failures))


if __name__ == "__main__":
    main()
