#!/usr/bin/env python3
"""Run or replay serial PG17 guarded report ablations on one host."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import statistics
import tempfile
from pathlib import Path
from typing import Any

from ltap_baseline import check_cases, check_report, run_cases
from ltap_guard_mix import BASES, _identity, _lsn
from ltap_prototypes import check_pair, installation
from ltap_scan import LARGE, SMALL, _duration, _expected

PATH = "test_runner/performance/test_ltap_cache.py"
CASE = "test_ltap_cache_costs"
MODES = dict(A="guard", B="guard", O="guard", J="join", P="preagg", R="arrow", D="delta")
MODES.update(F="duck_join", G="duck_preagg", H="duck_delta")
ORDER = "".join(MODES)
MODES["U"] = "duck_reuse"
REUSE = "ABHU"
SMOKE = ["DFGH"]
BLOCKS = [ORDER[i:] + ORDER[:i] for i in range(4)]
PHASES = ["first", "repeat1", "repeat2", "repeat3", "changed"]
SOURCES = (PATH, "test_runner/fixtures/ltap_cache.py", "scripts/ltap_cache.py")


def campaign(smoke: bool, reuse: bool) -> tuple[list[str], int]:
    if reuse:
        return (["HU"], SMALL) if smoke else ([REUSE[i:] + REUSE[:i] for i in range(4)], LARGE)
    return (SMOKE, SMALL) if smoke else (BLOCKS, LARGE)


def values(
    data: dict[str, Any], key: str, block: int, limit: int, reuse: bool = False
) -> dict[str, float]:
    mode = MODES[key]
    guard = mode == "guard"
    samples = data["samples"]
    heap = data["heap_bytes"] // 8192
    groups = math.ceil(heap / 128)
    if (
        (data["arm"], data["block"], data["limit"], data["mode"]) != (key, block, limit, mode)
        or data["settings"] != ["analyst", "read committed", "32MB", "2", "256MB"]
        or data["plan"].get("Custom Plan Provider") != ("DuckDBScan" if guard else "LTAPReport")
        or [s["phase"] for s in samples] != PHASES
        or any(not re.fullmatch("[0-9a-f]{32}", data[name]) for name in ("tenant", "timeline"))
        or not 0 < _lsn(data["start_lsn"]) < _lsn(data["target"])
        or type(data["heap_bytes"]) is not int
        or data["heap_bytes"] % 8192
        or not limit / 185 <= heap <= limit / 150
    ):
        raise ValueError("Wrong campaign, heap, role, route or replay")
    results = [[b, a * 528] for b, a in _expected(limit)]
    latencies = []
    counters = {}
    for i, sample in enumerate(samples):
        phase = PHASES[i]
        if phase == "changed":
            for k in (1, limit // 2 + 1):
                results[k % 32][1] += 528 * (1 if k % 97 != 96 else -96)
        if sample["rows"] != results:
            raise ValueError("Stale or incorrect ordered report")
        latencies.append(_duration(sample["elapsed_ns"]))
        scans = sample["scans"]
        if (
            len(scans) != 2 * int(guard)
            or sample["bound"] != int(guard)
            or (
                guard
                and not all(
                    any(f"FROM public.{t}" in n and "IN PROCESS THREAD" in n for n in scans)
                    for t in ("fact", "weights")
                )
            )
        ):
            raise ValueError("Wrong guard execution")
        expected = "guard" if guard else "stream"
        if key in "RDFGHU":
            expected = (
                "build" if i == 0 else "hit" if i < 4 else "refresh" if key in "DHU" else "rebuild"
            )
        if sample["action"] != expected:
            raise ValueError(f"Expected {expected} for {phase}, saw {sample['action']}")
        stats = sample["stats"]
        if guard and stats:
            raise ValueError("Unexpected custom scan counters")
        if not guard and (
            any(type(v) is not int or v < 0 for v in stats.values())
            or stats["facts"] != limit
            or stats["products"] != (limit * 32 if key in "JF" else 32)
        ):
            raise ValueError("Wrong fact or product count")
        engine = sample["engine"]
        if key in "FGHU":
            if any(type(v) is not int for v in engine.values()) or engine != {
                "fact_rows": limit,
                "fact_batches": groups,
                "weight_rows": 1024,
                "weight_batches": 1,
                "join_rows": stats["products"],
            }:
                raise ValueError("Incorrect DuckDB input, batch or join count")
        elif engine:
            raise ValueError("Unexpected DuckDB Arrow consumer")
        if reuse and key in "HU":
            instance = sample["instance"]
            if (
                any(type(v) is not int or v < 0 for v in instance.values())
                or instance["kept"] != int(key == "U")
                or instance["reused"] != int(key == "U" and i > 0)
                or (instance["init_ns"] == 0) != bool(instance["reused"])
                or instance["idle_bytes"] > (8 * 1024 * 1024 if key == "U" else 0)
                or instance["rss_kib"] <= 0
                or not 1 <= instance["threads"] <= (2 if key == "U" else 1)
            ):
                raise ValueError("Incorrect instance lifetime or process measurements")
            for field in ("kept", "reused", "init_ns", "idle_bytes", "rss_kib", "threads"):
                counters[phase + "_" + field] = instance[field]
        if key in "JP" and any(
            stats[field] for field in ("groups", "refreshed", "batches", "max_batch", "events")
        ):
            raise ValueError("Streaming control used a cached image")
        if key in "RDFGHU":
            refreshed = 0 if expected == "hit" else 2 if expected == "refresh" else groups
            if (
                stats["groups"] != groups
                or stats["refreshed"] != refreshed
                or stats["batches"] != groups
                or not 4096 <= stats["max_batch"] <= 128 * 291
                or stats["max_batch"] * groups < limit
                or not (2 <= stats["events"] <= 65536 if i == 4 else stats["events"] == 0)
            ):
                raise ValueError("Missing change events, batch scan or replacement")
        deltas = [
            sample["after"][name] - sample["before"][name]
            for name in ("heap_blks_read", "heap_blks_hit", "getpage_wait_seconds_count")
        ]
        if not all(math.isfinite(x) and x >= 0 for x in deltas):
            raise ValueError("Invalid PG counter delta")
        blocks = sum(deltas[:2])
        if expected == "refresh":
            # With fillfactor 90 both changed IDs occupy full, distinct
            # groups, including on the smaller smoke fixture.
            if blocks != 256 or blocks >= heap:
                raise ValueError("Expected a two-group fact scan")
        elif blocks != (0 if expected == "hit" else heap):
            raise ValueError(f"Wrong heap access count for {expected}: {blocks} of {heap}")
        counters[phase + "_blocks"] = blocks
    return dict(
        first_ms=latencies[0],
        repeat_ms=statistics.median(latencies[1:4]),
        changed_ms=latencies[4],
        update_ms=_duration(data["update_ns"]),
        replay_ms=_duration(data["replay_ns"]),
        **counters,
    )


def read_cell(root: Path, key: str, block: int, suffix: str) -> dict[str, Any]:
    (folder,) = (root / f"{key}{block}").glob("ltap-*")
    node = f"{PATH}::{CASE}[release-pg17{suffix}]"
    lines = (folder / "collection.txt").read_text().splitlines()
    check_cases([node], [line for line in lines if "::" in line])
    check_report([node], folder / "results.xml")
    (path,) = folder.glob(f"{CASE}*/cache.json")
    data: dict[str, Any] = json.loads(path.read_text())
    return data


def summarize(root: Path, smoke: bool, reuse: bool = False) -> dict[str, Any]:
    meta = json.loads((root / "manifest.json").read_text())
    order, limit = campaign(smoke, reuse)
    if meta["blocks"] != order or meta["limit"] != limit:
        raise ValueError("Incomplete campaign")
    if not smoke:
        check_pair(meta["pg"]["old"], meta["pg"]["new"])
    hashes = [meta["sources"][key] for key in SOURCES]
    for build in ["new"] if smoke else ["old", "new"]:
        hashes.extend(
            meta["pg"][build][name] for name in ("postgres", "pg_duckdb.so", "libduckdb.so")
        )
    for service in "B" if smoke else "AB":
        server = meta["servers"][service]
        for name in ("pageserver", "safekeeper"):
            if not smoke and BASES[service] not in server[name]:
                raise ValueError("Wrong service revision")
            hashes.append(server[name + "_sha256"])
    if not all(re.fullmatch("[0-9a-f]{64}", h) for h in hashes):
        raise ValueError("Invalid source or build digest")
    runs: dict[str, dict[str, list[float]]] = {}
    tenants = set()
    for block, sequence in enumerate(order, 1):
        for key in sequence:
            data = read_cell(root, key, block, meta["suffix"])
            if data["tenant"] in tenants:
                raise ValueError("Tenant reused")
            tenants.add(data["tenant"])
            for metric, value in values(data, key, block, limit, reuse).items():
                runs.setdefault(metric, {}).setdefault(key, []).append(value)
    failures = []
    metrics = {}
    for metric, cells in runs.items():
        medians = {k: statistics.median(vals) for k, vals in cells.items()}
        stats = {
            k: dict(raw=vals, median=medians[k], minimum=min(vals), maximum=max(vals))
            for k, vals in cells.items()
        }
        changes = {}
        if not smoke and metric in ("first_ms", "repeat_ms", "changed_ms"):
            for k in "HU" if reuse else "OJPRDFGH":
                for base in "AB":
                    delta = (medians[k] / medians[base] - 1) * 100
                    changes[k + "/" + base] = delta
                    if delta > 20:
                        failures.append(f"{metric} {k}/{base} degraded {delta:.3f}%")
            if reuse:
                delta = (medians["U"] / medians["H"] - 1) * 100
                changes["U/H"] = delta
                if delta > 20 or (metric == "repeat_ms" and delta >= 0):
                    failures.append(f"{metric} U/H change {delta:.3f}%")
            for k, base in (
                []
                if reuse
                else {
                    "first_ms": [],
                    "repeat_ms": [("P", "J"), ("R", "P"), ("G", "F")],
                    "changed_ms": [("D", "R"), ("H", "G")],
                }[metric]
            ):
                changes[k + "/" + base] = (medians[k] / medians[base] - 1) * 100
                if medians[k] >= medians[base]:
                    failures.append(f"No improvement in {metric} {k}/{base}")
        metrics[metric] = dict(values=stats, change_percent=changes)
    return dict(metrics=metrics, failures=failures)


def run(smoke: bool, fixed: Path | None, previous: Path | None, reuse: bool = False) -> Path:
    stage = Path(os.environ["NEON_BIN"]).resolve()
    bins = {"B": stage}
    prefixes = {"new": Path(os.environ["POSTGRES_DISTRIB_DIR"]).resolve()}
    if not smoke:
        if not fixed or not previous:
            raise ValueError("Provide --fixed-bin and --previous-prefix")
        bins["A"] = fixed.resolve()
        prefixes["old"] = previous.resolve()
    services = {
        key: _identity(folder, None if smoke else BASES[key]) for key, folder in bins.items()
    }
    builds = {key: installation(prefix) for key, prefix in prefixes.items()}
    if not smoke:
        check_pair(builds["old"], builds["new"])
    parent = Path(os.getenv("TEST_OUTPUT", "test_output")).resolve()
    parent.mkdir(exist_ok=True, parents=True)
    root = Path(tempfile.mkdtemp(prefix="cache-", dir=parent))
    print(f"Cache reports under {root}", flush=True)
    order, limit = campaign(smoke, reuse)
    suffix = "-std-fs" if os.getenv("PAGESERVER_VIRTUAL_FILE_IO_ENGINE") == "std-fs" else ""
    meta = dict(
        blocks=order,
        limit=limit,
        servers=services,
        pg=builds,
        suffix=suffix,
        sources={s: hashlib.sha256(Path(s).read_bytes()).hexdigest() for s in SOURCES},
    )
    (root / "manifest.json").write_text(json.dumps(meta, indent=2) + "\n")
    for block, sequence in enumerate(order, 1):
        for key in sequence:
            service = "A" if key == "A" else "B"
            build = "old" if key in "AB" else "new"
            if installation(prefixes[build]) != builds[build]:
                raise ValueError("PG installation changed")
            os.environ.update(
                NEON_BIN=str(bins[service]),
                POSTGRES_DISTRIB_DIR=str(prefixes[build]),
                TEST_OUTPUT=str(root / f"{key}{block}"),
                LTAP_CACHE="1",
                LTAP_CACHE_REUSE=str(int(reuse)),
                LTAP_CACHE_LIMIT=str(limit),
                LTAP_CACHE_BLOCK=str(block),
                LTAP_CACHE_ARM=key,
                LTAP_CACHE_MODE=MODES[key],
            )
            run_cases({PATH: (CASE,)}, lfc=True)
            values(read_cell(root, key, block, suffix), key, block, limit, reuse)
    return root


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixed-bin", type=Path)
    parser.add_argument("--previous-prefix", type=Path)
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--reuse", action="store_true")
    parser.add_argument("--replay", type=Path)
    args = parser.parse_args()
    root = args.replay or run(args.smoke, args.fixed_bin, args.previous_prefix, args.reuse)
    result = summarize(root, args.smoke, args.reuse)
    path = root / "summary.json"
    if args.replay:
        if result != json.loads(path.read_text()):
            raise ValueError("Recomputed summary differs")
        print("Recomputed summary matches")
    else:
        path.write_text(json.dumps(result, indent=2) + "\n")
    if result["failures"]:
        raise SystemExit("\n".join(result["failures"]))


if __name__ == "__main__":
    main()
