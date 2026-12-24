#!/usr/bin/env python3
"""Compare native, session-private and replica-wide Arrow reports on PG17."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import statistics
import tempfile
from pathlib import Path
from typing import Any

from ltap_baseline import PHASE4_BASES, check_cases, check_report, run_cases
from ltap_engine_mix import DEFERRED_BINARIES, check_mappings, provider_installation
from ltap_guard_mix import BASES, _identity, _lsn
from ltap_scan import SMALL, _expected

CASE = "test_runner/performance/test_ltap_shared.py"
NAME = "test_ltap_shared"
ORDER = "ABPS"
BLOCKS = [ORDER[i:] + ORDER[:i] for i in range(4)]
PHASES = ["first", "independent", "warm1", "warm2", "warm3", "changed"]
SOURCES = (
    CASE,
    "scripts/ltap_shared.py",
    "scripts/ltap_baseline.py",
    "scripts/ltap_engine_mix.py",
    "scripts/ltap_guard_mix.py",
    "scripts/ltap_scan.py",
    "test_runner/fixtures/ltap_shared.py",
    "test_runner/fixtures/ltap_cache.py",
    "test_runner/fixtures/ltap_guard.py",
    "test_runner/performance/test_ltap_engine_mix.py",
)
Data = dict[str, Any]


def _sessions(data: Data, mode: str, groups: int) -> tuple[int, int]:
    first, second = data["sessions"]
    for session in (first, second):
        settings = session["settings"]
        pid, user, role, database = settings[:4]
        maps = session["mappings"]
        plan = session["plan"]
        accelerated = mode == "duck_delta"
        if (
            not pid > 0
            or user != "analyst"
            or role <= 0
            or database <= 0
            or settings[4:-1]
            != [
                True,
                data["tenant"],
                data["timeline"],
                "read committed",
                "32MB",
                256 << 20,
                "2",
                "256MB",
                mode,
                "2",
                "off",
                str(groups),
                "65536",
                "on",
                "on",
            ]
            or "ltap_replica" not in settings[-1]
            or "pg_duckdb" in settings[-1]
            or pid != maps["before_plan"]["reader"]["pid"]
            or session["ready_ns"] <= 0
        ):
            raise ValueError("Invalid reader identity, verification setting or replica layout")
        if accelerated:
            check_mappings(session, False)
            if plan.get("Custom Plan Provider") != "LTAPReport":
                raise ValueError("Expected accelerated report")
        else:
            nodes = [plan]
            relations = set()
            while nodes:
                node = nodes.pop()
                if "Custom Plan Provider" in node:
                    raise ValueError("Unexpected custom provider in native plan")
                if "Relation Name" in node:
                    relations.add(node["Relation Name"])
                nodes.extend(node.get("Plans", []))
            if relations != {"fact", "weights"} or maps.keys() != {
                "before_plan",
                "after_plan",
                "after_first",
            }:
                raise ValueError("Incomplete native plan or loading evidence")
            baseline = maps["before_plan"]
            if (
                baseline.keys() != {"postmaster", "reader", "monitor"}
                or len({actor["pid"] for actor in baseline.values()}) != 3
                or any(actor["libraries"] != ["ltap_replica.so"] for actor in baseline.values())
                or any(mapping != baseline for mapping in maps.values())
            ):
                raise ValueError("Unexpected engine load in native control")
    builder, reader = first["settings"][0], second["settings"][0]
    exit_sample = data["exit"]
    if (
        builder == reader
        or first["settings"][1:] != second["settings"][1:]
        or exit_sample["remaining"] != 0
        or exit_sample["pid"] != builder
        or not first["ready_ns"]
        < data["samples"][0]["start_ns"]
        < data["samples"][0]["end_ns"]
        < exit_sample["at_ns"]
        < second["ready_ns"]
        < data["samples"][1]["start_ns"]
        or any(
            first["mappings"]["after_first"][key] != second["mappings"]["before_plan"][key]
            for key in ("monitor", "postmaster")
        )
        or second["final"] != second["mappings"]["after_first"]
    ):
        raise ValueError("Lost reader or reused builder backend")
    return builder, reader


def _change(data: Data) -> None:
    change = data["change"]
    old, new = change["old"], change["new"]
    if (
        old[:3] != [1, 1, 1]
        or new[:3] != [1, 1, 2]
        or old[3] == new[3]
        or not all(re.fullmatch(r"\(0,[1-9][0-9]*\)", row[3]) for row in (old, new))
        or not 0 < _lsn(data["initial"]) < _lsn(change["target"]) <= _lsn(change["replay"])
        or not data["samples"][-2]["end_ns"]
        < change["start_ns"]
        < change["ack_ns"]
        < change["done_ns"]
        < data["samples"][-1]["start_ns"]
    ):
        raise ValueError("Invalid update, changed heap group or missing replica replay")


def _engine(
    sample: Data, action: str, heap: int, blocks: int, generation: int | None
) -> int | None:
    stats, engine, instance, shared = (sample[k] for k in ("stats", "engine", "instance", "shared"))
    notices = sample["notices"]
    if action == "native":
        if (
            any("LTAP" in n for n in notices)
            or stats
            or engine
            or instance
            or shared
            or blocks <= 0
        ):
            raise ValueError("Missing native scan or unexpected acceleration")
        return None
    groups = (heap + 127) // 128
    refreshed = {"build": groups, "hit": 0, "refresh": 1}[action]
    if (
        any(
            type(v) is not int or v < 0
            for record in (stats, engine, instance, shared)
            for v in record.values()
        )
        or stats["groups"] != groups
        or stats["batches"] != groups
        or stats["refreshed"] != refreshed
        or not 4096 <= stats["max_batch"] <= 128 * 291
        or stats["max_batch"] * groups < SMALL
        or stats["facts"] != SMALL
        or stats["products"] != 32
        or not (1 <= stats["events"] <= 65536 if action == "refresh" else stats["events"] == 0)
        or engine
        != dict(
            fact_rows=SMALL, fact_batches=groups, weight_rows=1024, weight_batches=1, join_rows=32
        )
        or instance["reused"] != 0
        or instance["kept"] != 0
        or instance["idle_bytes"] != 0
        or not 0 < instance["init_ns"] <= sample["end_ns"] - sample["start_ns"]
        or blocks != {"build": heap, "hit": 0, "refresh": 128}[action]
    ):
        raise ValueError("Incorrect fact heap access, Arrow batches or engine execution")
    # Check that the counters agree with notices from the timed statement.
    expected = [
        f"LTAP instance reused=0 kept=0 init_ns={instance['init_ns']} idle_bytes=0",
        f"LTAP DuckDB mode=duck_delta fact_rows={SMALL} fact_batches={groups} weight_rows=1024 weight_batches=1 join_rows=32",
        f"LTAP report mode=duck_delta action={action} groups={groups} refreshed={refreshed} batches={groups} "
        f"max_batch={stats['max_batch']} events={stats['events']} facts={SMALL} products=32",
    ]
    if generation is not None:
        if (
            shared["generation"] != generation
            or shared["evicted"] != 0
            or shared["saved"] not in (0, 1)
            or (action != "hit" and shared["saved"] != 1)
        ):
            raise ValueError("Missing shared image or incorrect generation")
        expected.append(f"LTAP shared generation={generation} saved={shared['saved']} evicted=0")
        generation += shared["saved"]
    elif shared:
        raise ValueError("Unexpected shared image on private reader")
    if sorted(n[n.index("LTAP ") :].strip() for n in notices if "LTAP " in n) != sorted(expected):
        raise ValueError("Provider counters differ from timed notices")
    return generation


def values(data: Data, key: str) -> Data:
    active = key in ("P", "S")
    groups = 8 if key == "S" else 0
    size = data["reservation"]
    heap = data["heap_bytes"] // 8192
    if (
        key not in tuple(ORDER)
        or data["arm"] != key
        or [s["phase"] for s in data["samples"]] != PHASES
        or data["primary"] != [data["tenant"], data["timeline"], "256MB", 0, "on", False]
        or any(not re.fullmatch("[0-9a-f]{32}", data[k]) for k in ("tenant", "timeline"))
        or data["heap_bytes"] % 8192
        or not SMALL / 185 <= heap <= SMALL / 150
        or not (groups * 297984 < size <= groups * 297984 + 1024 if groups else size == 0)
    ):
        raise ValueError("Wrong arm, primary, heap or reservation")
    times = [
        *(session["ready_ns"] for session in data["sessions"]),
        data["exit"]["at_ns"],
        *(data["change"][k] for k in ("start_ns", "ack_ns", "done_ns")),
        *(sample[k] for sample in data["samples"] for k in ("start_ns", "end_ns")),
    ]
    if any(type(t) is not int or t <= 0 for t in times):
        raise ValueError("Invalid monotonic timestamp")
    builder, reader = _sessions(data, "duck_delta" if active else "guard", groups)
    _change(data)
    expected = [[bucket, amount * 528] for bucket, amount in _expected(SMALL)]
    latency = []
    heap_blocks = []
    previous = 0
    counters = [0, 0]
    generation = 0 if groups else None
    for i, sample in enumerate(data["samples"]):
        if sample["phase"] == "changed":
            expected[1][1] += 528
        action = "native"
        if active:
            action = (
                "build" if i == 0 or (i == 1 and not groups) else "refresh" if i == 5 else "hit"
            )
        if (
            sample["action"] != action
            or sample["rows"] != expected
            or sample["pid"] != (builder if i == 0 else reader)
            or not previous < sample["start_ns"] < sample["end_ns"]
            or any("LTAP reference" in n or "PostgresTableReader" in n for n in sample["notices"])
        ):
            raise ValueError("Wrong statement order, backend, path or ordered rows")
        previous = sample["end_ns"]
        latency.append((previous - sample["start_ns"]) / 1e6)
        # Both connections use the same cumulative fact counters. A reset
        # between statements destroys the evidence for a zero-block hit.
        before, after = sample["before"], sample["after"]
        if (
            len(before) != 2
            or len(after) != 2
            or any(
                type(lo) is not int or type(hi) is not int or not prior <= lo <= hi
                for prior, lo, hi in zip(counters, before, after, strict=True)
            )
        ):
            raise ValueError("Invalid or regressing fact access counters")
        counters = after
        blocks = sum(after) - sum(before)
        heap_blocks.append(blocks)
        generation = _engine(sample, action, heap, blocks, generation)
    return dict(
        first_ms=latency[0],
        independent_ms=latency[1],
        warm_ms=statistics.median(latency[2:5]),
        changed_ms=latency[5],
        individual_ms=latency,
        heap_blocks=heap_blocks,
        reservation_bytes=size,
    )


def _sources() -> dict[str, str]:
    return {path: hashlib.sha256(Path(path).read_bytes()).hexdigest() for path in SOURCES}


def _build(manifest: Data, key: str, number: int) -> Data:
    return dict(
        block=number,
        pg=manifest["pg"],
        sources=manifest["sources"],
        server=manifest["servers"]["A" if key == "A" else "B"],
        **({"profile": "phase4"} if manifest["version"] == 2 else {}),
    )


def read(root: Path, manifest: Data, key: str, number: int) -> Data:
    (run,) = (root / f"{key}{number}").glob("ltap-*")
    expected = [f"{CASE}::{NAME}[release-pg17{manifest['suffix']}]"]
    check_cases(
        expected,
        [line for line in (run / "collection.txt").read_text().splitlines() if "::" in line],
    )
    check_report(expected, run / "results.xml")
    (path,) = run.glob(f"{NAME}*/shared.json")
    data: Data = json.loads(path.read_text())
    if data["build"] != _build(manifest, key, number):
        raise ValueError("Mismatched shared-cache build or block")
    return data


def _compare(metrics: Data, smoke: bool, phase4: bool) -> tuple[dict[str, float], list[str]]:
    comparisons: dict[str, float] = {}
    failures: list[str] = []
    if smoke:
        return comparisons, failures
    for metric, stats in metrics.items():
        for arm in "SP" if phase4 else "S":
            for base in "ABP" if arm == "S" else "AB":
                candidate, reference = stats[arm]["median"], stats[base]["median"]
                loss = (candidate / reference - 1) * 100
                label = f"{metric} {arm}/{base}"
                comparisons[label] = loss
                if loss > 20:
                    failures.append(f"{label} degraded {loss:.3f}%")
                if phase4 and metric == "warm_ms" and base in "AB" and candidate >= reference:
                    failures.append(f"{label} no acceleration")
    if len(comparisons) != (20 if phase4 else 12):
        raise ValueError("Missing shared-cache comparison")
    return comparisons, failures


def summarize(root: Path, smoke: bool, *, phase4: bool = False, execute: bool = False) -> Data:
    bases = PHASE4_BASES if phase4 else BASES
    manifest = json.loads((root / "manifest.json").read_text())
    blocks = ["BPS"] if smoke else BLOCKS
    pg = manifest["pg"]
    if (
        manifest["version"] != (2 if phase4 else 1)
        or manifest["blocks"] != blocks
        or manifest["suffix"] not in ("", "-std-fs")
        or manifest["servers"].keys() != ({"B"} if smoke else {"A", "B"})
        or manifest["sources"].keys() != set(SOURCES)
        or pg.keys() != {"prefix", *DEFERRED_BINARIES}
    ):
        raise ValueError("Incorrect shared-cache campaign")
    hashes = [*manifest["sources"].values(), *(pg[name] for name in DEFERRED_BINARIES)]
    for key, server in manifest["servers"].items():
        for binary in ("pageserver", "safekeeper"):
            if not smoke and bases[key] not in server[binary]:
                raise ValueError("Incorrect reference binary")
            hashes.append(server[binary + "_sha256"])
    if any(not re.fullmatch("[a-f0-9]{64}", h) for h in hashes):
        raise ValueError("Invalid build digest")
    tenants = set()
    timelines = set()
    cells = {}
    statements = set()
    for number, order in enumerate(blocks, 1):
        for key in order:
            cell = f"{key}{number}"
            if execute:
                build = _build(manifest, key, number)
                server = build["server"]
                if (
                    _sources() != manifest["sources"]
                    or _identity(Path(server["path"]), None) != server
                    or provider_installation(Path(pg["prefix"]), True) != pg
                ):
                    raise ValueError("Build changed during campaign")
                os.environ.update(
                    NEON_BIN=server["path"],
                    POSTGRES_DISTRIB_DIR=pg["prefix"],
                    TEST_OUTPUT=str(root / cell),
                    LTAP_SHARED_BENCH="1",
                    LTAP_SHARED_ARM=key,
                    LTAP_SHARED_BUILD=json.dumps(build),
                )
                run_cases({CASE: (NAME,)}, lfc=True)
            data = read(root, manifest, key, number)
            if data["tenant"] in tenants or data["timeline"] in timelines:
                raise ValueError("Tenant or timeline reused")
            tenants.add(data["tenant"])
            timelines.add(data["timeline"])
            statements.add(data["sql"])
            cells[cell] = values(data, key)
            print(cell, cells[cell], flush=True)
    if (
        len(statements) != 1
        or not next(iter(statements))
        or cells.keys() != {p.name for p in root.iterdir() if p.is_dir()}
    ):
        raise ValueError("Different SQL or extra cells")
    metrics = {}
    for metric in ("first_ms", "independent_ms", "warm_ms", "changed_ms"):
        stats = {}
        for key in blocks[0]:
            samples = [cells[f"{key}{number}"][metric] for number in range(1, len(blocks) + 1)]
            stats[key] = dict(
                raw=samples,
                median=statistics.median(samples),
                minimum=min(samples),
                maximum=max(samples),
            )
        metrics[metric] = stats
    comparisons, failures = _compare(metrics, smoke, phase4)
    return dict(
        smoke=smoke,
        blocks=blocks,
        cells=cells,
        metrics=metrics,
        degradation_percent=comparisons,
        failures=failures,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--fixed-bin", type=Path)
    parser.add_argument("--replay", type=Path)
    parser.add_argument("--phase4", action="store_true", help="qualify both caches against A and B")
    args = parser.parse_args()
    bases = PHASE4_BASES if args.phase4 else BASES
    if args.replay:
        root = args.replay
        result = summarize(root, args.smoke, phase4=args.phase4)
        if result != json.loads((root / "summary.json").read_text()):
            raise ValueError("Summary differs from replay")
    else:
        bins = {"B": Path(os.environ["NEON_BIN"]).resolve()}
        if not args.smoke:
            if args.fixed_bin is None:
                parser.error("full comparison requires --fixed-bin")
            bins["A"] = args.fixed_bin.resolve()
        pg = provider_installation(Path(os.environ["POSTGRES_DISTRIB_DIR"]).resolve(), True)
        parent = Path(os.getenv("TEST_OUTPUT", "test_output")).resolve()
        parent.mkdir(parents=True, exist_ok=True)
        root = Path(tempfile.mkdtemp(prefix="shared-", dir=parent))
        print(f"Shared Arrow results under {root}", flush=True)
        manifest = dict(
            version=2 if args.phase4 else 1,
            blocks=["BPS"] if args.smoke else BLOCKS,
            suffix="-std-fs" if os.getenv("PAGESERVER_VIRTUAL_FILE_IO_ENGINE") == "std-fs" else "",
            pg=pg,
            sources=_sources(),
            servers={
                key: _identity(folder, None if args.smoke else bases[key])
                for key, folder in bins.items()
            },
        )
        (root / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        result = summarize(root, args.smoke, phase4=args.phase4, execute=True)
        (root / "summary.json").write_text(json.dumps(result, indent=2) + "\n")
    print(root, flush=True)
    if result["failures"]:
        raise SystemExit("\n".join(result["failures"]))


if __name__ == "__main__":
    main()
