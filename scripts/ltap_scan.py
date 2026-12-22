#!/usr/bin/env python3
"""Closed PG17 replica and snapshot-local column cache diagnostics."""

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
from typing import TYPE_CHECKING, Any

from ltap_baseline import check_cases, check_report, run_cases
from ltap_guard_mix import BASES, _identity, _lsn
from ltap_prototypes import installation

if TYPE_CHECKING:
    from collections.abc import Iterator

PATH = "test_runner/performance/test_ltap_scan.py"
CASE = "test_ltap_scan"
BLOCKS = ("ABCD", "BCDA", "CDAB", "DABC")
ONLINE = ["guarded", "native", "scan", "rewrite"]
LOCAL = ("arrow", "ctas", "flat")
LARGE = 4194304
SMALL = 65536
SOURCES = (PATH, "test_runner/fixtures/ltap_arrow.py", "scripts/ltap_scan.py")


def _expected(limit: int) -> list[list[int]]:
    # The sequence for each bucket repeats after 97 entries.
    cycles, extra = divmod(limit // 32, 97)
    return [
        [b, cycles * 4656 + sum(((b or 32) + 32 * i) % 97 for i in range(extra))] for b in range(32)
    ]


def _plan(plan: dict[str, Any], kind: str, limit: int, rewrite: bool) -> None:
    nodes = list(plan["children"])
    scans, joins = [], []
    while nodes:
        n = nodes.pop()
        nodes.extend(n["children"])
        if n["operator_type"] == "TABLE_SCAN":
            scans.append((n["operator_name"].strip(), n["operator_cardinality"]))
        if n["operator_type"] == "HASH_JOIN":
            joins.append(n["operator_cardinality"])
    method = "SEQ_SCAN" if kind == "ctas" else "ARROW_SCAN"
    if sorted(scans) != [(method, 1024), (method, limit)] or joins != [
        32 if rewrite else limit * 32
    ]:
        raise ValueError("Unexpected local scan or join")


def _nodes(plan: dict[str, Any]) -> Iterator[dict[str, Any]]:
    yield plan
    for child in plan.get("Plans", []):
        yield from _nodes(child)


def _native_plan(plan: dict[str, Any], name: str) -> None:
    nodes = list(_nodes(plan))
    tables = sorted(n["Relation Name"] for n in nodes if "Relation Name" in n)
    joins = [n for n in nodes if n.get("Node Type") in ("Hash Join", "Merge Join", "Nested Loop")]
    aggregates = [n for n in nodes if n.get("Node Type") == "Aggregate"]
    if name == "scan":
        if tables != ["fact"] or joins or not aggregates:
            raise ValueError("Wrong scan control")
        return
    if tables != ["fact", "weights"] or len(joins) != 1:
        raise ValueError("Missing native two-table join")
    join = joins[0]
    sides = join.get("Plans", [])
    reduced = [any(n in aggregates for n in _nodes(side)) for side in sides]
    above = any(join in _nodes(a) for a in aggregates)
    rewrite = name == "rewrite"
    if reduced != [rewrite, rewrite] or above == rewrite:
        raise ValueError("Wrong aggregation placement")


def _duration(ns: int) -> float:
    if type(ns) is not int or ns <= 0:
        raise ValueError("Invalid duration")
    return ns / 1e6


def _values(data: dict[str, Any], limit: int, lfc: int, block: int) -> dict[str, float]:
    workers = data["parallel_workers_per_gather"]
    if (
        type(workers) is not int
        or workers < 0
        or any(not re.fullmatch("[0-9a-f]{32}", data[key]) for key in ("tenant", "timeline"))
    ):
        raise ValueError("Invalid replica identity or parallelism")
    if (data["limit"], data["lfc"], data["block"]) != (limit, lfc, block) or (
        (data["heap_bytes"] > 96 * 1024**2) != (limit == LARGE)
    ):
        raise ValueError("Mismatched input or cache condition")
    amounts = _expected(limit)
    report = [[k, v * 528] for k, v in amounts]
    order = ["first", *ONLINE[block - 1 :], *ONLINE[: block - 1]]
    if [s["name"] for s in data["samples"]] != order:
        raise ValueError("Missing or reordered replica reads")
    metrics = {}
    for sample in data["samples"]:
        name = sample["name"]
        fast = name in ("first", "guarded")
        if (
            sample["rows"] != (amounts if name == "scan" else report)
            or sample["role"] != ("analyst" if fast else "regular")
            or sample["scans"] != 2 * int(fast)
            or sample["bound"] != int(fast)
            or (sample["plan"].get("Custom Plan Provider") == "DuckDBScan") != fast
        ):
            raise ValueError("Wrong PG route or report")
        if not fast:
            _native_plan(sample["plan"], name)
        metrics[name + "_ms"] = _duration(sample["elapsed_ns"])
        counts = sample["counters"]
        for key in (
            "heap_blks_read",
            "heap_blks_hit",
            "getpage_wait_seconds_sum",
            "getpage_wait_seconds_count",
            "file_cache_hits_total",
            "getpage_prefetch_requests_total",
            "getpage_sync_requests_total",
            "pageserver_requests_sent_total",
            "file_cache_read_wait_seconds_sum",
        ):
            if counts[key] != sample["after"][key] - sample["before"][key] or counts[key] < 0:
                raise ValueError("Invalid counter delta")
            metrics[f"{name}.{key}"] = counts[key]
        if counts["heap_blks_read"] + counts["heap_blks_hit"] <= 0 or (
            (limit == LARGE or name == "first")
            and (
                counts["heap_blks_read"] <= 0
                or counts["file_cache_hits_total"] + counts["pageserver_requests_sent_total"] <= 0
            )
        ):
            raise ValueError("Missing heap scan evidence")

    c = data["columns"]
    r = c["refresh"]
    kinds = LOCAL if block % 2 else ("ctas", "arrow", "flat")
    if c["chunks"] != limit // 4096 or list(c["queries"]) != [
        kind + suffix for suffix in ("", "_preagg") for kind in kinds
    ]:
        raise ValueError("Wrong batch count or query order")
    for obj, prefix in ((c, ""), (r, "delta_"), (r, "rebuild_")):
        if _duration(obj[prefix + "order_ns"]) > _duration(obj[prefix + "convert_ns"]):
            raise ValueError("Ordering exceeded conversion")
    if (c["duckdb"], c["pyarrow"], c["numpy"]) != ("1.4.4", "26.0.1", "2.3.5") or c["settings"] != [
        2,
        "244.1 MiB",
    ]:
        raise ValueError("Changed local engine")
    if (
        c["copy_bytes"] != 42 + 26 * limit + 18 * 1024
        or c["arrow_bytes"] != 12 * limit + 8192
        or r["rebuild_copy_bytes"] != c["copy_bytes"]
        or r["delta_bytes"] != 24
        or r["delta_copy_bytes"] != 73
        or not c["snapshot"]
        or not r["snapshot"]
        or not 0 < _lsn(data["target"]) < _lsn(r["target"])
        or r["keys"] != [1, limit // 2 + 1]
    ):
        raise ValueError("Incomplete image or refresh")
    changed = [row.copy() for row in report]
    changed[1][1] += 528 * sum(1 if k % 97 != 96 else -96 for k in r["keys"])
    if r["rows"] != changed or changed == report:
        raise ValueError("Stale report")
    for obj, names in [
        (c, ("copy", "convert", "register", "ctas", "flatten", "flat_register")),
        (
            r,
            (
                "update",
                "replay",
                "delta_copy",
                "delta_convert",
                "delta_apply",
                "delta_register",
                "delta_query",
                "rebuild_copy",
                "rebuild_convert",
                "rebuild_register",
                "rebuild_query",
            ),
        ),
    ]:
        for name in names:
            field = "ctas_load" if name == "ctas" else name
            metrics[field + "_ms"] = _duration(obj[name + "_ns"])
    metrics["arrow_build_ms"] = sum(metrics[f"{n}_ms"] for n in ("copy", "convert", "register"))
    for label in ("delta", "rebuild"):
        metrics[label + "_refresh_ms"] = sum(
            metrics[f"{label}_{n}_ms"] for n in ("copy", "convert", "register")
        ) + (metrics["delta_apply_ms"] if label == "delta" else 0)
    for kind in LOCAL:
        for suffix in ("", "_preagg"):
            name = kind + suffix
            query = c["queries"][name]
            if query["rows"] != report or len(query["warm_ns"]) != 3:
                raise ValueError("Missing or incorrect local result")
            if kind == "flat" and query == c["queries"]["arrow" + suffix]:
                raise ValueError("Reused Arrow measurement")
            _plan(query["plan"], kind, limit, bool(suffix))
            metrics[name + "_first_ms"] = _duration(query["first_ns"])
            metrics[name + "_ms"] = statistics.median(_duration(x) for x in query["warm_ns"])
    if any(not math.isfinite(v) or (k.endswith("_ms") and v <= 0) for k, v in metrics.items()):
        raise ValueError("Invalid measurements")
    return metrics


def summarize(root: Path, *, smoke: bool = False) -> dict[str, Any]:
    meta = json.loads((root / "manifest.json").read_text())
    order = ("B",) if smoke else BLOCKS
    limit = SMALL if smoke else LARGE
    if meta["blocks"] != list(order) or meta["limit"] != limit:
        raise ValueError("Incomplete or wrong campaign")
    hashes = [meta["pg"][key] for key in ("postgres", "pg_duckdb.so", "libduckdb.so")]
    hashes.extend(meta["sources"][key] for key in SOURCES)
    for code in ("B",) if smoke else BASES:
        service = meta["servers"][code]
        for target in ("pageserver", "safekeeper"):
            if not smoke and BASES[code] not in service[target]:
                raise ValueError("Wrong service baseline")
            hashes.append(service[target + "_sha256"])
    if any(not re.fullmatch("[0-9a-f]{64}", h) for h in hashes):
        raise ValueError("Invalid campaign digest")
    runs: dict[str, dict[str, list[float]]] = {}
    seen = set()
    node = f"{PATH}::{CASE}[release-pg17{meta['suffix']}]"
    for block, sequence in enumerate(order, 1):
        for key in sequence:
            (folder,) = (root / f"{key}{block}").glob("ltap-*")
            collection = (folder / "collection.txt").read_text().splitlines()
            check_cases([node], [line for line in collection if "::" in line])
            check_report([node], folder / "results.xml")
            (path,) = folder.glob(f"{CASE}*/scan.json")
            data = json.loads(path.read_text())
            if data["tenant"] in seen:
                raise ValueError("Tenant reused")
            seen.add(data["tenant"])
            values = _values(data, limit, 64 if key in "AB" else 256, block)
            for field, value in values.items():
                runs.setdefault(field, {}).setdefault(key, []).append(value)
    metrics: dict[str, Any] = {}
    failures = []
    for metric, cells in runs.items():
        medians = {key: statistics.median(vals) for key, vals in cells.items()}
        stats = {
            key: dict(raw=vals, median=medians[key], minimum=min(vals), maximum=max(vals))
            for key, vals in cells.items()
        }
        changes = {}
        if not smoke and metric in {x + "_ms" for x in (*ONLINE, "first")}:
            for key in "CD":
                for baseline in "AB":
                    delta = (medians[key] / medians[baseline] - 1) * 100
                    changes[f"{key}/{baseline}"] = delta
                    if delta > 20:
                        failures.append(f"{metric} {key}/{baseline} degraded {delta:.3f}%")
        metrics[metric] = dict(values=stats, degradation_percent=changes)
    return dict(metrics=metrics, failures=failures)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixed-bin", type=Path)
    parser.add_argument(
        "--smoke", action="store_true", help="one small fixture with no comparisons"
    )
    parser.add_argument("--replay", type=Path)
    args = parser.parse_args()
    if args.replay:
        root = args.replay
    else:
        if not args.smoke and not args.fixed_bin:
            parser.error("provide --fixed-bin for a full comparison")
        stage = Path(os.getenv("NEON_BIN", "target/release")).resolve()
        pg = Path(os.getenv("POSTGRES_DISTRIB_DIR", "pg_install")).resolve()
        bins = {"B": stage}
        if not args.smoke:
            bins["A"] = args.fixed_bin.resolve()
        services = {
            key: _identity(folder, None if args.smoke else BASES[key])
            for key, folder in bins.items()
        }
        parent = Path(os.getenv("TEST_OUTPUT", "test_output")).resolve()
        parent.mkdir(exist_ok=True, parents=True)
        root = Path(tempfile.mkdtemp(prefix="scan-", dir=parent))
        print(f"Scan reports under {root}", flush=True)
        blocks = ("B",) if args.smoke else BLOCKS
        limit = SMALL if args.smoke else LARGE
        build = installation(pg)
        suffix = "-std-fs" if os.getenv("PAGESERVER_VIRTUAL_FILE_IO_ENGINE") == "std-fs" else ""
        manifest = dict(
            blocks=blocks,
            limit=limit,
            servers=services,
            pg=build,
            suffix=suffix,
            sources={s: hashlib.sha256(Path(s).read_bytes()).hexdigest() for s in SOURCES},
        )
        (root / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        for block, sequence in enumerate(blocks, 1):
            for key in sequence:
                service = "A" if key in "AC" else "B"
                if installation(pg) != build:
                    raise ValueError("PG distribution changed")
                os.environ.update(
                    NEON_BIN=str(bins[service]),
                    TEST_OUTPUT=str(root / f"{key}{block}"),
                    LTAP_SCAN="1",
                    LTAP_SCAN_LIMIT=str(limit),
                    LTAP_SCAN_BLOCK=str(block),
                    LTAP_SCAN_LFC="64" if key in "AB" else "256",
                )
                run_cases({PATH: (CASE,)}, lfc=True)
    result = summarize(root, smoke=args.smoke)
    encoded = json.dumps(result, indent=2) + "\n"
    if args.replay:
        if encoded != (root / "summary.json").read_text():
            raise ValueError("Recomputed summary differs")
        print("Recomputed summary matches")
    else:
        (root / "summary.json").write_text(encoded)
    if result["failures"]:
        raise SystemExit("\n".join(result["failures"]))


if __name__ == "__main__":
    main()
