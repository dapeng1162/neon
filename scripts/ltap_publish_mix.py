#!/usr/bin/env python3
"""Run serial PG17 publication interference comparisons, or one enabled smoke run."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import statistics
import tempfile
from pathlib import Path
from typing import Any

from ltap_baseline import run_cases
from ltap_guard_mix import BASES, _identity, _lsn, _transactions
from ltap_prototypes import HIGHER, LOWER

MIX = {"test_runner/performance/test_ltap_publish_mix.py": ("test_ltap_publish_mix",)}
BLOCKS = ("ABCI", "BCIA", "CIAB", "IABC")


def _run_values(directory: Path, key: str) -> dict[str, float]:
    """Recheck the source change, raw pgbench stream and complete external result."""
    tp = json.loads((directory / "tp.json").read_text())
    mix = json.loads((directory / "mix.json").read_text())
    first, last = _transactions(directory, "mixed", tp)
    update = mix["update"]
    if (
        key not in BLOCKS[0]
        or mix["mode"] != key
        or mix["pages"] != 8
        or mix["tenant"] != tp["tenant"]
        or mix["timeline"] != tp["timeline"]
        or mix["bounds_us"] != [first, last]
        or ("publication" in mix) != (key == "I")
        or (update["id"], update["value"]) != (1, "published")
        or not update["ctid"].startswith("(0,")
        or int(update["xid"]) < 3
        or not 0 < update["ack_us"] <= first
        or not _lsn(tp["flush_lsn"][0]) < update["flush"] < _lsn(tp["flush_lsn"][1])
    ):
        raise ValueError(f"Invalid source or workload in {directory}")
    values = {name: tp["metrics"][name] for name in sorted(HIGHER | LOWER)}
    values["primary_start_ms"] = mix["primary_ns"] / 1e6
    if key == "I":
        event = mix["publication"]
        base, state = event["base"], event["state"]
        changes = event["changes"]
        if (
            event["posts"] != 2
            or state["snapshot_id"] == base["snapshot_id"]
            or event["snapshot_id"] != state["snapshot_id"]
            or not base["lsn"] < update["flush"] <= state["lsn"] <= _lsn(tp["last_record_lsn"][1])
            or base["pending"]
            or state["pending"]
            or changes["pending"]
            or changes["modified"] != [0]
            or changes["candidates"] != [0]
            or changes["records"] <= 0
            or changes["wal_bytes"] <= 0
            or len(base["files"]) <= 3
            or base["files"].keys() != state["files"].keys()
            or {g for g, p in base["files"].items() if state["files"][g] != p} != {"0"}
            or event["rows"] != [[1, "published"], *[[i, "x" * 150] for i in range(2, 1501)]]
        ):
            raise ValueError(f"Invalid incremental publication in {directory}")
        elapsed = event["done_ns"] - event["start_ns"]
        visibility = event["done_ns"] - update["ack_ns"]
        if (
            not first <= event["start_us"] < event["end_us"] <= last
            or event["coverage"] != "full"
            or event["overlap_us"] != event["end_us"] - event["start_us"]
            or not 0
            < update["ack_ns"]
            <= event["start_ns"]
            < event["published_ns"]
            < event["done_ns"]
            or elapsed > (event["overlap_us"] + 1) * 1000
            or not 0 < visibility == event["visibility_ns"] <= 30_000_000_000
        ):
            raise ValueError(f"Incomplete publication overlap or missed deadline in {directory}")
        values["publication_ms"] = elapsed / 1e6
        values["visibility_ms"] = visibility / 1e6
        values["rewritten_bytes"] = state["sizes"]["0"]
        values["decoded_wal_bytes"] = changes["wal_bytes"]
    if any(not math.isfinite(v) or v <= 0 for v in values.values()):
        raise ValueError(f"Invalid measurement in {directory}")
    return values


def summarize(root: Path, *, smoke: bool = False) -> list[str]:
    blocks = ("I",) if smoke else BLOCKS
    measurements: dict[str, dict[str, list[float]]] = {}
    for number, block in enumerate(blocks, 1):
        for key in block:
            (case,) = (root / f"{key}{number}").glob("ltap-*/test_ltap_publish_mix*")
            for metric, value in _run_values(case, key).items():
                measurements.setdefault(metric, {}).setdefault(key, []).append(value)

    failures = []
    summary: dict[str, Any] = {}
    for metric, values in measurements.items():
        medians = {key: statistics.median(runs) for key, runs in values.items()}
        stats = {
            key: dict(raw=runs, median=medians[key], minimum=min(runs), maximum=max(runs))
            for key, runs in values.items()
        }
        changes = {}
        if not smoke and metric in HIGHER | LOWER | {"primary_start_ms"}:
            for key in ("C", "I"):
                for base in BASES:
                    ratio = medians[key] / medians[base]
                    loss = (ratio - 1) * (-100 if metric in HIGHER else 100)
                    changes[f"{key}/{base}"] = loss
                    if loss > 20:
                        failures.append(f"{metric} {key} vs {base} degraded {loss:.3f}%")
        summary[metric] = dict(values=stats, degradation_percent=changes)
        print(metric, medians, flush=True)
    (root / "summary.json").write_text(
        json.dumps(dict(smoke=smoke, metrics=summary, failures=failures), indent=2) + "\n"
    )
    return failures


def _digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixed-bin", type=Path)
    parser.add_argument("--previous-bin", type=Path)
    parser.add_argument(
        "--smoke", action="store_true", help="run I once without baseline comparisons"
    )
    args = parser.parse_args()
    current = Path(os.getenv("NEON_BIN", "target/release")).resolve()
    pg = Path(os.getenv("POSTGRES_DISTRIB_DIR", "pg_install")).resolve()
    wal = Path(os.getenv("LTAP_WAL", str(current / "ltap_wal"))).resolve()
    bins = {"I": current}
    if not args.smoke:
        if not args.fixed_bin or not args.previous_bin:
            parser.error("full comparison requires --fixed-bin and --previous-bin")
        bins.update(A=args.fixed_bin.resolve(), B=args.previous_bin.resolve(), C=current)
    parent = Path(os.getenv("TEST_OUTPUT", "test_output")).resolve()
    parent.mkdir(parents=True, exist_ok=True)
    root = Path(tempfile.mkdtemp(prefix="publish-mix-", dir=parent))
    print(f"Publication comparison under {root}", flush=True)
    blocks = ("I",) if args.smoke else BLOCKS
    manifest = dict(
        blocks=blocks,
        servers={key: _identity(folder, BASES.get(key)) for key, folder in bins.items()},
        pg=str(pg),
        hashes={
            str(path): _digest(path)
            for path in (pg / "v17/bin/postgres", pg / "v17/bin/pgbench", wal)
        },
    )
    (root / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    for number, block in enumerate(blocks, 1):
        for key in block:
            os.environ.update(
                NEON_BIN=str(bins[key]),
                POSTGRES_DISTRIB_DIR=str(pg),
                TEST_OUTPUT=str(root / f"{key}{number}"),
                LTAP_PUBLISH_MODE=key,
                LTAP_WAL=str(wal),
                LTAP_INCREMENTAL="1",
            )
            run_cases(MIX)
    failures = summarize(root, smoke=args.smoke)
    if failures:
        raise SystemExit("\n".join(failures))


if __name__ == "__main__":
    main()
