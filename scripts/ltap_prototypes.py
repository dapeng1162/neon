#!/usr/bin/env python3
"""Closed PG17 gate for the independent LTAP prototypes and the serial comparison."""

from __future__ import annotations

import argparse
import json
import os
import statistics
import tempfile
from pathlib import Path

from ltap_baseline import run_cases

RC = {"test_runner/regress/test_ltap_rc.py": ("test_ltap_rc", "test_ltap_rc_replay")}
OPEN = {
    "test_runner/regress/test_ltap_open_table.py": ("test_ltap_open_table", "test_ltap_open_retry")
}
MIX = {"test_runner/performance/test_ltap_mix.py": ("test_ltap_mix",)}
MODES = {"A": "pure", "B": "pure", "N": "native", "L": "lfc", "D": "duckdb"}
BLOCKS = ("ABNLD", "BNLDA", "NLDAB", "LDABN")
HIGHER = {"tps", "ingest_bytes_per_second"}
LOWER = {"wal_bytes_per_commit", "p50_us", "p95_us", "p99_us"}


def summarize(root: Path) -> None:
    """Keep all repetitions and test each median against the pure control."""
    data: dict[str, dict[str, list[float]]] = {}
    for number, block in enumerate(BLOCKS, 1):
        for key in block:
            folder = root / f"{key}{number}"
            (tp,) = folder.glob("ltap-*/test_ltap_mix*/tp.json")
            run = json.loads(tp.read_text())["metrics"]
            if not (LOWER | HIGHER).issubset(run):
                raise ValueError(f"Missing metrics in {tp}")
            if key in "NLD":
                mix = json.loads(tp.with_name("mix.json").read_text())
                if mix["mode"] != MODES[key] or mix["overlap"] < 1:
                    raise ValueError(folder)
                run["replay_ms"] = mix["replay_ns"] / 1e6
                (log,) = tp.parent.glob("txn.*")
                commits = []
                for line in log.read_text().splitlines():
                    sec, us = map(int, line.split()[4:6])
                    commits.append(sec * 1_000_000 + us)
                first, last = min(commits), max(commits)
                overlap = [
                    s
                    for s in mix["samples"]
                    if s["phase"] == "mixed" and first <= s["start_us"] <= s["end_us"] <= last
                ]
                if len(overlap) != mix["overlap"]:
                    raise ValueError(f"Wrong overlap count in {folder}")
                run["mixed"] = statistics.median(s["elapsed_ns"] / 1e6 for s in overlap)
                for phase in ("cold", "warm", "refill"):
                    run[phase] = statistics.median(
                        s["elapsed_ns"] / 1e6 for s in mix["samples"] if s["phase"] == phase
                    )
            for metric, value in run.items():
                data.setdefault(metric, {}).setdefault(key, []).append(value)

    failures = []
    for metric, modes in sorted(data.items()):
        medians = {key: statistics.median(values) for key, values in modes.items()}
        print(metric, medians, flush=True)
        if metric in HIGHER | LOWER:
            for key in "BNLD":
                change = (medians[key] / medians["A"] - 1) * (-100 if metric in HIGHER else 100)
                if change > 20:
                    failures.append(f"{metric} {key} vs A degraded {change:.3f}%")
        if metric in ("cold", "warm", "refill", "mixed"):
            for base in "NL":
                if medians["D"] >= medians[base]:
                    failures.append(f"{metric} no acceleration over {base}")
    (root / "samples.json").write_text(json.dumps(data, indent=2) + "\n")
    if failures:
        raise SystemExit("\n".join(failures))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suite", choices=["all", "rc", "open", "campaign"], default="all")
    suite = parser.parse_args().suite
    root = Path(os.getenv("TEST_OUTPUT", "test_output")).resolve()
    root.mkdir(exist_ok=True, parents=True)
    root = Path(tempfile.mkdtemp(prefix="prototypes-", dir=root))
    print(f"Prototype reports under {root}", flush=True)
    os.environ.update(LTAP_PROTOTYPES="1", TEST_OUTPUT=str(root))
    if suite in ("all", "open"):
        run_cases(OPEN)
    if suite in ("all", "rc"):
        os.environ["TEST_OUTPUT"] = str(root)
        run_cases(RC, lfc=True)
    if suite != "open":
        blocks = BLOCKS if suite == "campaign" else ("BNLD",)
        for number, block in enumerate(blocks, 1):
            for key in block:
                folder = root / f"{key}{number}"
                os.environ.update(LTAP_MODE=MODES[key], TEST_OUTPUT=str(folder))
                run_cases(MIX, lfc=True)
        if suite == "campaign":
            summarize(root)


if __name__ == "__main__":
    main()
