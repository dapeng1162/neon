#!/usr/bin/env python3
"""Closed PG17 gate for the independent LTAP prototypes and the serial comparison."""

from __future__ import annotations

import argparse
import hashlib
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
MODES = {"A": "pure", "B": "pure", "N": "native", "L": "lfc", "D": "duckdb", "O": "duckdb"}
BLOCKS = ("ABNLD", "BNLDA", "NLDAB", "LDABN")
PAIRED_BLOCKS = ("ABNLOD", "BNLDOA", "NLODAB", "LDOABN")
HIGHER = {"tps", "ingest_bytes_per_second"}
LOWER = {"wal_bytes_per_commit", "p50_us", "p95_us", "p99_us"}


def installation(prefix: Path) -> dict[str, str]:
    """Identify the PG17 server and private libraries selected for a run."""
    pg = prefix / "v17"
    lib = pg / "lib/postgresql"
    result = {"prefix": str(prefix)}
    for path in (pg / "bin/postgres", lib / "pg_duckdb.so", lib / "libduckdb.so"):
        with path.open("rb") as f:
            result[path.name] = hashlib.file_digest(f, "sha256").hexdigest()
    return result


def check_pair(old: dict[str, str], new: dict[str, str]) -> None:
    if old["pg_duckdb.so"] == new["pg_duckdb.so"] or old["prefix"] == new["prefix"]:
        raise ValueError("Expected two distinct pg_duckdb builds in separate installations")
    for name in ("postgres", "libduckdb.so"):
        if old[name] != new[name]:
            raise ValueError(f"Different {name} binaries in the plugin comparison")


def summarize(root: Path, *, paired: bool = False) -> None:
    """Compare medians with the pure reference and optionally the previous plugin."""
    # A replay of a paired archive must never drop the old-build gate.
    paired = paired or any(root.glob("O[1-4]")) or any(root.glob("*/installation.json"))
    data: dict[str, dict[str, list[float]]] = {}
    builds: dict[str, dict[str, str]] = {}
    for number, block in enumerate(PAIRED_BLOCKS if paired else BLOCKS, 1):
        for key in block:
            folder = root / f"{key}{number}"
            if paired:
                build = json.loads((folder / "installation.json").read_text())
                role = "old" if key == "O" else "new"
                if builds.setdefault(role, build) != build:
                    raise ValueError(f"Installation changed in {folder}")
            (tp,) = folder.glob("ltap-*/test_ltap_mix*/tp.json")
            run = json.loads(tp.read_text())["metrics"]
            if not (LOWER | HIGHER).issubset(run):
                raise ValueError(f"Missing metrics in {tp}")
            if key in "NLOD":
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

    if paired:
        check_pair(builds["old"], builds["new"])
    failures = []
    for metric, modes in sorted(data.items()):
        medians = {key: statistics.median(values) for key, values in modes.items()}
        print(metric, medians, flush=True)
        comparisons: list[tuple[str, str]] = []
        if metric in HIGHER | LOWER:
            comparisons.extend((key, "A") for key in ("BNLOD" if paired else "BNLD"))
        report = metric in ("cold", "warm", "refill", "mixed")
        if paired and (metric in HIGHER | LOWER or report):
            comparisons.append(("D", "O"))
        for key, base in comparisons:
            change = (medians[key] / medians[base] - 1) * (-100 if metric in HIGHER else 100)
            if change > 20:
                failures.append(f"{metric} {key} vs {base} degraded {change:.3f}%")
        if report:
            for base in "NL":
                if medians["D"] >= medians[base]:
                    failures.append(f"{metric} no acceleration over {base}")
    (root / "samples.json").write_text(json.dumps(data, indent=2) + "\n")
    if failures:
        raise SystemExit("\n".join(failures))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suite", choices=["all", "rc", "open", "campaign"], default="all")
    parser.add_argument("--previous-pg-install", type=Path, help="old plugin prefix for campaign")
    args = parser.parse_args()
    suite = args.suite
    previous = args.previous_pg_install
    current = Path(os.getenv("POSTGRES_DISTRIB_DIR", "pg_install")).resolve()
    if previous:
        if suite != "campaign":
            parser.error("--previous-pg-install requires --suite campaign")
        previous = previous.resolve()
        check_pair(installation(previous), installation(current))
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
        blocks = PAIRED_BLOCKS if previous else BLOCKS if suite == "campaign" else ("BNLD",)
        for number, block in enumerate(blocks, 1):
            for key in block:
                folder = root / f"{key}{number}"
                if previous:
                    prefix = previous if key == "O" else current
                    os.environ["POSTGRES_DISTRIB_DIR"] = str(prefix)
                    folder.mkdir()
                    (folder / "installation.json").write_text(
                        json.dumps(installation(prefix)) + "\n"
                    )
                os.environ.update(LTAP_MODE=MODES[key], TEST_OUTPUT=str(folder))
                run_cases(MIX, lfc=True)
        if suite == "campaign":
            summarize(root, paired=previous is not None)


if __name__ == "__main__":
    main()
