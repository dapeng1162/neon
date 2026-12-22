"""Exercise the online report evidence gate on a real smoke result."""

from __future__ import annotations

import argparse
import json
from copy import deepcopy
from pathlib import Path
from typing import Any

from ltap_cache import read_cell, summarize, values
from ltap_scan import SMALL


def check_smoke(root: Path) -> None:
    if summarize(root, True) != json.loads((root / "summary.json").read_text()):
        raise ValueError("Smoke replay differs")
    suffix = json.loads((root / "manifest.json").read_text())["suffix"]
    data = read_cell(root, "D", 1, suffix)
    samples = data["samples"]
    changes: list[tuple[list[str | int], Any]] = [
        (["arm"], "R"),
        (["heap_bytes"], data["heap_bytes"] + 1),
        (["samples", 0, "stats", "batches"], 500),
        (["samples", 0, "stats", "batches"], float("nan")),
        (["samples", 0, "stats", "max_batch"], 4096),
        (["samples", 4, "stats", "events"], 999999),
        (["plan"], {"Custom Plan Provider": "DuckDBScan"}),
        (["samples"], samples[:-1]),
        (["samples", 0, "elapsed_ns"], 0),
        (["samples", 0, "stats", "batches"], 0),
        (["samples", 0, "stats", "max_batch"], 1),
        (["samples", 2, "stats", "facts"], 1),
        (["samples", 3, "stats", "products"], SMALL * 32),
        (["samples", 1, "action"], "bypass"),
        (["samples", 1, "after", "heap_blks_hit"], samples[1]["before"]["heap_blks_hit"] + 1),
        (["samples", 4, "rows"], samples[0]["rows"]),
        (["samples", 4, "stats", "events"], 0),
        (["samples", 4, "stats", "refreshed"], 4),
        (["samples", 4, "after"], samples[4]["before"]),
        (
            ["samples", 4, "after"],
            dict(samples[4]["before"], heap_blks_hit=samples[4]["before"]["heap_blks_hit"] + 1),
        ),
        (["target"], data["start_lsn"]),
    ]
    for fields, change in changes:
        altered = deepcopy(data)
        at: Any = altered
        for field in fields[:-1]:
            at = at[field]
        at[fields[-1]] = change
        try:
            values(altered, "D", 1, SMALL)
        except ValueError:
            continue
        raise ValueError(f"Accepted corrupt sample at {fields}")
    invalid = len(changes)
    for code in "FGH":
        for field in ("fact_rows", "fact_batches", "weight_rows", "weight_batches", "join_rows"):
            altered = read_cell(root, code, 1, suffix)
            altered["samples"][2]["engine"][field] = 0
            try:
                values(altered, code, 1, SMALL)
            except ValueError:
                invalid += 1
                continue
            raise ValueError(f"Accepted false DuckDB {field} in {code}")
    print(f"Rejected all {invalid} invalid online measurements")


def check_reuse(root: Path) -> None:
    if summarize(root, True, True) != json.loads((root / "summary.json").read_text()):
        raise ValueError("Reuse smoke replay differs")
    suffix = json.loads((root / "manifest.json").read_text())["suffix"]
    changes = [
        ("U", 0, "reused", 1),
        ("U", 1, "reused", 0),
        ("U", 2, "kept", 0),
        ("U", 3, "idle_bytes", 8 * 1024 * 1024 + 1),
        ("U", 4, "init_ns", 1),
        ("H", 1, "reused", 1),
        ("H", 2, "kept", 1),
        ("H", 0, "init_ns", 0),
        ("U", 0, "threads", 0),
        ("H", 2, "threads", 2),
        ("U", 4, "threads", 99),
        ("U", 1, "rss_kib", 0),
        ("U", 1, "kept", True),
    ]
    for code, index, field, change in changes:
        data = read_cell(root, code, 1, suffix)
        data["samples"][index]["instance"][field] = change
        try:
            values(data, code, 1, SMALL, True)
        except ValueError:
            continue
        raise ValueError(f"Accepted incorrect {code} {field}")
    print(f"Rejected all {len(changes)} invalid reuse measurements")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--reuse", action="store_true")
    args = parser.parse_args()
    (check_reuse if args.reuse else check_smoke)(args.root)
