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
    print(f"Rejected all {len(changes)} invalid online measurements")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    check_smoke(parser.parse_args().root)
