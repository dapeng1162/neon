"""Falsify one archived smoke run without changing the originals."""

from __future__ import annotations

import argparse
import json
from copy import deepcopy
from pathlib import Path
from typing import Any

from ltap_scan import CASE, SMALL, _values, summarize


def reject_corruption(data: dict[str, Any]) -> None:
    _values(data, SMALL, 64, 1)
    changes: list[tuple[list[str | int], Any]] = [
        (["lfc"], 256),
        (["timeline"], ""),
        (["parallel_workers_per_gather"], -1),
        (["samples", 1, "role"], "regular"),
        (["samples", 1, "bound"], 0),
        (["samples", 1, "scans"], 1),
        (["samples", 1, "plan"], {}),
        (["samples", 2, "plan"], {}),
        (["samples", 4, "plan"], data["samples"][2]["plan"]),
        (["samples", 0, "counters", "heap_blks_read"], -1),
        (["samples", 0, "elapsed_ns"], 0),
        (["samples", 3, "rows"], []),
        (["samples"], data["samples"][:-1]),
        (["columns", "refresh", "rows"], data["samples"][0]["rows"]),
        (["columns", "refresh", "target"], data["target"]),
        (["columns", "refresh", "keys"], [1]),
        (["columns", "queries", "flat_preagg", "warm_ns"], [1]),
        (["columns", "queries", "ctas", "plan", "children"], []),
        (["columns", "chunks"], 1),
        (["columns", "queries"], dict(reversed(data["columns"]["queries"].items()))),
        (["columns", "queries", "flat"], data["columns"]["queries"]["arrow"]),
        (["columns", "queries", "arrow", "warm_ns", 0], float("inf")),
        (["columns", "order_ns"], data["columns"]["convert_ns"] + 1),
        (["columns", "copy_bytes"], 0),
        (["columns", "arrow_bytes"], 0),
    ]
    accepted = []
    for fields, change in changes:
        altered = deepcopy(data)
        at: Any = altered
        for field in fields[:-1]:
            at = at[field]
        at[fields[-1]] = change
        try:
            _values(altered, SMALL, 64, 1)
        except ValueError:
            continue
        accepted.append(fields)
    if accepted:
        raise AssertionError(f"Accepted corrupt measurements {accepted}")
    print(f"Rejected all {len(changes)} invalid measurements")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    root = parser.parse_args().root
    if summarize(root, smoke=True) != json.loads((root / "summary.json").read_text()):
        raise ValueError("Smoke replay differs")
    (path,) = root.glob(f"B1/ltap-*/{CASE}*/scan.json")
    reject_corruption(json.loads(path.read_text()))
