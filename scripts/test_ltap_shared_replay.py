"""Reject corrupted C3 observations without touching the smoke archive."""

from __future__ import annotations

import argparse
import json
from copy import deepcopy
from pathlib import Path
from typing import Any

from ltap_shared import _compare, read, summarize, values


def check(root: Path, phase4: bool = False) -> None:
    if phase4:
        metrics = {
            metric: {arm: {"median": 100} for arm in "ABPS"}
            for metric in ("first_ms", "independent_ms", "warm_ms", "changed_ms")
        }
        metrics["warm_ms"]["P"]["median"] = 99
        metrics["warm_ms"]["S"]["median"] = 98
        metrics["first_ms"]["P"]["median"] = 120
        if _compare(metrics, False, True)[1]:
            raise ValueError("Rejected the inclusive regression limit")
        metrics["first_ms"]["P"]["median"] = 121
        metrics["warm_ms"]["S"]["median"] = 100
        failures = _compare(metrics, False, True)[1]
        if len(failures) != 4 or not all(
            any(label in msg for msg in failures)
            for label in ("first_ms P/A", "first_ms P/B", "warm_ms S/A", "warm_ms S/B")
        ):
            raise ValueError("Accepted degradation or no benefit")
    if summarize(root, True, phase4=phase4) != json.loads((root / "summary.json").read_text()):
        raise ValueError("Smoke replay differs")
    manifest = json.loads((root / "manifest.json").read_text())
    samples = {key: read(root, manifest, key, 1) for key in "BPS"}
    data = samples["S"]
    independent = data["samples"][1]
    changes: list[tuple[str, list[str | int], Any]] = [
        ("B", ["sessions", 0, "plan"], {"Custom Plan Provider": "LTAPReport"}),
        ("B", ["samples", 0, "notices"], ["LTAP report mode=duck_delta"]),
        ("B", ["samples", 2, "after"], samples["B"]["samples"][2]["before"]),
        ("P", ["reservation"], data["reservation"]),
        ("P", ["samples", 1, "action"], "hit"),
        ("P", ["samples", 0, "shared"], data["samples"][0]["shared"]),
        ("S", ["samples"], data["samples"][:-1]),
        ("S", ["exit", "remaining"], 1),
        ("S", ["exit", "at_ns"], independent["end_ns"]),
        ("S", ["sessions", 1, "settings", 2], 0),
        ("S", ["sessions", 1, "settings", 13], "3"),
        ("S", ["sessions", 0, "settings", 14], "on"),
        ("S", ["sessions", 1, "settings", 15], "0"),
        ("S", ["sessions", 1, "mappings", "after_first", "reader", "libraries"], []),
        ("S", ["reservation"], 0),
        ("S", ["reservation"], 8 * 297984 + 1025),
        ("S", ["samples", 1, "pid"], data["samples"][0]["pid"]),
        ("S", ["samples", 1, "action"], "build"),
        ("S", ["samples", 1, "stats", "refreshed"], 1),
        ("S", ["samples", 1, "after", 1], independent["before"][1] + 1),
        ("S", ["samples", 1, "end_ns"], independent["start_ns"]),
        ("S", ["samples", 1, "end_ns"], independent["start_ns"] + 1),
        ("S", ["samples", 2, "start_ns"], float(data["samples"][2]["start_ns"])),
        ("S", ["exit", "at_ns"], float(data["exit"]["at_ns"])),
        ("S", ["samples", 1], dict(independent, before=[-1, -1], after=[-1, -1])),
        ("S", ["samples", 1], dict(independent, before=[0, 0], after=[0, 0])),
        ("S", ["samples", 1], dict(independent, before=[1.0, 1.0], after=[1.0, 1.0])),
        ("S", ["samples", 0, "shared", "saved"], 0),
        ("S", ["samples", 1, "shared", "generation"], 0),
        ("S", ["samples", 2, "engine", "join_rows"], 0),
        ("S", ["samples", 3, "instance", "idle_bytes"], 4096),
        ("S", ["samples", 4, "notices"], []),
        ("S", ["samples", 5, "rows"], independent["rows"]),
        ("S", ["samples", 5, "stats", "events"], 0),
        ("S", ["samples", 5, "stats", "refreshed"], 0),
        ("S", ["change", "replay"], data["initial"]),
    ]
    for key, fields, replacement in changes:
        altered = deepcopy(samples[key])
        at: Any = altered
        for field in fields[:-1]:
            at = at[field]
        at[fields[-1]] = replacement
        try:
            values(altered, key)
        except ValueError:
            continue
        raise ValueError(f"Accepted invalid {key} evidence at {fields}")
    print(f"Rejected {len(changes)} invalid shared-cache observations")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--phase4", action="store_true")
    args = parser.parse_args()
    check(args.root, args.phase4)
