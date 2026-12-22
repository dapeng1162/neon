#!/usr/bin/env python3
"""Require every selected PG17 guarded SQL and incremental publication case."""

from __future__ import annotations

import argparse
import os
from pathlib import Path

from ltap_baseline import run_cases
from ltap_guard_mix import MIX, _run_values

GUARD = {
    "test_runner/regress/test_ltap_cache.py": (
        "test_ltap_cache_report",
        "test_ltap_cache_replay",
        "test_ltap_cache_move",
        "test_ltap_cache_portal",
        "test_ltap_cache_overflow",
        "test_ltap_cache_off",
        "test_ltap_cache_unsafe",
    ),
    "test_runner/regress/test_ltap_guard.py": (
        "test_ltap_guard_report",
        "test_ltap_guard_snapshot",
        "test_ltap_guard_limits",
    ),
}
INCREMENTAL = {
    "test_runner/performance/test_ltap_publish.py": ("test_ltap_publish_costs",),
    "test_runner/regress/test_ltap_iceberg.py": (
        "test_ltap_iceberg_native",
        "test_ltap_iceberg_recovery",
        "test_ltap_iceberg_compatibility",
    ),
    "test_runner/regress/test_ltap_incremental.py": (
        "test_ltap_pending",
        "test_ltap_physical",
        "test_ltap_fencing",
        "test_ltap_online",
    ),
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suite", choices=("guard", "incremental", "all"), default="all")
    parser.add_argument(
        "--guard-prefix", type=Path, help="separate PG installation built with --guard"
    )
    args = parser.parse_args()
    if args.suite != "incremental" and not args.guard_prefix:
        parser.error("pass --guard-prefix to run guarded SQL")
    parent = os.environ.get("TEST_OUTPUT", "test_output")
    if args.suite != "guard":
        os.environ.update(LTAP_INCREMENTAL="1")
        run_cases(INCREMENTAL)
    if args.suite != "incremental":
        os.environ.update(
            LTAP_GUARD="1",
            TEST_OUTPUT=parent,
            POSTGRES_DISTRIB_DIR=str(args.guard_prefix.resolve()),
        )
        run_cases(GUARD, lfc=True)
        os.environ.update(TEST_OUTPUT=parent, LTAP_GUARD_MODE="guard", LTAP_GUARD_PROFILE="core")
        output = run_cases(MIX, lfc=True)
        (case,) = output.glob("test_ltap_guard_mix*")
        _run_values(case, "G", "core")


if __name__ == "__main__":
    main()
