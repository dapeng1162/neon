#!/usr/bin/env python3
"""Require every selected PG17 guarded SQL and incremental publication case."""

from __future__ import annotations

import argparse
import os
from pathlib import Path

from ltap_baseline import run_cases
from ltap_guard_mix import MIX, _run_values

GUARD = {
    "test_runner/regress/test_ltap_reuse.py": (
        "test_ltap_reuse_report",
        "test_ltap_reuse_lifetime",
    ),
    "test_runner/regress/test_ltap_replica_engine.py": (
        "test_ltap_replica_engine",
        "test_ltap_replica_opt_in",
        "test_ltap_replica_policy",
    ),
    "test_runner/regress/test_ltap_busy.py": (
        "test_ltap_busy_commit",
        "test_ltap_busy_move",
        "test_ltap_busy_cursor",
        "test_ltap_busy_overflow",
    ),
    "test_runner/regress/test_ltap_engine.py": (
        "test_ltap_engine_report",
        "test_ltap_engine_lifetime",
    ),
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
BOUNDARY = {"test_runner/regress/test_ltap_boundary.py": ("test_ltap_boundary",)}
SHARED = {
    "test_runner/regress/test_ltap_shared.py": (
        "test_ltap_shared_sessions",
        "test_ltap_shared_pending",
        "test_ltap_shared_race",
        "test_ltap_shared_resize",
        "test_ltap_shared_overflow",
        "test_ltap_shared_oversize",
        "test_ltap_shared_settings",
    ),
}
DEFERRED = {
    "test_runner/regress/test_ltap_deferred.py": (
        "test_ltap_deferred_report",
        "test_ltap_deferred_policy",
        "test_ltap_deferred_loader",
        "test_ltap_deferred_slots",
        "test_ltap_deferred_sessions",
    ),
}
WRAP = {"test_runner/regress/test_ltap_wrap.py": ("test_ltap_wrap",)}
RESTART = {
    "test_runner/regress/test_ltap_restart.py": (
        "test_ltap_restart",
        "test_ltap_restart_large_batches",
    ),
}
INCREMENTAL = {
    "test_runner/regress/test_ltap_history.py": (
        "test_ltap_expired_history",
        "test_ltap_branch_rebind",
    ),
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
    parser.add_argument(
        "--suite",
        choices=(
            "guard",
            "incremental",
            "all",
            "wrap",
            "restart",
            "deferred",
            "boundary",
            "shared",
        ),
        default="all",
    )
    parser.add_argument(
        "--guard-prefix", type=Path, help="separate PG installation built with --guard"
    )
    args = parser.parse_args()
    if args.suite == "boundary":
        os.environ.update(LTAP_BOUNDARY="1", LTAP_INCREMENTAL="1")
        run_cases(BOUNDARY)
        return
    if args.suite in ("deferred", "shared"):
        prefix = os.environ.get("POSTGRES_DISTRIB_DIR")
        if not prefix or not (Path(prefix) / "v17/lib/postgresql/ltap_replica.so").is_file():
            parser.error("use POSTGRES_DISTRIB_DIR pointing to a separate --replica prefix")
        if args.suite == "shared":
            if (
                not args.guard_prefix
                or not (args.guard_prefix / "v17/lib/postgresql/pg_duckdb.so").is_file()
            ):
                parser.error("pass --guard-prefix for the incompatible startup test")
            os.environ.update(LTAP_SHARED="1", LTAP_SHARED_GUARD=str(args.guard_prefix.resolve()))
            run_cases(SHARED, lfc=True)
            return
        os.environ.update(LTAP_DEFERRED="1")
        run_cases(DEFERRED, lfc=True)
        return
    # The two process-level suites use extra tools in separate installations.
    if args.suite == "wrap":
        os.environ.update(LTAP_INCREMENTAL="1", LTAP_WRAP="1")
        run_cases(WRAP)
        return
    if args.suite == "restart":
        if not os.getenv("LTAP_WEED"):
            parser.error("pass LTAP_WEED pointing at the pinned object server")
        os.environ.update(LTAP_INCREMENTAL="1", LTAP_RESTART="1")
        run_cases(RESTART)
        return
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
