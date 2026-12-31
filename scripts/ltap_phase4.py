#!/usr/bin/env python3
"""Run the PG17 LTAP qualification cases on disposable Neon tenants."""

from __future__ import annotations

import argparse
import os
from pathlib import Path

from ltap_baseline import run_cases

REPLICA = {
    "test_runner/regress/test_ltap_replica_faults.py": (
        "test_ltap_replica_limits",
        "test_ltap_replica_conflict",
        "test_ltap_replica_transition",
    )
}
SCALE = {
    "test_runner/regress/test_ltap_scale.py": (
        "test_ltap_scale_export",
        "test_ltap_scale_evolution",
        "test_ltap_scale_isolation",
        "test_ltap_scale_maintenance",
    )
}
SERVICE = {
    "test_runner/regress/test_ltap_batch.py": ("test_ltap_batch",),
}
PHYSICAL = {
    "test_runner/regress/test_ltap_codec.py": ("test_ltap_codec", "test_ltap_summaries"),
    "test_runner/regress/test_ltap_direct.py": ("test_ltap_direct", "test_ltap_direct_failures"),
    "test_runner/regress/test_ltap_catalog.py": (
        "test_ltap_catalog",
        "test_ltap_consumers",
        "test_ltap_branch",
    ),
    "test_runner/regress/test_ltap_candidate.py": ("test_ltap_candidate_recovery",),
    "test_runner/regress/test_ltap_cut.py": ("test_ltap_cut",),
    "test_runner/regress/test_ltap_fusion.py": (
        "test_ltap_fusion_ab",
        "test_ltap_fusion_ba",
        "test_ltap_fusion_changes",
        "test_ltap_fusion_lag",
        "test_ltap_fusion_failures",
    ),
    "test_runner/regress/test_ltap_mvcc.py": ("test_ltap_mvcc",),
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--suite",
        choices=(
            "replica",
            "scale",
            "physical",
            "storage-tp",
            "service",
            "all",
        ),
        default="all",
    )
    args = parser.parse_args()
    if args.suite == "service":
        os.environ["LTAP_PHASE4"] = "1"
        run_cases(SERVICE)
        return
    if args.suite == "storage-tp":
        os.environ["LTAP_STORAGE_TP"] = "1"
        run_cases({"test_runner/performance/test_ltap_storage.py": ("test_ltap_storage_tp",)})
        return
    root = Path(os.getenv("TEST_OUTPUT", "test_output")).resolve()
    replica = args.suite in ("replica", "all")
    if replica:
        pg = Path(os.getenv("POSTGRES_DISTRIB_DIR", "pg_install")) / "v17/lib/postgresql"
        for name in ("ltap_replica.so", "ltap_engine_v1.so", "libduckdb.so"):
            if not (pg / name).is_file():
                parser.error("point POSTGRES_DISTRIB_DIR at the standalone --replica installation")
    os.environ["LTAP_PHASE4"] = "1"
    for suite, cases in (("replica", REPLICA), ("scale", SCALE), ("physical", PHYSICAL)):
        if args.suite in ("all", suite):
            os.environ["TEST_OUTPUT"] = str(root)
            run_cases(cases, lfc=suite == "replica")


if __name__ == "__main__":
    main()
