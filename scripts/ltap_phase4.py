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
MIGRATE = {"test_runner/regress/test_ltap_migrate.py": ("test_ltap_migrate",)}
SERVICE = {
    **MIGRATE,
    "test_runner/regress/test_ltap_batch.py": ("test_ltap_batch",),
    "test_runner/regress/test_ltap_service.py": ("test_ltap_service",),
    "test_runner/regress/test_ltap_restore.py": ("test_ltap_restore",),
    "test_runner/regress/test_ltap_statement.py": ("test_ltap_statement",),
}
PHYSICAL = {
    "test_runner/regress/test_ltap_codec.py": ("test_ltap_codec", "test_ltap_summaries"),
    "test_runner/regress/test_ltap_direct.py": (
        "test_ltap_direct",
        "test_ltap_direct_failures",
        "test_ltap_direct_sessions",
        "test_ltap_direct_identity",
    ),
    "test_runner/regress/test_ltap_tp_history.py": ("test_ltap_tp_history",),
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
            "service-tp",
            "service-tp-reuse",
            "service-tp-isolated",
            "service-tp-images",
            "site",
            "migrate",
            "statement-perf",
            "all",
        ),
        default="all",
    )
    args = parser.parse_args()
    if args.suite.startswith("service-tp"):
        os.environ["LTAP_TP_PROFILE"] = args.suite.partition("service-tp-")[2] or "cold"
        args.suite = "service-tp"
    if args.suite == "site":
        if not os.getenv("LTAP_SITE_DSN") or not os.getenv("LTAP_SITE_S3"):
            parser.error("provide a new site database and a dedicated persistent object server")
        os.environ["LTAP_SITE"] = "1"
        run_cases({"test_runner/regress/test_ltap_site.py": ("test_ltap_site",)})
        return
    if args.suite in ("service", "migrate", "service-tp", "statement-perf"):
        if not os.getenv("LTAP_WEED"):
            parser.error("pass LTAP_WEED pointing at the pinned object server")
        os.environ.update(LTAP_PHASE4="1", LTAP_SERVICE="1")
        if args.suite == "migrate":
            handoff = Path(os.getenv("LTAP_MIGRATE_FILE", ""))
            if not handoff.is_absolute() or not handoff.parent.is_dir() or os.path.lexists(handoff):
                parser.error("set LTAP_MIGRATE_FILE to a new absolute path in a private directory")
            run_cases(MIGRATE)
        elif args.suite == "service":
            os.environ.pop("LTAP_MIGRATE_FILE", None)
            run_cases(SERVICE)
        else:
            slug = args.suite.replace("-", "_")
            os.environ["LTAP_" + slug.upper()] = "1"
            run_cases({f"test_runner/performance/test_ltap_{slug}.py": (f"test_ltap_{slug}",)})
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
