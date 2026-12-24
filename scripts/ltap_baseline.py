#!/usr/bin/env python3
"""Run all mandatory LTAP controls serially on the standard PG17 build."""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping

PHASE4_BASES = {
    "A": "b3df668d9093a4daf601b6da6b990c0fa6ea3e7c",
    "B": "d5154438e537a9604162502007d34a2e55be9079",
}

CASES = {
    "test_runner/regress/test_ltap_baseline.py": (
        "test_ltap_queries",
        "test_ltap_interleaving",
        "test_ltap_visibility",
        "test_ltap_detection",
    ),
    "test_runner/performance/test_ltap_baseline_tp.py": ("test_ltap_tp",),
}


def check_build(neon: Path, pg: Path) -> None:
    version, revision = json.loads(Path("vendor/revisions.json").read_text())["v17"]
    gitlink = subprocess.check_output(
        ["git", "rev-parse", "HEAD:vendor/postgres-v17"], text=True
    ).strip()
    if revision != gitlink:
        raise SystemExit(f"PG17 gitlink {gitlink} differs from version table {revision}")
    for binary in (pg / "postgres", pg / "pgbench", neon / "pageserver", neon / "safekeeper"):
        banner = subprocess.check_output([binary, "--version"], text=True).strip()
        print(banner, flush=True)
        if binary.parent == pg:
            if banner != f"{binary.name} (PostgreSQL) {version} ({revision})":
                raise SystemExit(f"Expected PostgreSQL {version} ({revision})")
        elif '"testing"' not in banner.partition("features: ")[2]:
            raise SystemExit(f"Missing testing feature in {binary}")


def check_cases(expected: list[str], actual: list[str]) -> None:
    if sorted(actual) != sorted(expected):
        raise SystemExit(f"Expected {expected}, got {actual}")


def check_report(expected: list[str], report: Path) -> None:
    executed = []
    for case in ET.parse(report).iter("testcase"):
        module = case.attrib["classname"].replace(".", "/")
        node = f"{module}.py::{case.attrib['name']}"
        for outcome in ("skipped", "error", "failure"):
            if case.find(outcome) is not None:
                raise SystemExit(f"{node} reported {outcome}")
        executed.append(node)
    check_cases(expected, executed)


def run_cases(cases: Mapping[str, tuple[str, ...]], *, lfc: bool = False) -> Path:
    neon = Path(os.getenv("NEON_BIN", "target/release")).resolve()
    pg = Path(os.getenv("POSTGRES_DISTRIB_DIR", "pg_install")).resolve()
    parent = Path(os.getenv("TEST_OUTPUT", "test_output")).resolve()
    parent.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix="ltap-", dir=parent))
    print(f"LTAP results in {output}", flush=True)
    os.environ.update(
        NEON_BIN=str(neon),
        POSTGRES_DISTRIB_DIR=str(pg),
        LD_LIBRARY_PATH=str(pg / "v17/lib"),
        TEST_OUTPUT=str(output),
        BUILD_TYPE="release",
        DEFAULT_PG_VERSION="17",
        USE_LFC="true" if lfc else "false",
    )
    os.environ.pop("PLATFORM", None)  # avoid additional benchmark parametrization
    check_build(neon, pg / "v17/bin")

    # Match fixtures.parametrize, including the optional std-fs variant.
    engine = os.getenv("PAGESERVER_VIRTUAL_FILE_IO_ENGINE")
    params = "release-pg17" + ("-std-fs" if engine == "std-fs" else "")
    expected = [f"{path}::{name}[{params}]" for path, names in cases.items() for name in names]
    pytest = ["./scripts/pytest", "-n", "0", "--reruns", "0", "-o", "xfail_strict=true", *cases]
    collection = subprocess.run(
        [*pytest, "--collect-only", "-q"], stdout=subprocess.PIPE, text=True
    )
    (output / "collection.txt").write_text(collection.stdout)
    print(collection.stdout, flush=True)
    collection.check_returncode()
    check_cases(expected, [line for line in collection.stdout.splitlines() if "::" in line])

    report = output / "results.xml"
    subprocess.run([*pytest, "-ra", f"--junitxml={report}"], check=True)
    check_report(expected, report)
    return output


if __name__ == "__main__":
    run_cases(CASES)
