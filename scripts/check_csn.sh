#!/usr/bin/env bash
# Use a dedicated target directory even when standard PG17 is already installed.
set -euo pipefail
cd "$(dirname "$0")/.."
jobs=${CARGO_BUILD_JOBS:-$(nproc)}
# Standard-install cache and baseline settings must not bypass the patch stack.
unset PG_INSTALL_CACHED PG_V17_BASELINE
export BUILD_TYPE=debug
python3 -B -m unittest -v scripts.test_prepare_postgres
make PG_V17_SERIES=series.csn postgres-check-patches-v17
make -s -j"$jobs" CARGO_BUILD_FLAGS="--locked --features testing" neon-csn
make -s -j"$jobs" postgres-check-csn-v17

export PG_VERSION=17 DEFAULT_PG_VERSION=17
export POSTGRES_BUILD_DIR="$PWD/build/csn"
export POSTGRES_INSTALL_DIR="$PWD/pg_install/csn"
export POSTGRES_DISTRIB_DIR="$POSTGRES_INSTALL_DIR"
export CARGO_TARGET_DIR="$POSTGRES_BUILD_DIR/target"
export NEON_BIN="$CARGO_TARGET_DIR/debug"
export WALPROPOSER_LIB_DIR="$POSTGRES_BUILD_DIR/walproposer-lib"
export NEON_CARGO_ARTIFACT_TARGET_DIR="$NEON_BIN"
export PATH="$POSTGRES_INSTALL_DIR/v17/bin:$NEON_BIN:$PATH"
export LD_LIBRARY_PATH="$POSTGRES_INSTALL_DIR/v17/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export NEON_PAGESERVER_UNIT_TEST_VIRTUAL_FILE_IOENGINE=std-fs

# Prevent accidental green runs in which every dedicated case was skipped.
grep -q '^#define NEON_XID64 ' "$POSTGRES_INSTALL_DIR/v17/include/postgresql/server/c.h"
test -x "$NEON_BIN/storage_scrubber"
make -s -C compute PG_VERSION=v17 PG_V17_SERIES=series.csn neon_collector.yml
cargo test --locked --features testing -p utils --lib lsn::tests
cargo test --locked --features testing -p compute_tools --lib lsn_lease::tests
cargo test --locked --features testing -p pageserver --lib csn
cargo test --locked --features testing -p pageserver --lib test_lsn_lease
cargo test --locked --features testing -p pageserver --lib tenant::remote_timeline_client::index::tests
mkdir -p "$POSTGRES_BUILD_DIR/reports"
report="$POSTGRES_BUILD_DIR/reports/csn.xml"
python3 -m pytest --junitxml="$report" test_runner/regress/test_csnlog.py \
    test_runner/regress/test_readonly_node.py::test_static_lease_retry_after_zero_ttl \
    test_runner/regress/test_readonly_node.py::test_readonly_node_gc
python3 - "$report" <<'PY'
import sys
from xml.etree import ElementTree

cases = ElementTree.parse(sys.argv[1]).findall(".//testcase")
if not cases or any(case.find("skipped") is not None for case in cases):
    raise SystemExit("Expected all dedicated CSN tests to run")
PY
