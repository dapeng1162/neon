# Running locally

First make a release build. The `-s` flag silences a lot of output, and makes it
easier to see if you have compile errors without scrolling up.
`BUILD_TYPE=release CARGO_BUILD_FLAGS="--features=testing" make -s -j8`

You may also need to run `./scripts/pysync`.

Then run the tests
`DEFAULT_PG_VERSION=17 NEON_BIN=./target/release poetry run pytest test_runner/performance`

Some handy pytest flags for local development:
- `-x` tells pytest to stop on first error
- `-s` shows test output
- `-k` selects a test to run
- `--timeout=0` disables our default timeout of 300s (see `setup.cfg`)
- `--preserve-database-files` to skip cleanup
- `--out-dir` to produce a JSON with the recorded test metrics.
  There is a post-processing tool at `test_runner/performance/out_dir_to_csv.py`.

## LTAP baseline

The [full entry](../README.md#ltap-baseline) runs the read controls and
one isolated TP sample serially. It checks the installed PG17 binaries
against the gitlink and version table, requires testing features and disables
LFC. The PG17 release regression job runs the same entry on x64 without LFC.
For a TP-only repetition on the verified build use

```sh
out=$(mktemp -d)
TEST_OUTPUT="$out" BUILD_TYPE=release DEFAULT_PG_VERSION=17 USE_LFC=false \
  ./scripts/pytest -n 0 -ra test_runner/performance/test_ltap_baseline_tp.py
```

Each run initializes a scale-1 pgbench database on a fresh primary.
Four clients on one thread each warm up with 250 transactions and then
run 2,500 simple updates using seed 42. Each transaction updates a random
account and appends one history row. The primary uses 32 MiB of shared
buffers and synchronous commit. The single Safekeeper and Compute use
fixture defaults with fsync off. These local measurements offer no
durability guarantee.

The full entry prints the directory containing collection and JUnit
reports. Under that directory (or `$out`), the TP case stores `tp.json`,
raw `txn.*` data and pgbench output. Take TPS excluding initial connections
from the measured pgbench stdout. For P50, P95 and P99 sort log column
three in microseconds and take ranks 5,000, 9,500 and 9,900 starting at one.
Divide `wal_bytes` by `transactions` for bytes per commit, or by
`elapsed_ns / 1e9` for bytes per second including process startup, execution
and polling until the Pageserver reaches the final flush LSN. Subtract the
first counters from the last to recover received payload and committed
record counts. See the [comparison protocol](../../docs/features/ltap-baseline/VERIFICATION.md#measurement-protocol)
for run order, aggregation and thresholds.

# What performance tests do we have and how we run them

Performance tests are built using the same infrastructure as our usual python integration tests. There are some extra fixtures that help to collect performance metrics, and to run tests against both vanilla PostgreSQL and Neon for comparison.

## Tests that are run against local installation

Most of the performance tests run against a local installation. This is not very representative of a production environment. Firstly, Postgres, safekeeper(s) and the pageserver have to share CPU and I/O resources, which can add noise to the results. Secondly, network overhead is eliminated.

In the CI, the performance tests are run in the same environment as the other integration tests. We don't have control over the host that the CI runs on, so the environment may vary widely from one run to another, which makes the results across different runs noisy to compare.

## Remote tests

There are a few tests that marked with `pytest.mark.remote_cluster`. These tests do not set up a local environment, and instead require a libpq connection string to connect to. So they can be run on any Postgres compatible database. Currently, the CI runs these tests on our staging and captest environments daily. Those are not an isolated environments, so there can be noise in the results due to activity of other clusters.

## Noise

All tests run only once. Usually to obtain more consistent performance numbers, a test should be repeated multiple times and the results be aggregated, for example by taking min, max, avg, or median.

## Results collection

Local test results for main branch, and results of daily performance tests, are stored in a [neon project](https://console.neon.tech/app/projects/withered-sky-69117821) deployed in production environment. There is a Grafana dashboard that visualizes the results. Here is the [dashboard](https://observer.zenith.tech/d/DGKBm9Jnz/perf-test-results?orgId=1). The main problem with it is the unavailability to point at particular commit, though the data for that is available in the database. Needs some tweaking from someone who knows Grafana tricks.

There is also an inconsistency in test naming. Test name should be the same across platforms, and results can be differentiated by the platform field. But currently, platform is sometimes included in test name because of the way how parametrization works in pytest. I.e. there is a platform switch in the dashboard with neon-local-ci and neon-staging variants. I.e. some tests under neon-local-ci value for a platform switch are displayed as `Test test_runner/performance/test_bulk_insert.py::test_bulk_insert[vanilla]` and `Test test_runner/performance/test_bulk_insert.py::test_bulk_insert[neon]` which is highly confusing.

## LTAP replica comparison

After the [private PG17 setup](../README.md#ltap-prototypes), run
`./scripts/ltap_prototypes.py --suite campaign` on an idle host. Do not
run other tests in parallel. [test_ltap_mix](test_ltap_mix.py) reuses the
[baseline](#ltap-baseline) transaction driver, counters, seed and warmup.
All modes load the same extra tables before pgbench initialization.
Use a fresh tenant, no primary LFC and 32 MiB shared buffers. A and B
are separate pure runs of the same executable and harness. Both the
project and pre-phase revisions have the same server code. N, L and D
add one replica with native PG, native PG with 64 MiB LFC and pg_duckdb
with 64 MiB LFC respectively. D preloads the plugin on **both** the
primary and replica. The report
joins 65,536 facts with 32 weights per key on 32 keys and sums integer
products. All 32 ordered sums must match independent expectations.

The [runner](../../scripts/ltap_prototypes.py) rotates the five runs in
four blocks. Each folder contains a fresh collection and JUnit report,
`tp.json`, pgbench outputs and transaction logs. For the replica modes
`mix.json` also includes the following measurements.

* Wait for a fresh transactional WAL marker before the first query.
  Measure polling time from receipt of the marker position separately.
  There is no wait for primary freshness in the timed report.
* Time through receipt of all result rows. Cold means a fresh replica
  with shared buffers cleared and positive fact heap reads. Warm requires
  more hits and zero additional heap reads. For refill clear shared
  buffers while retaining LFC and check file cache hits separately.
  Read-ahead can already hit LFC during the first scan. Neither the OS
  nor storage caches are flushed. Check the plan and both DuckDB table
  scan notices in each accelerated execution.
* Start one client at 100 ms into the measured interval, then schedule a
  report every 500 ms. Keep all attempts. Require at least one complete
  execution between the first and last logged pgbench completions. Use
  only those fully overlapping reports for each run's mixed median.

`samples.json` contains all four values per mode per metric. Compare
medians using the [measurement protocol](../../docs/features/ltap-rc-prototype/VERIFICATION.md#measurement-protocol).
The command fails on a missing path, an individual TP degradation above
20% against A or a missing report benefit over either native mode.
Replay wait and raw process counters are diagnostic. CI runs one sample
of B, N, L and D to verify coverage. Use the repeated comparison for
performance acceptance.

### Comparing two plugin builds

For a plugin change, also build the previous plugin in a separate private
prefix from the same standard installation. For example, run the following
from the repository root with the standard `POSTGRES_DISTRIB_DIR` and the
new private installation at `$work/pg_install`.

```bash
POSTGRES_DISTRIB_DIR=$(realpath "${POSTGRES_DISTRIB_DIR:-pg_install}")
export POSTGRES_DISTRIB_DIR
mkdir "$work/previous"
git archive dec133d scripts/ltap_pg_duckdb.sh scripts/ltap_pg17.patch | tar -x -C "$work/previous"
(cd "$work/previous" && env -u COPT ./scripts/ltap_pg_duckdb.sh "$work/old")
POSTGRES_DISTRIB_DIR="$work/pg_install" ./scripts/ltap_prototypes.py \
  --suite campaign --previous-pg-install "$work/old"
```

The [paired protocol](../../docs/features/ltap-rc-prototype/VERIFICATION.md#paired-plugin-comparison)
adds a sixth mode O with the previous plugin on both Computes. Each run
records its selected prefix and binary digests in `installation.json`.
The runner checks that only the plugin differs among the three recorded
binaries and rejects a changed installation within a series. Both
Computes report their active PG library directory before a plugin run.
D must also meet the 20% limit against O on each TP and report metric.
Recompute these 24 runs with `summarize(root, paired=True)` in
`scripts/ltap_prototypes.py`. Use `summarize(root)` for the original 20.
CI runs `poetry run python scripts/test_ltap_campaign.py` with synthetic
data to check the paired threshold and rejection of identical builds.

## LTAP phase three

Use [the functional setup](../README.md#ltap-phase-three) first. The
four-block [guard campaign](../../scripts/ltap_guard_mix.py) requires
three PG17 release testing builds of the Neon services, at the fixed
reference `b3df668`, the preceding stage `0ffd47b` and the working
revision. Build each in an independent checkout with the same toolchain
and flags. Point `NEON_BIN` at the current service binaries. Keep the
phase-two and guarded plugin installations in their original build
locations. Their loader search paths include those prefixes.
Build the previous adapter with the phase-two permission fix at `0ffd47b`.
The runner verifies both previous RC cases in `previous-rc` before
measuring. Matching PG and DuckDB libraries alone cannot distinguish
the two phase-two builds.

```sh
POSTGRES_DISTRIB_DIR="$work/guard" ./scripts/ltap_guard_mix.py \
  --fixed-bin "$fixed/target/release" --previous-bin "$previous/target/release" \
  --previous-pg-install "$work/pg_install" --suite core
```

The core rotates nine runs per block. A and B use the reference services,
C uses the current services with no plugin, P preloads the guarded
extension on the primary only, N and L use native replicas without and
with LFC, D keeps the registered extension with acceleration disabled,
O forces the old engine and G admits the guarded report. Compare
`--suite steady` for an additional 60-second TP stream, `--suite large`
for N/L/O/G on 4,194,304 rows and `--suite scale` for separate thread,
memory and client settings. `--suite all` runs all profiles serially.
Keep the host idle during measurement.

Retain the whole output directory. The manifest identifies the selected
builds. Each profile contains raw PG17 client logs, execution samples,
JUnit results and `summary.json` with all samples, medians, ranges and
directional percentage changes. Replay the profile from the repository
root, replacing the argument with the output path. Review the previous
RC results alongside the manifest when accepting a replay. Validate
each client's nominal 100 ms start delay and 500 ms cadence within
100 ms and reject a gap longer than one interval at the end of the TP
window. Require at least one fully overlapping report per client.

```sh
PYTHONPATH=scripts python3 - "$campaign/core" <<'PY'
from pathlib import Path
import sys
from ltap_guard_mix import summarize
folder = Path(sys.argv[1])
failures = summarize(folder, folder.name)
if failures:
    raise SystemExit("\n".join(failures))
PY
```

The [publication control](test_ltap_publish.py) runs in the incremental
suite. It writes `costs.json` for six methods on fresh copies of one
6,400-row integer-key stream, with 100 inserts, 100 sparse updates and
100 clustered updates. Full replacement uses one file. The single-cut
reader compares groups of 8, 32 and 128 heap pages. The two-cut control
compares both complete historical row sets by key. Logical decoding
imports the snapshot exported by the slot, peeks at one committed
`test_decoding` transaction and consumes exactly that batch after CAS.
These last two controls replace affected 512-key ranges. Logical parsing
only accepts the fixed synthetic stream and keeps an in-memory key map.

The result includes rows fetched via SQL, logical message bytes, physical
stream bytes, written and live Parquet bytes, elapsed time through a
verified external query and its reader component. Zero stream bytes
indicate an unused interface. These metrics exclude protocol overhead,
catalog traffic and object-store metadata. The controls establish path
coverage and absolute latency on this stream. Single runs cannot establish
TP overhead, comparative steady-state performance or crash recovery for
the alternative methods.

### Concurrent incremental publication

Use the same release binaries and test host as the guarded experiment.
Select the standard PG installation. Supply the optional wheel directory
from the [functional setup](../README.md#ltap-phase-three).

```sh
PYTHONPATH="$work/python" ./scripts/ltap_publish_mix.py \
  --fixed-bin "$fixed/target/release" --previous-bin "$previous/target/release"
```

The [publication driver](../../scripts/ltap_publish_mix.py) rotates
ABCI, BCIA, CIAB and IABC. Each uses a fresh primary, the same 10,000
measured transactions and the same acknowledged single-row update. A
and B use the two reference builds. C and I use the current build.
Only I registers a source and warms a real Iceberg reader. After pgbench
warmup, I publishes the initial image before the common update. After
the first logged pgbench transaction the publisher reads the interval,
replaces one eight-page group, commits it and checks a new external
query against 1,500 expected rows. The entire advance and external
read must fall inside the measured TP window. Visibility includes
the wait from acknowledgement. Report incomplete overlap as failure.
The separate `--smoke` command runs I once without baseline comparisons.
Each full run writes a manifest, individual JUnit reports, `mix.json`,
`tp.json`, raw client logs and a recomputable `summary.json`.

To recompute a publication campaign, use the root containing the ABCI
subdirectories. Supply `smoke=True` only for the separate smoke folder.

```sh
PYTHONPATH=scripts python3 - "$campaign" <<'PY'
from pathlib import Path
import sys
from ltap_publish_mix import summarize
failures = summarize(Path(sys.argv[1]))
if failures:
    raise SystemExit("\n".join(failures))
PY
```

## LTAP scan ablation

Use the [PG17 guarded installation and extra wheels](../README.md#ltap-phase-three)
in a clean test environment. A single small case exercises the real
replica, the column controls and the refresh checks. Keep the output for
the [negative checks](../../scripts/test_ltap_scan.py).

```bash
study=$(mktemp -d)
export POSTGRES_DISTRIB_DIR="$work/guard"
export PYTHONPATH="$work/python"
TEST_OUTPUT="$study" ./scripts/ltap_scan.py --smoke
poetry run python scripts/test_ltap_scan.py "$study"/scan-*
./scripts/ltap_scan.py --smoke --replay "$study"/scan-*
```

For the full study, use isolated testing builds of the reference services
as in the [phase-three protocol](#ltap-phase-three). Select stage services
with the `0ffd47b` revision banner through `NEON_BIN`. The guarded plugin
and pinned PG installation are common test inputs. Use an idle machine,
a new output directory and no concurrent benchmarks.

```bash
study=$(mktemp -d)
NEON_BIN="$previous/target/release" TEST_OUTPUT="$study" \
  ./scripts/ltap_scan.py --fixed-bin "$fixed/target/release"
./scripts/ltap_scan.py --replay "$study"/scan-*
```

The [driver](../../scripts/ltap_scan.py) records a manifest, exact pytest
collection, JUnit outcomes, individual `scan.json` files and a
`summary.json`. The replay checks those cases and reconstructs the summary.
A comparison above the 20 percent threshold returns failure even if all
workloads completed. Retain failed runs. Read the
[measurement protocol](../../docs/features/ltap-scan-ablation/VERIFICATION.md#measurement)
for the order and controls.

[Replica measurements](test_ltap_scan.py) use ordinary SELECT under local
read committed, with roles that have the same table privileges. The
[local controls](../fixtures/ltap_arrow.py) take two binary COPY streams in
one read-only repeatable-read transaction. The local image is discarded
after the case. The same process compares Arrow tables with 4,096 rows per
chunk, combined Arrow columns, and tables materialized with CREATE TABLE
AS inside DuckDB. It checks a second cut after a known two-key update.
Do not use the changed-key shortcut for untracked changes. A snapshot
identifier or replay LSN alone cannot authorize reuse at a new statement.
The runner creates no shared cache or new persistent database format.

## LTAP online report ablation

Use the [guarded PG17 installation](../regress/ltap-guard.md#build-and-test)
and an idle host. This experiment issues the original SELECT on a Neon
read replica. It needs no Python Arrow installation. The
[smoke case](test_ltap_cache.py) checks 65536 facts with the page tracking
mode, including a real sparse update. Run the
[negative checks](../../scripts/test_ltap_cache_replay.py) on that archive.

```sh
export NEON_BIN="$previous/target/release"
export POSTGRES_DISTRIB_DIR="$work/guard"
smoke=$(mktemp -d)
TEST_OUTPUT="$smoke" ./scripts/ltap_cache.py --smoke
poetry run python scripts/test_ltap_cache_replay.py "$smoke"/cache-*
./scripts/ltap_cache.py --smoke --replay "$smoke"/cache-*
```

For a full comparison use the two service builds from
[phase three](#ltap-phase-three). Build the earlier guard from ef4200a
against the same original PG distribution. Keep both prefixes in place.
Here standard_pg points to the original PG installation, containing v17.

```sh
mkdir "$work/earlier"
git archive ef4200a scripts | tar -x -C "$work/earlier"
(cd "$work/earlier" && POSTGRES_DISTRIB_DIR="$standard_pg" \
  ./scripts/ltap_pg_duckdb.sh "$work/earlier-guard" --guard)
study=$(mktemp -d)
TEST_OUTPUT="$study" ./scripts/ltap_cache.py --fixed-bin "$fixed/target/release" \
  --previous-prefix "$work/earlier-guard"
./scripts/ltap_cache.py --replay "$study"/cache-*
```

The [runner](../../scripts/ltap_cache.py) checks collection, JUnit outcomes,
plan provider, actual operation counts, ordered results, replay progress
and heap block counts. Retain the manifest, per-cell collection, JUnit
and cache.json files and summary.json. Replay needs only Python 3.11 and
the repository scripts. The [protocol and results](../../docs/features/ltap-replica-cache/VERIFICATION.md#performance-protocol)
define the four rotations, comparison metrics and scope. The first report
starts with a primed LFC and no backend image. Construction and refresh
times include the report itself. Write and replay timings are separate.
