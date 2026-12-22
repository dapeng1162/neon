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

For the 42-second stream with six fixed event cuts, a staged failure
and both TP references, see the [coexistence matrices](ltap-coexist.md).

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

For cross-session reuse after the original reader exits, see the
[shared Arrow cache comparison](ltap-shared.md).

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

The Arrow + DuckDB extension to this protocol runs D/F/G/H in smoke and
A/B/O/J/P/R/D/F/G/H in each full rotation. F and G differ in the SQL
submitted to DuckDB (join with pair count vs two per-key sums). Both
refresh the entire image on changes. H uses the same reduced query and
selective refresh. Require the actual DuckDB stream deliveries, joined
cardinalities and provider counters, faster G than F on hits and faster
H than G after sparse changes. For controls requiring the previous
seven-arm evidence format use the runner archived with that experiment.
See the [verification matrix](../../docs/features/ltap-arrow-duckdb/VERIFICATION.md).

The separate instance lifetime study keeps the original campaign intact.
Use the same prefixes as above. Each U sample uses a fresh connection
on an eligible backend-local DuckDB instance. H builds a new instance
per report. The smoke order is HU and the full study rotates ABHU.
Record initialization inside the engine. Sample the reader's resident
memory and thread count outside the measured query interval. Linux
procfs access to that backend is required.

```sh
smoke=$(mktemp -d)
TEST_OUTPUT="$smoke" ./scripts/ltap_cache.py --reuse --smoke
poetry run python scripts/test_ltap_cache_replay.py --reuse "$smoke"/cache-*
study=$(mktemp -d)
TEST_OUTPUT="$study" ./scripts/ltap_cache.py --reuse --fixed-bin "$fixed/target/release" \
  --previous-prefix "$work/earlier-guard"
./scripts/ltap_cache.py --reuse --replay "$study"/cache-*
```

## LTAP replica-only mixed workload

Use the same two service builds and guard prefix as the online report
experiment. The primary never loads the plugin. Create the workload
roles in all arms. The [case](test_ltap_engine_mix.py) measures provisioning,
two separate replay checks, first and repeated reports, and a primary
stream of 10000 transactions. Prepare the report after pgbench's bulk
initialization and warmup so seeding cannot overwrite the ring. Hold an
unrelated write open during the measured stream. Each H report in the
mixed interval must use the same clean baseline without fact reads.
An independent check requires actual report overlap with the logged
transactions and the original 500 ms cadence.

```bash
export POSTGRES_DISTRIB_DIR="$work/guard"
export NEON_BIN="$previous/target/release"
smoke=$(mktemp -d)
TEST_OUTPUT="$smoke" ./scripts/ltap_engine_mix.py --smoke
poetry run python scripts/test_ltap_engine_mix.py "$smoke"/engine-mix-*
study=$(mktemp -d)
TEST_OUTPUT="$study" ./scripts/ltap_engine_mix.py --fixed-bin "$fixed/target/release"
./scripts/ltap_engine_mix.py --replay "$study"/engine-mix-*
```

The [runner](../../scripts/ltap_engine_mix.py) rotates ABMNH four times.
A/B are pure primary workloads on the fixed and stage builds, M/N add
native readers on those builds, H adds the replica-only DuckDB reader
on stage. Keep manifest.json, summary.json, collection.txt, results.xml,
engine.json, tp.json, txn.* and pgbench stdout. A failed gate returns
nonzero even if every individual workload completed. The
[protocol](../../docs/features/ltap-arrow-duckdb/VERIFICATION.md)
distinguishes the replica metrics from TP interference. Report
initialization and barrier polling separately from server replay.

By default new runs record `format_version: 2` in both `manifest.json` and
`engine.json`. For each first and repeat barrier in M, N and H, the
monotonic clock starts just after the primary returns the marker LSN.
The barrier records `start_ns`, `elapsed_ns`, `target`, `attempts` and
the ordered `polls` list. Each entry brackets the existing replica SQL
call with `start_ns` and `end_ns` and includes `replay_lsn`, `target` and
`success`. The case buffers observations in memory until the wait ends.
Only the last poll may reach the target. Replay checks the clock bounds,
LSN progression, 20 s timeout for starting a poll and at least 5 ms
between a failed call's end and the next call's start.

Sum `end_ns - start_ns` across polls for client-observed SQL time.
The remainder of `elapsed_ns` includes retry sleeps, scheduling and
client overhead. Use the full elapsed time for both performance gates.
The same replay commands accept unversioned archives with aggregate
timings only. Replay rejects a mixture of versions.

### Replica-only steady profile

Use a separate directory for each steady run. In all five arms this
profile runs `VACUUM (ANALYZE)` on the two read-only report tables
before starting the comparison. Otherwise the initial bulk load can
trigger autovacuum on the fact table during the minute under test,
which changes pages even with no application writes to that table.
Keep autovacuum enabled and check the vacuum, autovacuum and autoanalyze
counts at both boundaries. The original fixed profile remains separate.

After the fixed stream, run the same four-client workload with
`pgbench -T60` without releasing the pending write or replacing the
reader. Keep `long.json`, `steady.*` and the additional pgbench stdout
with the files listed above. Check client logs, source identity, replay
progress, time windows and reports independently for each phase. The
two streams retain separate metrics in the summary. Apply the original
throughput, WAL, ingest and latency gates to each stream and require
the replica-only reports to beat both native controls. Include only
complete reports inside the corresponding logged transaction interval
in each latency median.

The replay gate checks PG17's 60-second alarm against the initial
connection time plus the transaction count divided by the reported TPS.
This interval must reach 60 seconds and fit inside the measured elapsed
time, allowing five microseconds for printed precision. Check each
client's completion times in sequence and reconstruct transaction starts
by subtracting logged latency. The span from the earliest start to the
last completion must agree with the TPS interval within 100 ms. Each of
the first 120 scheduled steady reports must start during a logged transaction.
The negative checks include compressed, reordered and shifted timestamps
and a gap around a report inside an otherwise full-length stream.

```bash
steady_smoke=$(mktemp -d)
TEST_OUTPUT="$steady_smoke" ./scripts/ltap_engine_mix.py --steady --smoke
poetry run python scripts/test_ltap_engine_mix.py --steady "$steady_smoke"/engine-mix-*
study=$(mktemp -d)
TEST_OUTPUT="$study" ./scripts/ltap_engine_mix.py --steady --fixed-bin "$fixed/target/release"
./scripts/ltap_engine_mix.py --steady --replay "$study"/engine-mix-*
```

### Replica provider with deferred engine loading

Use a dedicated installation and explicitly select `--deferred` for
collection, replay and negative checks. The same PG binaries serve all
arms. Only the H replica preloads `ltap_replica`. The [installer](../../scripts/ltap_pg_duckdb.sh)
puts the replica provider, versioned backend engine and DuckDB library in
the private PG library directory. Mixing these with a pg_duckdb extension
installation invalidates the experiment.

```bash
POSTGRES_DISTRIB_DIR="$standard_pg" ./scripts/ltap_pg_duckdb.sh "$work/deferred" --replica
export POSTGRES_DISTRIB_DIR="$work/deferred"
smoke=$(mktemp -d)
TEST_OUTPUT="$smoke" ./scripts/ltap_engine_mix.py --deferred --smoke
poetry run python scripts/test_ltap_engine_mix.py --deferred "$smoke"/engine-mix-*
study=$(mktemp -d)
TEST_OUTPUT="$study" ./scripts/ltap_engine_mix.py --deferred --fixed-bin "$fixed/target/release"
./scripts/ltap_engine_mix.py --deferred --replay "$study"/engine-mix-*
```

On Linux the test user needs read access to the replica processes'
`/proc` status and memory maps. The reader, monitor and postmaster must
show only the replica provider among the monitored libraries before
and after EXPLAIN. Immediately after the first report only the reader
can have the engine and DuckDB mapped, from the selected installation.
The first report includes the loading cost. Keep the original cold
barrier timing. After the fixed comparison passes, add `--steady` to
the same runner, replay and negative commands with fresh output paths.

### Prompt retry diagnostic

Use `--deferred --prompt-retry` for a separate core study. Keep the
default study and any failed gates. This version 3 diagnostic changes
monitoring traffic and omits `--steady`. It keeps the same marker,
first SQL call, four rotations and performance gates. After a miss the
client retries immediately through the eighth query, counting the first.
From the ninth query on it sleeps for 5 ms after each miss. One monotonic
20-second deadline covers the whole barrier, including the successful
query. SQL errors, missing or invalid LSNs and timeouts fail the run.

```bash
smoke=$(mktemp -d)
TEST_OUTPUT="$smoke" ./scripts/ltap_engine_mix.py --deferred --prompt-retry --smoke
poetry run python scripts/test_ltap_engine_mix.py --deferred --prompt-retry "$smoke"/engine-mix-*
study=$(mktemp -d)
TEST_OUTPUT="$study" ./scripts/ltap_engine_mix.py --deferred --prompt-retry --fixed-bin "$fixed/target/release"
./scripts/ltap_engine_mix.py --deferred --prompt-retry --replay "$study"/engine-mix-*
```

The manifest and every cell must agree on version 3 and
`retry_policy` equal to `prompt-retry`. For each poll, `sleep_ns`
records the requested sleep and `gap_ns` measures the time since the
previous SQL call ended or, on the first query, since the barrier
started. An immediate retry can still have a nonzero gap. Each barrier
records client thread CPU time with `time.thread_time_ns()`. In
`summary.json`, `polling` reports raw values and medians by arm for
the first and repeat checks. It counts all queries and those beyond the
first, total SQL time, gaps between queries and client thread CPU time.
These diagnostic costs are separate from the original elapsed-time gates.

### Releasing the synthetic writer before the steady stream

Use `--deferred --steady --release-writer` to test how much the open
transaction contributes to the slowdown during the minute-long stream.
This diagnostic keeps the original 5 ms barrier poll, four rotations,
overlap checks and performance gates. Omit `--prompt-retry` for version 4.
Keep its results separate from the steady study with the writer held
open. Version 4 requires `writer_policy` equal to `release-writer` in
the manifest and in every cell.

```bash
smoke=$(mktemp -d)
TEST_OUTPUT="$smoke" ./scripts/ltap_engine_mix.py --deferred --steady --release-writer --smoke
poetry run python scripts/test_ltap_engine_mix.py --deferred --steady --release-writer "$smoke"/engine-mix-*
study=$(mktemp -d)
TEST_OUTPUT="$study" ./scripts/ltap_engine_mix.py --deferred --steady --release-writer --fixed-bin "$fixed/target/release"
./scripts/ltap_engine_mix.py --deferred --steady --release-writer --replay "$study"/engine-mix-*
```

M, N and H keep the unrelated write pending through all 10000 mixed
transactions. The same writer then commits before the timed stream.
A replica monitor must replay a fresh marker and see both rows
`[-2, -1]`. In `engine.json`, `release` records commit and replay
times, the writer PID and its assigned XID before and after commit.
The original PID must remain present with no assigned XID. An independent
primary session records `backend_xid`, the nullable `backend_xmin` and
the xmin of its own snapshot. An idle writer can hold an XID even when
`backend_xmin` is null. H must reuse its image for the 120 scheduled
steady reports, accepting `hit` or `pending_hit` with zero refreshes.
A new `resolved_marker` must replay before the final resolved hit.
A and B remain pure TP controls without the extra writer or markers.

All arms clear the statistics snapshot and read `pgbench_accounts`
statistics outside each end of the timed stream. The two `accounts`
observations retain the relation OID, heap and index bytes, total, HOT
and new-page updates, maintenance counts and snapshot xmin. The dead
tuple estimate can decrease. Use the raw `steady.*` completion log
to compare the first and last five seconds within each run.

### Combined mixed workload qualification

Use all four options together with the dedicated replica installation
for the [version 5 study](../../docs/rfcs/2026-12-22-ltap-mixed-qualification.md).
Keep both policy fields and the version in the manifest and every cell.
Replay older studies with their original options. Preserve their results,
including the separate stress case that holds the writer open.

```bash
flags=(--deferred --steady --prompt-retry --release-writer)
smoke=$(mktemp -d)
TEST_OUTPUT="$smoke" ./scripts/ltap_engine_mix.py "${flags[@]}" --smoke
poetry run python scripts/test_ltap_engine_mix.py "${flags[@]}" "$smoke"/engine-mix-*
study=$(mktemp -d)
TEST_OUTPUT="$study" ./scripts/ltap_engine_mix.py "${flags[@]}" --fixed-bin "$fixed/target/release"
./scripts/ltap_engine_mix.py "${flags[@]}" --replay "$study"/engine-mix-*
```

The same READ COMMITTED monitor runs all seven prompt waits. Its startup
options set a 5 s statement timeout without a warmup query. The 20 s
monotonic deadline rejects late replies but cannot interrupt a blocked
transport. In each mixed arm, `engine.json` records the monitor PID and
settings in `monitor`, the two timed observations in `barriers`, and the
warmup, image, pending, release and final waits in `catchups`. Each of
these five waits records a primary flush LSN before emitting the marker.
Check `summary.json` for polling costs by phase. Only the original first
and repeat observations enter the replay timing gates.

Replay rejects any reader fields in the A and B controls. In M, N and H
the monotonic gaps from pending to release and from release to final
must each cover the corresponding measured transaction stream. All seven
monotonic waits must fit their outer wall timestamps with one common
clock offset, accounting for microsecond truncation. A wall clock step
that makes these bounds incompatible invalidates the run.

The pending check must see only `[-2]`. After 10000 transactions, the
driver commits its own test writer. The idle writer must have neither
XID nor xmin, and the observer's snapshot xmin must advance past the
old XID in this fresh tenant. Check for `[-2, -1]` before and after the
steady stream. All 120 scheduled reports must overlap transactions and
finish inside the measured stream. In every arm the accounts update
delta must equal the raw transaction count and the snapshot xmin must
advance. The driver never ends an application transaction.

### Holding the writer across both streams

Use the [version 6 experiment](../../docs/rfcs/2026-12-22-ltap-held-writer.md)
to measure the cost of retaining old tuple versions. Select one primary
layout explicitly for all arms. Keep the dedicated replica installation,
`--deferred --steady --prompt-retry` and the same layout for replay.
Omit `--release-writer`. A and B still have no replica or extra writer.
Replicas use 32 MiB shared buffers and a 256 MiB LFC in every layout.

| `--held-layout` | Primary shared buffers | pgbench fillfactor | Purpose |
| --- | ---: | ---: | --- |
| `original` | 32 MiB | 100 | Retain the original pressure |
| `buffers` | 256 MiB | 100 | Isolate the cost of primary page reads |
| `hot` | 256 MiB | 10 | Reserve heap space for same-page updates |
| `ff30` | 256 MiB | 30 | Reduce initial space while retaining room for updates |

```bash
flags=(--deferred --steady --prompt-retry)
for layout in original buffers hot hot buffers original; do
    smoke=$(mktemp -d)
    TEST_OUTPUT="$smoke" ./scripts/ltap_engine_mix.py "${flags[@]}" --held-layout "$layout" --smoke
    ./scripts/ltap_engine_mix.py "${flags[@]}" --held-layout "$layout" --smoke --replay "$smoke"/engine-mix-*
done
study=$(mktemp -d)
TEST_OUTPUT="$study" ./scripts/ltap_engine_mix.py "${flags[@]}" --held-layout hot --fixed-bin "$fixed/target/release"
./scripts/ltap_engine_mix.py "${flags[@]}" --held-layout hot --replay "$study"/engine-mix-*
```

Run the permanent negative checks on a separate hot smoke or after
the comparisons. Keep `pgbench_*.stderr` as well as `pgbench_*.stdout`.
PG17 writes the initialization command and completion evidence to the
captured stderr file. Initialization, warmup and both measured streams
must use the same executable and primary connection string.

```bash
smoke=$(mktemp -d)
TEST_OUTPUT="$smoke" ./scripts/ltap_engine_mix.py "${flags[@]}" --held-layout hot --smoke
poetry run python scripts/test_ltap_engine_mix.py "${flags[@]}" --held-layout hot "$smoke"/engine-mix-*
```

For the [additional space comparison](../../docs/features/ltap-arrow-duckdb/VERIFICATION.md#open-writer-on-the-primary),
repeat the hot smoke, negative checks and four rotations in fresh output
directories with `--held-layout ff30`. Use the same option for replay.
Initialization must specify exactly `-F30` for ff30, `-F10` for hot and
no fillfactor flag for the two default-fillfactor layouts. Check the
actual relation options and compare initial size, final heap plus index
bytes, HOT update fraction and WAL per commit across layouts.

The `held` wait replaces the release wait between streams. In M, N and H,
`release.before`, `release.held` and `release.after` record the same idle
transaction and its pinned horizon. The monitor must see only `[-2]`
before, between and after the writes. It checks again after the driver's
own COMMIT and a fresh marker for `[-2, -1]`. H must use the pending
image through all 120 steady reports and finish with a resolved hit.

Inspect `primary_layout` for the initial account heap and index sizes
before warmup. Compare the two `accounts` observations around steady
writes for size growth, HOT updates, cross-page updates and dead tuple
estimates. Divide `page_deltas` by the completion count in `long.json`.
Heap and index block reads and hits are specific to pgbench_accounts.
The first sample must account for all 11000 warmup and short updates.
Each subsequent update must have at least one heap block access. Both
observations must retain at least the initial allocation in whole pages.
Neon getpage requests and wait times cover the entire primary, including
other backends. A prefetch hit can contribute a zero-duration wait.

The larger buffer pool requires memory headroom and a restart. Lower
fillfactor increases initial heap space. Changing it on an existing table
does not move old rows. The minute-long trial gives no bound for longer
transactions. Roll back by selecting a previous profile on a fresh tenant.

### Retained versions and page reuse

Run the [capacity diagnostic](../../docs/rfcs/2026-12-22-ltap-capacity-and-publication.md)
with the PG17 deferred replica installation, `pageinspect` and the stage
release testing binaries. Use an isolated host, a new tenant and room
for the database, WAL and eight raw pgbench logs. The collector checks
for 2 GiB of remaining space and an 8 GiB timed log limit every five
seconds during the write stream. Keep additional headroom for cleanup.

```bash
smoke=$(mktemp -d)
TEST_OUTPUT="$smoke" ./scripts/ltap_capacity.py --smoke
poetry run python scripts/test_ltap_capacity.py "$smoke"/capacity-*
study=$(mktemp -d)
TEST_OUTPUT="$study" ./scripts/ltap_capacity.py
./scripts/ltap_capacity.py --replay "$study"/capacity-*
```

The default primary uses 256 MiB of shared buffers. For a manual
upper-bound experiment, change only the primary to 16 GiB with
`--large`. Use the same PG and release testing installation on a
dedicated host with room for both PostgreSQL and Neon. Budget for
retained heap versions, history, indexes and WAL in addition to the
logs. Allow the full 6000-second test timeout for setup, load,
verification and cleanup. Run each profile serially on a fresh tenant.

```bash
large_smoke=$(mktemp -d)
TEST_OUTPUT="$large_smoke" ./scripts/ltap_capacity.py --large --smoke
poetry run python scripts/test_ltap_capacity.py --large "$large_smoke"/capacity-*
large=$(mktemp -d)
TEST_OUTPUT="$large" ./scripts/ltap_capacity.py --large
./scripts/ltap_capacity.py --large --replay "$large"/capacity-*
```

Version 2 records `primary_buffer_bytes` in the manifest and summary.
Replay checks it against the CLI profile, the primary setting and
`writer_buffers` observed by the held transaction, including PID, XID
and port. The original prepared version 1 collector remains replayable
only at 256 MiB with its original summary. Before comparing profiles,
check that the PG and service hashes in both manifests match. Compare
each interval and closing TPS against that run's opening rate. Compare
heap growth, HOT fractions, cumulative getpage waits and page reuse
across profiles. Waits across multiple sessions can exceed elapsed
time. A single run per profile does not qualify a new production size.

One assigned XID stays open across 1800 seconds of simple updates from
16 clients on four workers. Both profiles retain ff30 and the 32 MiB
replica buffer pool. Inspect the start and the 300,
900 and 1800 second observations in `capacity.json`. The 30-second
smoke uses 5, 15 and 30 seconds. Each half-second slot requires a
report on the original backend starting inside a logged transaction.
The analyst prepares one parameterless report and checks its plan with
`EXPLAIN EXECUTE`. Each `EXECUTE` takes its own READ COMMITTED snapshot.
The last `pg_prepared_statements` observation must match the backend,
name and complete statement text. It must show zero custom plans and
64 generic plan selections in smoke or 3604 in the full run, including
the plan selected for EXPLAIN. PostgreSQL may still replan on invalidation.
Replay verifies the provider, actual DuckDB inputs and result rows,
low XID, horizon, committed markers and per-account history.
It checks the tenant, timeline, recovery state and port observed on
each endpoint against the fixture. All pgbench commands must match the
recorded primary DSN and original output paths. Transactions from the
same client may share a microsecond boundary but cannot overlap.

After the stream the collector samples 2048 deterministic account keys
before committing its writer. It samples them again after ordinary
`VACUUM (TRUNCATE FALSE)` and after 10000 more simple updates. On a
previously full block require fewer old tuples, more space between the
page header boundaries, then a new tuple for the sampled key consuming
space on that block. File identity must remain stable. No shrinkage is
required. Missing proof invalidates the observation.

Keep the whole output directory for replay, including the manifest,
JUnit and collection output, pgbench stdout and stderr, `stream.*` and
`reuse.*`. Successful replay means that the observation was complete.
Check `summary.json` for `failures` separately. Throughput loss above
20 percent in any interval or the closing five seconds relative to the
first five seconds fails capacity. Unexpected cache actions, including
a DuckDB bypass or overflow, also fail capacity. This diagnostic keeps
the independent version 6 comparisons unchanged.
