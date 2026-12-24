# Publication under continuous PG17 load

Use the [C2 and C4 verification matrix](../../docs/features/ltap-arrow-duckdb/VERIFICATION.md#c2-publication-matrix)
for the fixed schedules, arm definitions, thresholds and eligible comparisons.
The [driver](../../scripts/ltap_coexist.py) runs one
[pytest case](test_ltap_coexist.py) per cell. Every cell gets a fresh
tenant and isolated test bucket. Nothing installs a service or changes
a production setting. Remove the disposable tenant data after archiving
the evidence.

## Setup

From the repository root use the [phase three setup](../README.md#ltap-phase-three)
for PG17.5, the testing release services and the pinned optional Python
wheels. Use a dedicated Linux host or network namespace with loopback up.
Set `NEON_BIN` to the stage services, `POSTGRES_DISTRIB_DIR` to the standard
PG prefix and `LTAP_WAL` to the current release helper. For a full
comparison set `fixed` to the project reference bin directory. The two
[service revisions](../../scripts/ltap_guard_mix.py) are checked against
the banners of both binaries. A smoke test uses the local testing build
without making any performance comparisons.

```sh
out=$(mktemp -d)
PYTHONPATH="$work/python" TEST_OUTPUT="$out" poetry run python scripts/ltap_coexist.py --smoke
PYTHONPATH="$work/python" poetry run python scripts/test_ltap_coexist.py "$out"/coexist-*
out=$(mktemp -d)
PYTHONPATH="$work/python" TEST_OUTPUT="$out" poetry run python scripts/ltap_coexist.py --fixed-bin "$fixed"
PYTHONPATH="$work/python" poetry run python scripts/ltap_coexist.py --replay "$out"/coexist-*
```

A dedicated 20-minute step in the release PG17 non-LFC CI job
builds a fresh replica prefix and installs the optional wheels. It runs
capacity, the six-arm publication smoke, shared Arrow and joint load,
including their negative checks. Use `--smoke --replay` for smoke evidence.
The full run executes 40 cells serially. Do not rerun individual cells,
mix builds or reuse tenants. A threshold breach produces a nonzero status
after writing the full summary. A missing execution, bad snapshot, wrong
transaction or incomplete evidence invalidates the campaign.

## Evidence and limits

In C2 the publisher uses `postgres` while all three pgbench invocations
use `tp` on the same primary. The fixture accepts explicit LFC settings
and checks a zero effective limit in both databases. Every arm, including
A and B, runs 42 seconds of timed transactions. The last logged transaction
must finish at least 30 seconds after each source acknowledgement.
The [publisher fixture](../fixtures/ltap_coexist.py)
bootstraps before the timed stream. One worker runs the six changes on
the absolute schedule. A second worker consumes their acknowledgements
in order. An upload failure on change two leaves the prior head visible.
A new publisher reloads the head and repeats the work. The clock runs
continuously from the autocommit acknowledgement through receipt of a
verified fresh external result. The post-commit hook marks publication
separately, before metadata reload and external reads. A second DuckDB
process holds the first snapshot across all six commits.

In F, P, Q, R, D, X and Y the source worker obtains a complete,
durable record boundary at or after the observed flush position,
before queuing the event. Capture must finish before the next
scheduled change and its actual start. The predecessor is the
previous captured boundary, starting at the bootstrap cut. This
allows capture to continue while a publication is still queued.
The [event cut correction](../../docs/features/ltap-arrow-duckdb/VERIFICATION.md#c2-event-cut-correction)
requires publication and retry at exactly this boundary. Each
attempt checks the catalog parent, source registration, generation,
history, GC cutoff, durable position and leases for both boundaries
before reading and again after upload. Replay checks those samples
against the capture, attempt and committed state. Only the coexistence
harness supplies this target to the private advance path.

Logical decoding checks each transaction against the actual changed
keys and values, peeks again on failure, and advances the slot only
after the Iceberg commit. Decoded bytes include both message payloads
per attempt, the initial peek followed by recheck or consumption. The
two-cut control includes both SQL reads for every attempt. Neither
key-based method supports general input or recovery after losing its
in-memory model. The retry tests do not establish crash recovery.

In [control D](../../docs/features/ltap-arrow-duckdb/VERIFICATION.md#d-parent-reuse),
keep the last confirmed static endpoint open. Start one candidate per
attempt. Read the complete current and previous tables on separate
connections in fresh read-only repeatable-read transactions. Compute
the change set from the two ordered SQL results. Promote the candidate
only after the catalog commit and a full external verification. A
staged failure closes the candidate before retry. The previous endpoint
serves another complete scan. Close the last endpoint at the end of
the stream and register both endpoints for cleanup on exceptions.

Replay checks eight distinct starts and 15 complete reads, including
bootstrap. Match the endpoint ID, port, postmaster start, backend PID,
registered source, actual recovery target, normalized replay and redo
positions, leases, scan intervals, row counts and ordered hashes. The
endpoint lifetimes must permit at most two active static endpoints.
Retain each original endpoint ID and path through teardown. If the
normal stop leaves its directory behind, issue an explicit
`endpoint stop --destroy` for that endpoint. Check that the directory
is gone before recording completion. A failed stop still fails the
test even if cleanup succeeds on retry. The negative suite simulates
startup, read and stop failures, a no-op stop, a remaining directory
and an error in both cleanup paths.

Each `coexist-*` directory has a manifest with build and source hashes.
Each cell retains collection output, JUnit, pgbench commands and raw
transaction logs alongside `coexist.json`. Keep the original run and
case directory names when moving archives. Replay checks the primary
port, database, DSN, log prefix and per-client ordering. Physical WAL
bytes must span the interval from the normalized parent LSN through
the chosen cut. Replay checks ordered result
digests against a reconstructed complete row set, the pinned snapshot,
monotonic progress, slot feedback and immutable object inventories.
`summary.json` reports every event, four-block medians and ranges, the
96 TP comparisons, and per-distribution cost ratios against full copy.
Zero denominators have no ratio. Affected files, bytes and input work
include the failed attempt. Retained Parquet counts include superseded
and uncommitted files. Total bucket usage includes metadata. Loopback
bytes use the TX counter from `/proc/net/dev` in the runner's namespace
over each publication and the whole timed stream. These include TP,
storage and control traffic, plus unrelated background traffic when
the network namespace is shared.

## Parquet row groups

The [C2a comparison](../../docs/features/ltap-arrow-duckdb/VERIFICATION.md#c2a-row-group-ablation)
adds X (full copy) and Y (32 pages per file) to the original arms.
Both cap new row groups at 1024 rows. F and Q use the original
128-row cap. The smoke order is FPDLXY. Full runs rotate ABFPQRDLXY.

After each timed stream the fixture downloads all Parquet objects
into the cell's `parquet/` directory. Keep this directory and use
the same optional PyArrow wheels for replay. The driver reopens each
file, checks its digest, length, metadata size and actual row group
boundaries, and ties each file to a bootstrap or upload attempt.
The [restart regression](../regress/ltap-restart.md) checks writer
handoff and recovery with both caps.

The separate `row_group_ablation` summary compares Y with Q for the
six TP metrics and the four-block median of cell visibility medians.
It also reports Y/F, Y/Q and Y/X byte ratios by distribution, using
the median of eight event totals. Both attempts for a failed upload
belong to the same total. Sparse updates must write over 20% fewer
Parquet bytes than both F and Q, with at most 20% growth against X.

## Joint stream

Build a separate prefix with the deferred replica provider. Keep
`NEON_BIN`, `LTAP_WAL`, the wheels and both service revisions as above.

```sh
./scripts/ltap_pg_duckdb.sh "$work/replica" --replica
out=$(mktemp -d)
PYTHONPATH="$work/python" POSTGRES_DISTRIB_DIR="$work/replica" TEST_OUTPUT="$out" \
  poetry run python scripts/ltap_coexist.py --joint --smoke
poetry run python scripts/test_ltap_coexist.py --joint "$out"/coexist-*
out=$(mktemp -d)
PYTHONPATH="$work/python" POSTGRES_DISTRIB_DIR="$work/replica" TEST_OUTPUT="$out" \
  poetry run python scripts/ltap_coexist.py --joint --fixed-bin "$fixed"
./scripts/ltap_coexist.py --joint --replay "$out"/coexist-*
```

In C4 all inputs are in the same database on one timeline. For every
joint tenant (A, B, H, I and J), set `checkpoint_distance` to 8 MiB.
Read the Pageserver's effective value before and after the stream
and require exactly 8388608 bytes both times. C2 retains the default
tenant checkpoint setting. Every arm
runs `VACUUM (ANALYZE)` on the fact and weight tables before timing.
Autovacuum stays enabled. Replay checks that their maintenance counters
remain unchanged during the stream. There is
no held writer or injected failure. I and J use eight-page groups
with the default 128-row cap. They retain S3 object inventories and
external read evidence. Raw Parquet archives and the offline PyArrow
dependency are specific to C2.

For [static startup](../../docs/features/ltap-arrow-duckdb/VERIFICATION.md#c4-static-startup),
I and J use the same leased event cuts and two checks per attempt
as C2. Complete capture within two seconds of each scheduled change
and before the next actual write. Keep the eight-second schedule,
60-second stream and acknowledgement-based visibility clock.

Each static endpoint records its ID, PG and HTTP ports, startup
interval, compute `/metrics.json`, SQL recovery target, replay and
redo LSNs and WAL decode interval. The metric response has no LSN.
Connect it to the target through the same endpoint's HTTP port
and static SQL session. Validate all seven starts, including bootstrap.
The per-event summary distinguishes elapsed `create_start` time,
compute-reported startup, `basebackup_ms`, backup bytes and elapsed
WAL decoding. Compute backup time covers fetching and extracting
the backup. It may differ from the Pageserver's own log duration.
These measurements are diagnostic. Joint replay and its negative
cases run without the optional publication wheels.

H and J use a single [deferred report session](../fixtures/ltap_coexist_report.py)
with the default private Arrow cache. The first build, repeat query
and startup are separate from the 120 timed reports at 0.1 through
59.6 seconds. Each sample retains actual provider counters, backend
identity, ordered rows and both monotonic and wall-clock timestamps.
Replay checks the plan, process mappings and both replay barriers.
It requires `ltap.shared_groups=0`, `ltap.verify=off` and no shared
cache or reference notices. Each DuckDB initialization must fit
within the complete statement. Wall-clock samples bracket each
monotonic reading. All brackets must admit a common clock offset
after accounting for microsecond truncation.
For each of the six publications J must have a nonempty intersection
between a timed report, the interval through catalog commit and a
logged transaction. The summary records a witness for each. An
external read alone cannot supply this overlap.

CI runs J once and checks negative samples. The complete matrix has
20 cells, 36 TP comparisons and two further gates, J report latency
against H and J visibility against I. Those use medians within each
cell followed by medians across the four blocks. A 30-second breach
on an individual update remains a failure regardless of medians.

## Phase four joint stream

Use the same private replica prefix, optional wheels and current
`LTAP_WAL` as in the joint stream. Set `NEON_BIN` to services built at
`d515443` and `fixed` to those at `b3df668` for a full comparison. The
[phase four gates](../../docs/features/ltap-qualification/VERIFICATION.md#performance-protocol)
apply to these two revisions. The smoke run uses the current testing
build and exercises B (TP), H (TP and reports), I (TP and publication)
and J (all three), once each. It verifies functionality only.

```sh
export POSTGRES_DISTRIB_DIR="$work/replica"
out=$(mktemp -d)
PYTHONPATH="$work/python" TEST_OUTPUT="$out" poetry run python scripts/ltap_coexist.py --phase4 --smoke
PYTHONPATH="$work/python" poetry run python scripts/test_ltap_coexist.py --phase4 "$out"/coexist-*
out=$(mktemp -d)
PYTHONPATH="$work/python" TEST_OUTPUT="$out" poetry run python scripts/ltap_coexist.py --phase4 --fixed-bin "$fixed"
PYTHONPATH="$work/python" poetry run python scripts/ltap_coexist.py --phase4 --replay "$out"/coexist-*
```

The version 2 manifest separates this run from C4. The full run retains
the four ABHIJ rotations, 38 comparisons, absolute schedules and three-way
overlap checks. I and J use Y's 32-page physical groups and 1024-row
Parquet cap. Keep their `parquet/` directories for offline replay.
Replay checks the actual archived boundaries, recorded cap and file
membership against the source changes. Some groups contain fewer than
1024 rows. The cap is an upper bound.

For every I and J cell, `visibility.json` records each source
acknowledgement through a verified native DuckDB read, nearest-rank
P50/P95/P99, maximum, breaches, pending observations and unavailable
intervals. A capture or publication exception stops consumption.
Normal exception cleanup joins both workers and saves all acknowledged
changes, including later commits without a read. The open interval
starts when the consumer detects the failure. A killed test runner can
lose the file and invalidates the run. Only complete reports consistent
with the six verified event timestamps can be replayed. A sample over
30 seconds fails even if the campaign medians pass. Run the
[SQL comparison](ltap-shared.md) separately. These timings cover the
private deferred replica and the single-shard physical publisher.

### Phase four transaction clock

On Linux, PG17 [takes a single epoch shift at startup](../../vendor/postgres-v17/src/bin/pgbench/pgbench.c#L6734)
and [adds it to monotonic microseconds for each log entry](../../vendor/postgres-v17/src/bin/pgbench/pgbench.c#L4552).
The local driver estimates this shift once per arm. It samples
wall time on both sides of a monotonic reading at the stream origin
and again after observing a complete line in the new transaction log.
The second sample must finish within the first second of measurement.
Replay checks that the line matches the first logged transaction,
the samples bracket that transaction, each bracket spans at most 50 µs
and their wall-minus-monotonic intervals intersect. Ambiguity at startup
invalidates the cell.

For TP comparisons, add the midpoint of this intersection truncated
to microseconds to each monotonic timestamp truncated to microseconds.
Apply this projection to the warmup reports as well. Replay recomputes
every projected timestamp. For the three-way overlap, narrow both ends
of the candidate intersection by the uncertainty in the estimated shift
plus one microsecond for clock truncation. A wall-clock adjustment after
startup cannot move a report into a logged transaction.

Keep the original monotonic readings and `wall_*_us` diagnostics.
Only projected microseconds enter log comparisons. Physical source
checks and lease deadlines still use the original wall readings.
This check assumes both processes use the same host clock. It cannot
exclude an unobserved step that reverses between the two samples or
a descheduled pgbench process between its two startup clock reads.
The C4 profile retains its original clock checks.
