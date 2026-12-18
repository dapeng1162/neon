# LTAP baseline verification

## Verification matrix

The [second revision](#matrix-revision-2) replaces the original standby
snapshot transfer in Q and C. All other requirements are unchanged.

Use clean, non-root, local release Neon with testing enabled, PG17.5
from the pinned gitlink, one unsharded tenant per integration case, one
Pageserver, one Safekeeper, local storage and LFC off. A fresh primary
is joined by a read-only replica only for replica scenarios. Keep fixture
durability defaults and document them. Use bounded waits and cleanup.
No test requires a custom server.

| ID | Required input and case | Observation and falsifier | Status |
| --- | --- | --- | --- |
| B | performance `test_ltap_tp` | Validate all pgbench logs, counts, LSN progress and both ingest deltas, save measurements below | PASS |
| Q | regress `test_ltap_queries` | Deterministic small fact and dimension data, GROUP BY, join, stable sort and window. On replica, clear unpinned Compute buffers for each query, execute EXPLAIN ANALYZE BUFFERS with positive reads then zero reads and positive hits. Compare both scans in one RC statement against independent results. Reject a real primary route even with identical rows | PASS |
| C | regress `test_ltap_interleaving` | Fetch two branches of one read-only RC cursor on opposite sides of 32 commits. Check in-statement replay positions, old rows, separate cursor and next RC statement. Hot key updates, repeated appends, no-key duplicates and external large text. Observe concurrent DDL blocker via pg_blocking_pids, release and verify default | PASS |
| V | regress `test_ltap_visibility` | Timestamp acknowledged two-row writes per table, poll new PG queries, verify complete versions and all samples including coalesced commits. Pause and confirm replay, show local old result, resume in finally, observe progress and fresh rows | PASS |
| N | regress `test_ltap_detection` | Exercise the same validators with missing, extra duplicate, reordered, half-transaction, stale, regressing and unknown versions. Use controlled monotonic times at 30s and +1ns, outstanding and unavailable reads. Require full per-commit records, nearest-rank P50/95/99/max and separate pending and breach counts | PASS |
| G | Dedicated serial PG17 entry | Both explicit files with ./scripts/pytest -n 0, collection and JUnit sets against fixed cases above, fail closed on missing, extra, skipped, erroneous or interrupted runs. Demonstrate a missing case. Inspect PR and main paths for fixture, test, runner and workflow-only changes | PASS |
| I | Full delta | Clean tree rerun, Python format, lint and mypy, diff and links, verify build identity, evidence and independent acceptance. Hosted CI separate | PASS |

Use ordinary test functions with the fixed names above. Additional explicit
parameter combinations must be enumerated before running. CI uses the x64
release PG17 without-LFC regression matrix in the reusable local build
workflow. Run both files explicitly since the normal benchmark job targets
PG16. Use `poetry run ruff format --check .`, `poetry run ruff check .` and
`poetry run mypy .` from the project root.

### Measurement protocol

One clean main branch per run, shared_buffers 32 MiB, synchronous_commit on,
PG17 pgbench scale 1, simple update (-N -n), four clients, one thread, seed
42. Warm up 250 transactions per client then measure 2,500 per client.
Require all 10,000 successes and matching history growth. Use pgbench TPS
excluding connections, per-transaction log microseconds (nearest rank
P50/P95/P99), flush LSN delta bytes/commit and WAL bytes per second through
observed Pageserver catch-up. Record process-local received WAL payload
bytes and committed records on this isolated node. Check the same
timeline's last_record_lsn at both boundaries. Do not equate payload bytes
with physical WAL. Save raw transaction logs and metric outputs.

Run four serial pairs in AB, BA, AB, BA order on one idle machine. A is
the fixed and pre-phase binary with the new harness, B the integrated
candidate. Since only tests and docs change, use identical binary hashes
and separate runs. Report medians and ranges over runs. For TPS and
ingest rate compute 100 × (A − B) / A, for latencies and WAL bytes per
commit use 100 × (B − A) / A. Each must be ≤20%. Report raw ingest counts
as diagnostics with no directional preference. Cache tests check path
and data only. There is no claimed speedup.

## Review and evidence

An independent verifier approved design v1 before implementation on
2026-12-18. The review required route and snapshot evidence in the actual
statement, contiguous per-table coverage against independent expectations,
and exact selection in the dedicated gate. The performance comparison
measures repeatability of the same standard binaries.

### Environment

The local build used a clean source export at the revision in
[PLAN](PLAN.md), an unmodified PG17 checkout, and PG14, PG15 and PG16
header sources from cached archives named by the pinned commits. The
outer checkout reported uninitialized submodules. The PG17 repository,
gitlink, version table and installed version strings were checked
separately. The older archives supplied headers only. No patched
installation, build tree, data directory or timeline was reused.
The first offline build attempt stopped before the Rust build because
its dependency cache was incomplete. Restoring the Git dependencies
and rebuilding with the lockfile resolved it.

The [build recipe](../../../test_runner/README.md#ltap-baseline) used
Rust 1.88.0, GCC 12.3.1, release optimization, frame pointers, lld,
`CARGO_PROFILE_RELEASE_DEBUG=false` and the `testing` feature.
The host was openEuler 24.03 LTS on AArch64, 10 vCPUs and 14 GiB
cgroup memory. Tests ran as a non-root user in an isolated network,
PID and mount namespace with private Unix sockets. Python 3.11.6,
Poetry 2.1.4, pytest 7.4.4, Ruff 0.11.2 and mypy 1.13.0 were used.
The accepted test delta was copied onto a separate clean Git checkout.

### Checks before integration

* The two implementers ran focused lint and type checks, collected the
  PG17 cases and exercised negative controls. An independent reviewer
  reproduced the five-item collection, the detection case and negative
  controls including wrong versions, skipped cases, malformed pgbench
  samples and torn reads.
* In a separate clean build, `BUILD_TYPE=release LANG=C LC_ALL=C make -s -j3
  postgres-check-v17` exited 0 with 222/222 core tests passing.
  A separate vanilla PG17 run verified the log parser against 10,000
  transactions and rejected truncated, duplicated, failed and incorrect
  summary records. Its throughput is excluded from the Neon comparison.
* The existing `test_hot_standby[release-pg17]` smoke test was interrupted
  at endpoint startup on the first attempt. With local HTTP traffic
  bypassing the host proxy and an init process reaping children in the
  namespace, the same test passed (1/1). Only the completed run counts.
* The baseline passed Ruff and mypy (268 files formatted, 276 typed).
  The candidate passed the three repository-wide Python commands above
  (272 formatted, 280 typed, exit 0 for each).
* Workflow inspection and YAML matrix expansion found exactly one dedicated
  x64 release PG17 without-LFC step per eligible ordinary PR or main build.
  Changes limited to the fixture, either test, runner, Makefile or reusable
  workflow all reach the local-build matrix without a path filter. The
  regression step supplies the release artifacts and Python dependencies.
  Its dedicated successor runs without reruns. Failure propagates through
  `build-and-test-locally` to `conclusion`. This is a local verification of
  selection and configuration. Hosted CI has not run.

### Standby snapshot counterexample

The first full run failed C at its initial replay barrier (4/5 passed).
A diagnostic rerun showed primary insert 0/154E580, flush 0/154E000 and
unpaused replay 0/154C530. A byte flush can end inside a WAL record.
Wait instead for a committed transactional message beyond the flush
position, retaining the 20 s bound. This marker is outside the TP run.

The second run failed C after the barrier (4/5 passed). Two independent
diagnostic runs reproduced the following on the fresh hot standby.

1. Use the hot key and two duplicate events from the interleaving case.
   In a read-only RC transaction open a cursor, fetch one row and issue
   the same cross join with a materialized one-row
   `SELECT pg_export_snapshot()` CTE. Keep the exporter open.
2. Import that token on this same standby with `BEGIN ISOLATION LEVEL
   REPEATABLE READ READ ONLY` followed by `SET TRANSACTION SNAPSHOT` as
   the first operation. The early import returns the original hot row.
3. After the 32 primary commits and replay barrier, repeat the import
   in a new transaction. The second import returned the new hot row
   (xmin 775) and 34 joined rows. The original cursor still returned two
   in total. Both imports reported `744:1024:` from `pg_current_snapshot()`.
   The export file contained xmin 744, xmax 1024, xcnt 0, sof 1, rec 1
   and no subxip list. Startup reported 281 restored running transactions
   (see the standby log excerpt in `logs/diag2-recovery`).

PG17 `procarray.c:GetSnapshotData` stores recovery XIDs in subxip.
At the pinned revision `snapmgr.c:ExportSnapshot` omits that list on
overflow, `ImportSnapshot` then sets subxcnt to zero, but
`XidInMVCCSnapshot` needs the list during recovery. This result limits
the validity of transferred snapshots. No kernel fix is claimed.

### Matrix revision 2

Retain the complete v1 matrix except for the invalid transfer in Q/C.
Use two independently executed tagged branches in one read-only RC
statement plus independent expected rows. For C, fetch the first branch
before writes and the second after verified replay in the same cursor.
Assert the branch order and a replay observation in the second branch
at or beyond the post-write barrier. Require old rows throughout the
cursor, and 34 correct rows in the next RC statement. Reject substitution
of the new rows into the old comparison. Keep the other cases, thresholds,
gate and performance method unchanged. Rerun all five tests.

The independent reviewer checked both failures, the diagnostic outputs
and PG17 snapshot code and approved revision 2 before implementation.
The new read test must prove execution order inside the cursor. The
pure TP test retains its original measurement interval without markers.

## Integration results

Run `./scripts/ltap_baseline.py` from the repository root using the
[build instructions](../../../test_runner/README.md#ltap-baseline).
Each successful directory below includes the exact five `release-pg17`
node IDs in `collection.txt` and `results.xml`. No skips, retries,
failures or errors occurred in these runs. Exit codes were zero.

| Evidence directory | Driver | Selection and result |
| --- | --- | --- |
| `gate3` | Integration, revision 2, tokio-epoll-uring | 5/5 in 21.60 s |
| `independent` | Verifier, fresh fixtures, tokio-epoll-uring | 5/5 in 21.10 s |
| `gate4` | Fresh checkout with the full executable and CI changes before final evidence updates, default IO selection | 5/5 in 20.58 s |

The control `PYTEST_ADDOPTS="-k 'not test_ltap_tp'" ./scripts/ltap_baseline.py`
selected 4/5 and exited 1 before execution as required. The two failed
development runs (`gate1`, `gate2`) and this negative control are excluded
from passing results. All full-suite TP runs are outside the serial pairs.

### Read controls

In `gate3`, `plans.json` recorded these root plan counters. Each pair
measures Compute shared buffers only. The separate RC result checks
validated each branch against the independently generated data. The
primary returned identical aggregate rows and failed the route check.

| Query | Rows | Cold reads | Cold hits | Warm reads | Warm hits |
| --- | --- | --- | --- | --- | --- |
| Aggregate | 32 | 45 | 0 | 0 | 45 |
| Join | 8192 | 46 | 0 | 0 | 46 |
| Sort | 8192 | 48 | 0 | 0 | 45 |
| Window | 8192 | 45 | 0 | 0 | 45 |

The paired cursor sampled `0/154E5F8` before the writes, then `0/1550088`
after the `0/1550058` marker. Both branches and the separate cursor saw
two old rows. The next RC statement saw all 34 rows. Substitution of
the new rows failed the original comparison. The DDL wait identified
the expected blocker and the replica returned the default on all rows.

The three paused-replay commits affected A and B, A, then A and B.
Both tables still showed version zero before resume. The first complete
results covered all five samples. The following values in milliseconds
come from `gate3`'s `visibility.json` and include the deliberate pause.

| Table | Samples | Covering version | P50 | P95 | P99 | Max | Pending | Breaches | Unavailable intervals |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| A | 3 | 3 | 15.471042 | 15.841000 | 15.841000 | 15.841000 | 0 | 0 | 0 |
| B | 2 | 2 | 15.080458 | 15.904708 | 15.904708 | 15.904708 | 0 | 0 | 0 |

These samples test a PG reader. They do not measure an external engine.
Deterministic inputs also rejected missing, extra, reordered, torn,
stale and regressing results, counted an outstanding overdue commit,
accepted exactly 30 s and rejected 30 s plus 1 ns.

### Pure TP results

The fixed and pre-phase baselines coincide. A added just the TP test
to that checkout. B ran the same test in the integrated checkout.
Both selected only the performance file, with identical test sources
and binaries across all eight runs. Revision 2 affects a separate
regression module that the comparison never imports. Each run used a
fresh tenant and returned exactly one passing JUnit case. The 80,000
timed transactions exclude 8,000 warmups. Ingest uses decimal MB/s.

| Run | TPS | P50 µs | P95 µs | P99 µs | WAL B/tx | Ingest MB/s | Payload B | Records |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| A1 | 5076.2117 | 749 | 982 | 1164 | 382.948 | 1.9354 | 2574862 | 40978 |
| B1 | 5101.6244 | 751 | 962 | 1104 | 382.8104 | 1.9453 | 2611047 | 40952 |
| B2 | 5107.7219 | 745 | 967 | 1178 | 382.9616 | 1.9462 | 2575544 | 40979 |
| A2 | 5134.4217 | 747 | 938 | 1037 | 383.064 | 1.9591 | 2589681 | 40995 |
| A3 | 5108.9692 | 750 | 947 | 1095 | 382.7544 | 1.948 | 2599286 | 40943 |
| B3 | 5181.2961 | 743 | 936 | 1082 | 382.9816 | 1.9757 | 2571840 | 40982 |
| B4 | 4999.4526 | 749 | 942 | 1127 | 383.1328 | 1.9074 | 2582648 | 41007 |
| A4 | 5108.4342 | 750 | 954 | 1068 | 383.0312 | 1.9482 | 2592259 | 40990 |

| Metric | A median [min, max] | B median [min, max] | Degradation |
| --- | --- | --- | --- |
| TPS | 5108.7017 [5076.2117, 5134.4217] | 5104.6731 [4999.4526, 5181.2961] | +0.0789% |
| P50 µs | 749.5000 [747.0000, 750.0000] | 747.0000 [743.0000, 751.0000] | -0.3336% |
| P95 µs | 950.5000 [938.0000, 982.0000] | 952.0000 [936.0000, 967.0000] | +0.1578% |
| P99 µs | 1081.5000 [1037.0000, 1164.0000] | 1115.5000 [1082.0000, 1178.0000] | +3.1438% |
| WAL B/tx | 382.9896 [382.7544, 383.0640] | 382.9716 [382.8104, 383.1328] | -0.0047% |
| Ingest MB/s | 1.9481 [1.9354, 1.9591] | 1.9458 [1.9074, 1.9757] | +0.1188% |
| Payload B | 2590970.0000 [2574862.0000, 2599286.0000] | 2579096.0000 [2571840.0000, 2611047.0000] | Δ -0.4583% |
| Records | 40984.0000 [40943.0000, 40995.0000] | 40980.5000 [40952.0000, 41007.0000] | Δ -0.0085% |

All six comparable metrics met the 20% limit against both baselines.
The largest movement was P99 at +3.1438%. The ranges overlap on all
metrics. The shared executables and workload control for code changes.
The residual run-to-run variation includes execution and scheduling
time. The observed ingest rate also includes client startup and catch-up
polling. WAL volume per commit varied by less than one byte across all
runs. Received payload and record counts are process counters sampled
around the workload. Their signed changes are diagnostic. These runs
establish repeatability only. No specific cause for the tail variation
was isolated.

To reproduce, use the [TP-only command](../../../test_runner/performance/README.md#ltap-baseline)
once per label in the order above, with fresh output directories and
`--junitxml="$out/report.xml"` added to pytest. For each run verify
`txn.*` has sequences 1 through 2,500 for each of four clients, match
the pgbench summary, check both LSN pairs and counter deltas in
`tp.json`, then apply the [measurement protocol](#measurement-protocol).
The separate evidence archive includes those files under `pairs/<label>`,
the full-run artifacts above and console output under `logs/`. It also
includes a standalone cross-check, `python3 recalc.py pairs`, using the
Python standard library. Recalculation from the raw results reproduced
the tables. The normal test entry needs no files from this archive.

## Independent acceptance and limits

On 2026-12-18 two independent agent reviews accepted B, Q, C, V, N,
G and I for revision 2 on the 14-file delta from the recorded baseline.
The first reviewer ran the five cases and repository-wide Python checks,
recomputed the eight TP runs and checked the build hashes, core report,
CI paths and integrated changes. The second reviewed the original reports,
replayed validator and JUnit counterexamples and independently verified
the comparison, source revisions, build hashes and configuration without
starting another database. Both reviewed the failed runs and replacement
snapshot check. Only the task status and evidence records changed after
the last clean checkout run.

The archive identifies the build and tests in `logs/identity`,
`logs/binaries.sha256` and `logs/source.sha256`. Check `logs/pgcore`,
`logs/lint-v2`, `logs/workflow` and `logs/negative` for the core, Python,
workflow selection and deliberate deselection results. The patch applied
to the clean baseline with whitespace checks and all 31 changed internal
links and anchors resolved.

No phase-one blocker remains. Hosted CI, full repository integration
and human approval are outstanding. The local results do not qualify
a production deployment, primary freshness, actual SQL acceleration
or external-reader visibility and SI. The standby import issue remains
open. A future path that transfers snapshots needs separate review and
a regression for the observed overflow case before relying on it.
