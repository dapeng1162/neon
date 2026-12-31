# Storage acceptance

PG17 testing release, serial via scripts/ltap_phase4.py --suite physical,
including exact collection and JUnit. New regressions in test_ltap_direct,
test_ltap_codec and test_ltap_catalog. Reject missing or skipped cases.

| ID | Required evidence and counterexample | Status |
| --- | --- | --- |
| S1 | Compare summaries, layer evidence and WAL coverage and cost. Both PS owners, Nblocks, CLOG, batched pages, physical vs commit-only/abort, Static at X and hand bags, cut/lease/history gaps, truncate, rewrite, replacement and branch rejection | PASS |
| S2 | Keyless duplicates across partition and shard boundaries, repeated hot updates, empty group, actual parallel work, atomic image and pending, incremental Arrow reuse, no new compute. Record WAL rereads, group bytes, object calls, backlog and TP P99 | PASS |
| S3 | Physical columns and opaque overflow, corruption, missing/duplicate, version and identity rejection, byte exact heap, native SQL, index plan, update, restart and named PITR on independent reconstruction | PASS |
| S4 | Discovery, identity, DDL, branch/PITR boundaries, small direct read, GRANT/REVOKE, long pins during concurrent publication and GC, expiry and release, crash, retry and fenced stale writer | PASS |
| S5 | Real multitable int and text report and independent query from same cut, PG oracle, engine hits, native fallback, revoke, actual cancellation and memory failure without partial delivery | PASS |
| I | All above, CI trigger path and missing-case control, Python checks, designated remote host, independent review | PASS for split and on-host runs |

## Measurement protocol

Use identical release server paths (verify source equivalence for 5165b52
and de8b218), one isolated machine and no simultaneous tests. Compare
worker disabled and enabled, rotate order over three pairs. Use one
synchronous primary client updating a separate single-row table for 10 s
after 2 s warmup per cell. Issue a hot update and refresh on another
connection once per second in enabled cells, same writes in controls.
Require complete samples, record per-cell counts and nearest-rank P99
and compare median TPS and median P99, maximum regression 20% each.
Report worker costs separately. No throughput claim for unsupported
production paths.

## Review and evidence

The independent v1 design review approved isolated tests. It required
old and new cuts around an interleaved transfer, a fresh fence on every
live request, a second check under the real role, historical branching,
a common physical codec and explicit cost denominators.

### Local integration on 2026-12-30

The evidence bundle is named `ltap-storage`. See `code.sha256` for the
ten candidate Python files and the [plan](PLAN.md) for the worktree
base. Local ARM64 testing release d5154438, PG17.5 1e01fce, Python 3.11,
std-fs, LFC disabled. Compare d5154438 to de8b218 for server source
and build identity. The only changes from 5165b52 in the server paths
are documentation and an independent testing binary in the Safekeeper
package and its manifest. The three versions use identical server paths
for TP. Reuse the disabled arm for both baselines. The enabled arm adds
the external worker and catalog.

Run the [documented commands](../../../test_runner/README.md#ltap-phase-four)
in isolation. The standard installation must include ltap_wal.
`physical1` passed 15/15 before final authorization checks. The
`physical2` direct executable rerun passed 15/15 in 119.86 s, exit 0.
Both bundles include collection.txt, log and results.xml. No skips.
The named storage cases below run alongside the eight existing checks.

* S1 and S2, test_ltap_direct and test_ltap_direct_failures. The first
  two-owner read fetched 24 pages with batches up to four and four
  conversion threads. A two-page uncommitted transfer generated 1600 B
  across four WAL scans, including 1200 B reread. At commit the scanner
  saw zero physically modified pages, reread both pending pages and
  matched Static PG. WAL traffic was 832 B including 624 B reread.
  Both point-in-time LSM enumerations took 24 requests and visited
  24 layers and 2052 reconstruction records, with identical page bytes.
  These costs describe the fixture. The enumeration has no independent
  proof of visibility. Abort, duplicate rows, hot coalescing, an empty
  range, truncate and regrow, rewritten and replaced files, RLS, missing
  inventory, bad WAL boundary, expired lease and beyond-EOF inputs
  were also exercised.
* S1 and S3, test_ltap_summaries and test_ltap_codec. The write and
  commit-only intervals covered 15 and zero heap blocks, with WAL sizes
  107720 and 248 B and summary sizes 88 and 32 B. Visibility went from
  0 to 100 rows. Ten 8192 B blocks became 49324 B of physical Parquet.
  Both clones matched the original bytes. The executed index scan,
  update and restart passed. Replay stopped at 0/153C280 before
  0/153C300. Earlier probes exposed pruning before observation and
  pg_ctl reporting readiness in standby. Capture versions within the
  writing transaction and wait for promotion with an explicit deadline.
* S4 and S5, test_ltap_catalog, test_ltap_branch and test_ltap_consumers.
  Tested process exit before and after SQLite commit, stale epoch and
  parent, exact and conflicting retries, independent maintenance during
  a pin, expiry and collection. An initial assertion incorrectly assumed
  two dead objects. The identical peer still references the old Arrow
  batch. Verify the exact one-object set difference and survivor.
  A historical child rejected parent state, rebuilt and diverged.
  Real-role denial and in-flight revocation, RLS, report and analysis
  equality including duplicates and non-ASCII text, system-column PG
  fallback, engine interrupt and out-of-memory failure all passed.
  Review led to checking the root OIDs under locks and explicit binary
  text order. These are path hits, without a query speedup claim.

### TP results

The initial threaded drivers failed the latency gate. Keep these runs
as failures. The second also measured the post-publication gap.
In tp1 the fraction over 1 ms in the estimated first 100 ms of each enabled second
was 5.97%, 4.38% and 3.30%, versus 0.36%, 1.42% and 1.09% in the balance
of those seconds. This estimate accumulates rounded client latencies,
excluding loop overhead, and suggests spikes near refresh. Sharing
the interpreter was a possible confounder. After independent review,
tp3 moved the client into a separate process in both arms, with readiness
before warmup. Server, workload, sample duration, aggregation and 20%
limits stayed fixed. The experiment does not isolate all sources of jitter.

| Run | Off TPS | On TPS | Change | Off P99 µs | On P99 µs | Change |
| --- | --- | --- | --- | --- | --- | --- |
| tp1 | 1888.3 | 1799.2 | -4.72% | 758 | 1105 | +45.78% |
| tp2 | 1887.9 | 1772.7 | -6.10% | 802 | 1114 | +38.90% |
| tp3 | 1859.2 | 1864.1 | +0.26% | 791 | 936 | +18.33% |

| tp3 pair | Order | Off TPS | On TPS | Off P99 µs | On P99 µs |
| --- | --- | --- | --- | --- | --- |
| 1 | off, on | 1859.2 | 1864.3 | 791 | 936 |
| 2 | on, off | 1855.8 | 1797.6 | 849 | 1017 |
| 3 | off, on | 1922.7 | 1864.1 | 662 | 890 |

Recompute each cell from its storage-tp.json samples_us array by dividing
the count by ten and taking sorted rank ceil(0.99 × count), one-based.
Use the median of each column and (on / off − 1) × 100. The approved
protocol gates medians. Pair three exceeded 20% for P99 individually.
The final run passed 1/1 with 111637 transactions and 30 successful
refreshes. P99 was close to the limit. This is a small, separate-table
control, with no sustained-write or production conclusion.

For tp3 the minimum, median and maximum WAL bytes were
877696 / 1043968 / 2220032, including 658272 / 782976 / 1665024 reread.
Each refresh replaced one page and inserted two objects of combined
size 4994 / 5088 / 5168 B, median 0.621 times 8192 B. This excludes
SQLite, manifests, control traffic and reads of the complete parent.
Conversion intervals including WAL and page reads were
26486 / 41561.5 / 96043 µs. Flush distance was 7688 / 10996 / 27112 B
after conversion and 23808 / 27724 / 47440 B after publication.
It includes unrelated TP WAL. No cloud object request cost was measured.

### Remote service integration

The designated x86-64 host ran the public Neon fa504217 testing build
(release profile with opt-level 1) and matching PG17.5. Its production
service sources match the local paths. The private scanner, codec,
SQLite catalog, Arrow and DuckDB stayed local. Only test requests and
synthetic data crossed the SSH connection. This deployment exercises
remote services, with separate evidence from the local JUnit suite.
This initial split run kept repository sources local. The subsequent
[on-host integration](../ltap-consistency/VERIFICATION.md#on-host-integration-on-2026-12-30)
ran all 15 physical cases, including the seven storage regressions,
alongside the wrap and incremental suites after authorized transfer.

* The first attempt rejected two shards on one node. After assigning
  distinct owners, remote2.log shows a 24-page two-owner bootstrap and
  matching 1024-row report and detail results. crosscheck.log shows
  both owners participating in a transaction. At 0/42F9B90 both old
  values remained visible. At 0/4329E88 zero modified pages and two
  pending pages produced both new values. static.log independently
  verifies both checkpoints, values and counts on remote Static PG.
* catalog.log, consumers.log and failures.log record successful calls
  to the corresponding regression bodies using remote test databases.
  A branch from 0/42F9B90 rejected the parent image and returned both
  earlier values, then accepted an independent update. See branch.log.
* summaries.log reproduced the local summary counts and sizes. A
  separate synthetic 81920 B main fork from a stopped remote PG was
  encoded locally into 50836 B, reconstructed and compared byte for
  byte remotely. The remote SQL digest of 400 rows, index scan,
  update, restart and replay at 0/1541A80 before 0/1541B40 passed.
  See rebuild.log and remote-recovery.log.

### Checks and independent acceptance

Root Poetry Ruff format and lint passed. Root mypy stopped on duplicate
csn_horizon modules under ignored scratch trees. The isolated candidate
passed mypy over 360 files. The driver executable mode was restored
following review. PR selection in build_and_test.yml includes the local
build workflow independently of implementation, test or driver paths.
Its unfiltered x64 PG17 release job without LFC or sanitizers installs
the optional wheels and runs physical. The isolated TP gate is manual.
CI routing was inspected statically. Hosted CI has not run.

The independent verifier checked collection and JUnit, repeated
111 negative controls including per-case omissions and bad outcomes,
validated physical round trips and SQLite integrity, compared DuckDB
against independent row sets and recomputed the TP results. These
checks do not replace human PR review. Final review accepted S1–S5
and remote service integration within v1. See shutdown.log for the
stopped remote services. The separate dependency download also exited
successfully.

## Resident service

Run the publication and handoff tests with the [service instructions](../../../test_runner/regress/ltap-service.md).

Run off/SQLite/service, SQLite/service/off and service/off/SQLite serially. Each ten-second cell follows two seconds of client warmup. Require all ten ticks to finish within their one-second budgets. Compare median TPS and median per-cell nearest-rank P99 with each control. Fail for a regression over 20% on either metric.

## Review fixes

Check pin handoff during collection, catalog and publisher disconnects, and S3 lock boundaries.
