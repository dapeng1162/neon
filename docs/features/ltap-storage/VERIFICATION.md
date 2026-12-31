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

PG17 testing release with persistent SeaweedFS S3 and a disposable PG catalog.
Check exact collection, JUnit and exit status through phase four. Preserve
the old physical suite. Run the new functional suite in the same PG17 CI job.
Multi-host and performance runs are separate acceptance gates.

| ID | Required observations and counterexamples | Status |
| --- | --- | --- |
| B1 | One streamed interval vs four identical legacy intervals, matching deltas and pending, commit-only, abort, truncate, invalid batch | LOCAL PASS |
| B2 | Repeated publication by one service, persistent PUT/GET/LIST/DELETE, failed publication, stale writer and takeover, process restart, remote reader survives collection until release, expiry, corruption, retry | LOCAL PASS, SITE BLOCKED |
| B3 | Strip main files at X, reject corruption and missing inventory, import rebuilt native backup, compare SQL at X after later source writes, update and restart | LOCAL PASS |
| B4 | Real replica statement under login role and same-snapshot PG oracle, concurrent change, lag, revoke, RLS, AP-2 equivalence, input/result/IPC limits and live cancellation, retry | LOCAL PASS |
| B5 | Exact new and affected suites remotely, CI selection and omission checks, root checks, independent review, serial measurements | LOCAL PERFORMANCE PASS, REMOTE BLOCKED |

For TP keep the earlier measurement protocol with three rotating triples
(off, existing four-scan SQLite, resident S3), ten hot refreshes per enabled
cell, separate client, 2 s warmup and 10 s sampled. Compare median TPS and
nearest-rank P99 against both controls, 20% maximum regression for each.
Log request counts, GC, backlog and scan bytes. For SQL use the identical
unmodified native replica path for both references. Compare the same ordered
grouped join on duplicate keys, one worker, one warmup and three alternating
pairs on the same host. Gate each comparable median latency at 20%. Report
speedup only for a faster complete SQL path. Separate setup including locks,
fresh publication and replay from repeated statements in the pinned snapshot.

Independent design review approved v1 with these requirements.

* Reject empty, oversized, duplicate and mixed batches before connecting.
  Validate all source fields, port, anchors, bounds and marker.
* Reacquire the catalog lock and rebuild the live set after manifest GC
  commits. Exercise an actual second host holding a pin and reading S3,
  and a fenced old publisher after takeover. Only an identical cut may retry.
* Bind native remainder, all four files, generation, digests and X.
* Wait on a separate monitor before creating the replica snapshot. Retain
  both primary locks through access checks. Bind the single-use request
  to the authorized backend and reject other callers. Check pin cleanup.
* Use 2,000 identical join keys on each side (4 million matches), one
  client and one thread. Include IPC and full result consumption. Time
  first use including setup separately from repeated SQL. No AP-2 detail
  result in the SQL performance comparison.

### Local service evidence on 2026-12-30

Use the [service instructions](../../../test_runner/regress/ltap-service.md)
and the same ARM64 testing server builds as the earlier local integration.
PG17.5, std-fs, LFC off, synchronous commits, Safekeeper fsync enabled.
Use PG17 for the independent catalog and SeaweedFS 4.07 on loopback.
The release testing scanner uses opt-level 1, debug 0, the locked workspace
and the same toolchain for both builds. SHA-256 for the de8b218 control
is `44c7f2a701d5953301e177bc65c296abf5e2e1df7294e00ff461fcc008fc9939`
and for the batch binary
`2b5208f2a7d92b3855a0f52cc4d9e27ad766547175b94bd91e98e802b14bd717`.
The bounds evidence bundle contains collection.txt and results.xml.
Check the exact case names, JUnit results and successful process exit.
The initial 32-file manifest digest before connection changes is
`45085e11d7e79f36100fe0ee073017a03cdc4430867de686c766f767936a11e0`.

* B1. Five cuts took five batch streams and twenty single-heap controls
  in the Safekeeper log. The deltas matched, including commit-only and
  rollback revisits of two and one pending pages respectively. The next
  stream rejected truncation. Invalid batches never opened a stream.
* B2. The initial service regression recorded 122 GET including LIST, 15 PUT
  and 3 DELETE through its instrumented client. Two failed-publication
  objects and one superseded physical group became unreachable. The
  initial visible batch was shared. Counting it as dead would be wrong.
  Tested process kill, catalog restart, explicit epoch takeover, expiry,
  stale parent, conflicting retry, corruption and GC during disconnect.
* B3. At 0/1568040 the predecessor was 0/1567FF8. A separate decoder
  checked exactly one record. After later writes on the source, exclude
  all four heap main files from the remainder, discard the native input,
  rebuild from Parquet and import a new tenant and timeline. Both table
  comparisons, independent update and compute restart passed. Wrong cut,
  wrong registration, missing and corrupt groups failed before import.
* B4. A replica login ran the report with a same-snapshot PG oracle
  and independent analysis on the same pin. Covered newer replay,
  paused replay, lost primary locks, revoke, RLS, Arrow, result and
  framed IPC limits, live cancellation, cleanup and retry.

Three earlier service runs each failed two cases. In service1, losing
the PG lock during LIST allowed GC to delete a successor's object.
The corrected ordering passed the disconnect case in service2. In both
runs historical import without a predecessor refused writable startup.
See [fullbackup](../../../pageserver/src/basebackup.rs#L125) and
[import](../../../pageserver/src/import_datadir.rs#L613). The two
signal checks and explicit WAL predecessor passed in service3. In
service2 and service3 a newly created bucket could answer HEAD before a
volume accepted writes. The service fixture now verifies a dedicated
PUT, GET and DELETE before starting the worker. Measured requests have
no added retry. The subsequent service suite passed all four cases.

### Split-host scope on 2026-12-30

The initial site1 run used a separate machine for PG and persistent S3.
The driver passed 1/1 in 34.217 s (ltap-bu43bbmo). Both commands exited
successfully. The peer claimed epoch 2 and verified all eight references
at cut 22290632 while the head was 22291248. The stale publisher was
fenced and its replacement held epoch 3. The driver counted 34 GET
including LIST, eight PUT and one DELETE. Both converters ran on the
driver host. This run preceded the GC ordering fix, batch predecessor
and peer HTTP 404 assertion. The earlier on-host 26-case result also
predates this change. Neither run qualifies the final candidate remotely.

### First performance comparison and revision

Service-tp (ltap-ntjg3gut) failed the 20% gate with exit 1. All nine
cells completed. The following values are TPS and nearest-rank P99 in
microseconds from service-tp.json, in execution order within each arm.

| Arm | First | Second | Third | Median |
| --- | --- | --- | --- | --- |
| Off | 1848.0 / 886 | 1875.8 / 796 | 1880.8 / 805 | 1875.8 / 805 |
| SQLite | 1856.3 / 944 | 1787.9 / 1196 | 1703.0 / 1355 | 1787.9 / 1196 |
| Service | 1821.8 / 980 | 1858.2 / 870 | 1679.1 / 1348 | 1821.8 / 980 |

Service throughput changed by −2.88% and +1.90% relative to off and
SQLite respectively. P99 changed by **+21.74%** and −18.06%. All 30
service updates together used 510 GET including LIST, 60 PUT and 57
DELETE. Median publication backlog was 53,436 bytes against 34,932 for
SQLite. Median duplicate WAL bytes fell from 765,132 to zero.

Using cumulative client latencies as approximate offsets, 2.02%, 1.99%
and 6.28% of service samples exceeded 1 ms in the first 150 ms of each
second, versus 0.76%, 0.46% and 2.32% in the remaining time. This
suggests pressure around refreshes. Loop overhead and other scheduling
effects limit precision. Each steady-state RPC opened twelve catalog
connections by code inspection, seven in the publisher and five in the
caller, plus two for collection. Reduce connection setup without
combining transactions. Hold the workload, thresholds and comparison
order fixed. The timing data cannot isolate connection setup as the
only cause of the tail.

Statement-perf (ltap-3nepk7cc) passed 1/1 in 41.647 s at cut 22704208.
Setup took 863,431 µs and first use including setup took 1,885,510 µs.
Ordered PG/service pairs took 364894/77770, 258747/73079 and 255289/76537 µs.
The warm medians were 258747/76537 µs, a 3.38× speedup. This measures
the four-million-match grouped query in an existing snapshot.

### Catalog connection reuse

The first revision (code.sha256 digest
`6f30a954c366745444065594c1913bf9aff0fbb93c559879f6e4b2b82419e18e`)
kept each catalog transaction independent and used one connection per
side of an RPC. In service-tp2 (ltap-hwwcnfum), all service ticks used
four catalog connections including GC. GET including LIST, PUT and
DELETE remained 510, 60 and 57. The median publication backlog was
48,736 bytes versus 34,616 for SQLite. The 20% gate still failed, exit 1.

| Arm | First | Second | Third | Median |
| --- | --- | --- | --- | --- |
| Off | 1852.1 / 714 | 1834.5 / 962 | 1834.8 / 808 | 1834.8 / 808 |
| SQLite | 1812.3 / 1090 | 1868.3 / 845 | 1852.7 / 897 | 1852.7 / 897 |
| Service | 1679.2 / 1612 | 1813.9 / 1003 | 1816.3 / 969 | 1813.9 / 1003 |

Throughput changed by −1.14% and −2.09%. P99 changed by **+24.13%**
and +11.82%. The first service cell was particularly slow. Avoiding
catalog backend startup alone did not resolve the tail. The publisher
still opened multiple primary sessions and created S3 clients on the
critical path of every refresh.

### Affected suites and repository checks

| Suite | Run | Cases | Seconds | Exit |
| --- | --- | --- | --- | --- |
| service before connection changes | ltap-ng2ufft1 | 4/4 | 164.546 | 0 |
| physical | ltap-l9mchw0p | 15/15 | 124.275 | 0 |
| restart | ltap-07hdy3rl | 2/2 | 118.394 | 0 |
| incremental | ltap-wdowi0j_ | 10/10 | 162.986 | 0 |

Use phase four for physical and service, phase three for restart and
incremental. Collection and JUnit agreed without skips or reruns.
The legacy suites do not exercise the resident connection changes.
The [PG17 x64 release job](../../../.github/workflows/_build-and-test-locally.yml#L574)
runs the service suite with testing and LFC off. Hosted CI was not run.
Independent negative controls included missing, skipped and failed cases.

* `cargo test --offline --locked --release -p safekeeper --features testing --bin ltap_wal`
  passed 4/4. Targeted rustfmt and Clippy with `--no-deps -- -D warnings`
  passed. No cargo-nextest was installed. Workspace format reported
  pre-existing differences in gcs_bucket.rs. The full Clippy script
  failed on 41 diagnostics in unchanged remote_storage code.
* Root Poetry Ruff format and lint passed. Root mypy stopped at duplicate
  csn_horizon modules in ignored test output. A clean source copy using
  the normal Poetry environment passed mypy on 372 files. An earlier
  run with the optional runtime PYTHONPATH exposed a no-any-return
  diagnostic in unchanged ltap_scale.py at line 178.

### Publisher connection reuse

The second revision has 32-file code.sha256 digest
`caa77a1ea7ab4e876790dc3a435ddda8c4eae0d01865bba1eac1be71e87cd2b2`.
It retains idle primary connections and one S3 client inside the serial
worker. Authentication, registration, WAL, lock, object digest, lease and
catalog checks remain on the request path.

Statement-perf2 passed 1/1 in 42.151 s, exit 0 (ltap-j7h_x14_).
The cut was 22695936. Setup was 850,772 µs and first use was
1,913,608 µs including setup. The native replica path is identical
for the fixed and stage baselines. On one backend with one pinned
snapshot the three PG/service pairs were 254552/76809, 252950/73668
and 252219/75113 µs. The medians were 252950/75113 µs, **3.37×**
or 70.30% lower warm latency against each reference. The join has
four million matches but returns only eight groups. These results
include IPC, validation and fetching all rows. They do not establish
a benefit for first use, a fresh snapshot per query or large outputs.

Service-tp3 (ltap-w6gg3mc9) failed with exit 1. GET including LIST,
PUT and DELETE stayed at 510, 60 and 57. Median service publication
backlog was 28,676 bytes, against 34,700 for SQLite.

| Arm | First | Second | Third | Median |
| --- | --- | --- | --- | --- |
| Off | 1894.7 / 688 | 1912.8 / 649 | 1922.4 / 670 | 1912.8 / 670 |
| SQLite | 1876.7 / 821 | 1878.6 / 800 | 1864.4 / 817 | 1876.7 / 817 |
| Service | 1902.6 / 833 | 1908.3 / 827 | 1899.4 / 842 | 1902.6 / 833 |

Throughput changed by −0.53% and +1.38%. P99 changed by **+24.33%**
and +1.96%. Absolute service P99 improved, but the off median also
fell. Timing alone cannot establish why. Each source validation created
fresh HTTP sessions on all owners, WAL members and the controller. Test
transport reuse alone while retaining validation and scheduler priority.

Service4 (ltap-ixuxocu0) passed 4/4 in 134.631 s, exit 0. Terminating
the catalog backend between transactions failed that session. The next
successful refresh opened two catalog connections. Three source PG
backends remained idle with no transaction or granted lock. Losing one
failed the request, preserved the head and drained the entire pool.
The next call used three new backends.

### Per-node HTTP sessions

The 32-file code.sha256 digest is
`725564ddc13a0a790d44e41356695be3c8a83779fd3442958b1f41d116b6de97`.
Service-tp4 (ltap-c_z1mplr) passed 1/1 in 151.822 s, exit 0. Use service-tp.json from the
[TP driver](../../../test_runner/performance/test_ltap_service_tp.py)
to recompute TPS as sample count divided by ten and P99 as the sorted
sample at one-based rank ceil(0.99 × count). All nine cells completed.

| Arm | First | Second | Third | Median |
| --- | --- | --- | --- | --- |
| Off | 1837.5 / 957 | 1907.9 / 658 | 1799.4 / 878 | 1837.5 / 878 |
| SQLite | 1878.4 / 827 | 1866.0 / 835 | 1864.1 / 833 | 1866.0 / 833 |
| Service | 1894.6 / 814 | 1886.7 / 821 | 1896.9 / 788 | 1894.6 / 814 |

Throughput changed by +3.11% and +1.53%. P99 changed by −7.29% and
−2.28%. All four comparisons met the threshold. Off P99 varied from
658 to 957 µs against 788 to 821 µs for service. The change in the
off median from 670 to 878 µs contributed substantially to the result.
The second service cell alone was 821 versus 658 µs for off (+24.77%).
The predeclared median gate passed. The data cannot attribute the entire
difference to HTTP reuse or guarantee a stable improvement.

All 30 service ticks hit one modified page and one scan, with zero
duplicate bytes. Median total WAL was 265,312 bytes against 1,041,632
for SQLite, including 781,224 duplicate bytes in that control. Median
conversion output was 5,087 bytes in each. The measured scan and conversion
interval took a median 61,005.5 µs against 58,262.5 µs. Median backlog
at conversion was 16,040 bytes against 16,548. After publication and
service collection the medians were 27,124 and 35,316 bytes, with ranges
18,520–88,104 and 24,600–57,048. These include unrelated WAL. Every
refresh completed within the one-second deadline.

There were four catalog connections per tick including collection, 60
PUT, 510 GET including LIST and 57 DELETE in total. GC removed all
30 old manifests and one or two objects per sweep. Every service tick
reused client instances, with 316 responses from each of the two
Pageservers, 128 from the Safekeeper and 384 from the controller in
total. This counts HTTP responses and client creation. The transport
may still reconnect sockets.

Statement-perf3 (ltap-ywbz86qd) passed 1/1 in 41.728 s, exit 0,
at cut 22704208. Setup took 887,441 µs. First use took 1,858,332 µs
including setup. Warm PG/service pairs in µs were 253391/75195,
254361/72825 and 253897/74393. The medians were 253897/74393,
a 3.41× speedup or 70.70% lower latency against both native references.
The same limits on interpretation apply as for statement-perf2.

Service5 (ltap-_jcxzme2) passed 4/4 in 130.693 s, exit 0. The
disconnect, session reuse and recovery checks exercised four opens
per node across the service regression, with 109 controller replies,
79 per Pageserver and 35 from the Safekeeper. The instrumented client
recorded 162 GET including LIST, 15 PUT and 3 DELETE. The new failed
RPC and verification reads are included. The historical cut and
predecessor matched the first service run.

Loopback3 (ltap-rukmwt1e) passed 1/1 in 10.051 s, exit 0. A local
diagnostic ran the site driver and routed the peer shell commands
to local bash in place of SSH. Both processes used real PG and S3.
The peer verified eight references at 22290632, released the pin and
observed HTTP 404 on the one collected key after head 22291248.
The driver counted 42 GET including LIST, eight PUT and one DELETE.
Both dedicated local servers stopped. Two earlier local diagnostic
launches failed before the test, first for a missing boto3 environment
and then for using its client as a context manager. Neither counts as
a test. This diagnostic cannot replace the two-host gate.

### Independent final review

Local functional and performance acceptance passed. The reviewer checked
the 32 source hashes, both scanner digests, exact collection, JUnit and
exit codes for 33/33 cases across physical, restart, incremental, service5,
service-tp4 and statement-perf3. They recomputed the 168,315 TP samples,
30 service updates and SQL medians. They also verified the separate
loopback diagnostic. Review included 24 negative selection and result
controls. This was a review of test evidence and implementation, without
an independent performance campaign or live remote rerun.
Repository-wide failures and outstanding remote integration preclude
a merge or production recommendation.

### Outstanding gates

This section records the December 30 state. The [replacement run](#replacement-host-on-2026-12-31)
supersedes the two-host status.

SSH to the designated machine timed out repeatedly after site1.
The final two-host run, on-host build, suite and performance reruns,
and confirmation of shutdown of the isolated remote PG and SeaweedFS
processes remain blocked. Recheck those services before reusing the
host. Use a fresh catalog database and dedicated bucket for the
[site gate](../../../test_runner/regress/ltap-service.md#two-host-gate).
Moving actual conversion to another machine is outside the tested
handoff. Keep native recovery and explicit activation. The experiment
does not qualify transparent routing, automatic failover or production.

## Review fixes

* H1. Reproduce the unpinned interval and exercise an interleaved
  successor and GC. Verify reader progress during object IO, safety
  of in-flight PUT, loss of catalog session, version isolation,
  bounded responses, dead workers, cleanup and lease expiry.
* H2. Fragment engine headers and errors, reject oversized and short
  frames, malformed text and unauthorized roles. Exercise cancellation
  under backpressure and reject reuse of failed reports.
* H3. Inject late errors into both tar operations, check absence of
  partial artifacts and native data, preserve existing files, then retry
  the same paths and complete a real import.
* H4. Run the exact service suite, site where available and the original
  performance protocol. Compare with native/off, SQLite and the pre-review
  service in alternating serial cells on the same host. Use the original
  20% median limits and separate cold setup observations. Review clean
  delivery inputs and CI selection. Preserve failures and blocked gates.

### Review reproduction on 2026-12-30

The pre-review service and candidate had 32-file source manifest digests
`725564ddc13a0a790d44e41356695be3c8a83779fd3442958b1f41d116b6de97`
and `f11c1c67dc447d589d9f423d00f9a58404f0cc756cd4bfc651e188b19f13d08f`.
Use the same local ARM64 PG17.5 testing build, release scanner and S3
server as the preceding comparisons. No server binaries changed.

With the new regression assertions on the earlier implementation, three
individual runs of scripts/pytest with -n 0 and --reruns 0 exited 1.
Each stopped at its first counterexample.

| Report | Observed failure |
| --- | --- |
| repair-red1 | FOR UPDATE NOWAIT from a second connection during PUT could not lock ltap_state |
| repair-red2 | The fragmented error expected err and received just a NUL byte |
| repair-red3 | Injecting an exception after copying left both native.tar and remainder.tar |

The repaired [phase four service suite](../../../test_runner/README.md#ltap-phase-four)
passed all four collected cases in 162.537 s, exit 0 (h-service,
ltap-i7icmn4n). Both the batch scanner and the following cases ran.

* H1. A second connection acquired the row during PUT, LIST and
  DELETE. The collector observed an in-flight upload and waited on the
  advisory lock. A successor advanced the head and collected between
  commit and reply handling. The transferred lease kept the original
  image readable. Also checked catalog version refusal, unpin error
  preservation, expiry, a killed worker, pipe cleanup and reply bounds.
* H2. Tested fragmented and incomplete frames, invalid UTF-8, embedded
  NUL, BYPASSRLS, backend cancellation at a full Unix listener queue,
  invalidated report reuse and independent analysis cancellation. The
  C function was also compiled outside the repository working directory.
* H3. Interrupted both tar copy paths after bytes were written. Checked
  cleanup and no replacement of existing files. Repeated the same paths,
  imported the result, compared both tables and wrote and restarted
  the new tenant.

The separate h-site diagnostic ran the v2 peer shell commands locally
against real PG and SeaweedFS, substituting local bash for SSH. It
passed 1/1 in 11.054 s, exit 0 (ltap-labpyj74). The peer
verified eight references at 22290632, released its lease and observed
HTTP 404 on the sole collected key under physical/v2 after head
22291248. Both local services stopped. This covers the peer logic
on one machine only.

### Review performance protocol

Reuse the prior controls and the pre-review implementation on the
same hardware. Keep the [original measurement protocol](#resident-service)
and serial execution. In an isolated copy of the TP driver, add
the pre-review publisher as a fourth arm. Import that revision of
ltap_service under a separate module name. Construct each publisher
and its Store from its own revision with a fresh catalog database and
registration. Keep the candidate driver, client, writes and assertions.
Use off/SQLite/service/prior, SQLite/prior/service/off and
service/off/prior/SQLite, retaining the original relative order of
the three other arms. Compare service medians to all three controls.

Run the unmodified statement-perf suite for three pairs of separate
clusters, alternating prior/new, new/prior and prior/new. Keep each
run's own native SQL check. Compare the medians of all nine warm
latencies per revision and report first use separately.

### Review checks and delivery boundary

Independent review checked the source manifest and the three original
failures against the final service collection, JUnit and process status.
Fourteen additional negative engine frame and publisher reply checks
passed. Root Ruff formatting and lint passed. The clean-source mypy
run passed on 372 files. The workspace run still sees two ignored copies
of csn_horizon. The earlier workspace Rust limitations remain recorded
above. No Rust or PostgreSQL source changed in the review repair.

The [PR matrix](../../../.github/workflows/build_and_test.yml#L225)
includes the local build job. Its testing flags enable ltap_wal,
the binary installation enumerates Cargo binary targets, the PG
artifact carries pg_install and the build image includes build-essential.
The service cases run in the existing PG17 x64 release qualification
step without LFC. This is a static path check. Neither a hosted job
nor a remote build was executed for this revision.

### Review SQL results

All six one-case reports had exact collection, no skips and exit 0.
All readings below are microseconds at cut 22704208, in execution order.
Each warm pair gives PG and the explicit report, regardless of which
executed first.

| Run | Setup | First use | Warm 1 | Warm 2 | Warm 3 |
| --- | ---: | ---: | --- | --- | --- |
| h-oldsql1 | 1165665 | 3934367 | 265801 / 202127 | 267724 / 130375 | 257523 / 90297 |
| h-newsql1 | 748599 | 1676958 | 251893 / 73140 | 251192 / 71793 | 255897 / 73864 |
| h-newsql2 | 959638 | 2031484 | 258442 / 82153 | 260585 / 78934 | 256534 / 84619 |
| h-oldsql2 | 921148 | 1920626 | 258208 / 78802 | 258402 / 79022 | 258580 / 89099 |
| h-oldsql3 | 877582 | 2188304 | 252493 / 76470 | 254669 / 70483 | 252558 / 74012 |
| h-newsql3 | 927550 | 2893150 | 256466 / 140255 | 260294 / 122611 | 258003 / 109308 |

Median warm latency changed from 79,022 to 82,153 µs (+3.96%) against
the prior service. The new native control was 256,534 µs (3.12× warm
speedup). Median setup changed from 921,148 to 927,550 µs (+0.70%),
first use from 2,188,304 to 2,031,484 µs (−7.17%). The slowest sets
were the first prior run and the last candidate run. Both also had
longer first-use times. The timings do not isolate the cause of this
variation. No samples were discarded.

### Review TP results

The first comparison h-tp (ltap-vpe_drn4, exit 1) failed the one-second
refresh deadline during tick 1 of cell 11, the pre-review service.
The assertion ran 93.4 ms late. The second WAL stream started at
09:07:50.608506 UTC and finished at 09:07:50.610642. The available
logs do not isolate which subsequent operation accounted for the
delay. The new publisher completed its three cells. The incomplete
run cannot qualify the comparison. Retain these ten completed cells
in execution order (TPS / nearest-rank P99 in microseconds).

| Round | First | Second | Third | Fourth |
| --- | --- | --- | --- | --- |
| 1 | Off 1648.3 / 1135 | SQLite 1738.0 / 2380 | Service 1917.4 / 783 | Prior 1670.7 / 1564 |
| 2 | SQLite 1427.3 / 1665 | Prior 1468.8 / 1996 | Service 1488.3 / 2045 | Off 1420.3 / 2210 |
| 3 | Service 1631.2 / 1152 | Off 1544.6 / 1365 | Prior interrupted | SQLite not run |

Repeat the entire comparison on fresh clusters with identical code,
rotation, deadline and limits. Keep the runs separate.

The repeat h-tp2 (ltap-nzkftddl, exit 1) also missed a deadline
in cell 11. The pre-review service finished tick 5 about 119.4 ms
late. Neither run completed all control cells.

| Round | First | Second | Third | Fourth |
| --- | --- | --- | --- | --- |
| 1 | Off 1671.8 / 846 | SQLite 1578.6 / 1327 | Service 1642.3 / 1042 | Prior 1653.7 / 1301 |
| 2 | SQLite 1791.8 / 1143 | Prior 1864.3 / 905 | Service 1780.0 / 1006 | Off 1912.4 / 702 |
| 3 | Service 1550.9 / 1484 | Off 1677.5 / 842 | Prior interrupted | SQLite not run |

Off and service each have three complete cells in h-tp2. TPS medians
were 1677.5 and 1642.3 (−2.10%). The P99 medians of 842 and 1042 µs
show a **23.75% regression**. Do not use either incomplete comparison
to qualify the build.

### Reads under a committed lease

The preceding revision still acquired the state row three times per
download, once for each pin check and again for the manifest. That
adds six FOR UPDATE transactions across the parent and output reads
of an incremental refresh. A concurrent state update can stall even
a reader already protected by a committed pin. Test one change to
the catalog read path, leaving the other controls and gates unchanged.

Read the source, version, pin and immutable manifest in one statement
and validate the pin again in a new snapshot after all downloads.
Pin creation, handoff, deletion and GC keep their existing locks.
See the [catalog protocol](../../../test_runner/regress/ltap-service.md).
The new 32-file source manifest digest is
`4808d8866183be37c74e943d0f3ea5bc801ba0c42dc66b029b1f57f82b2d93de`.

With only the new test applied to the preceding revision, r-red
failed 1/1 in 56.24 s, exit 1. The second connection timed out at
session.check(held) trying to lock a tuple of ltap_state. The new
test also sets the pin expiry in another transaction after the
first GET and requires the post-download check to fail.

The revised r-tp (ltap-99ftdhy4) passed 1/1 in 202.883 s, exit 0.
Recomputing from 204,564 samples gives the following TPS / P99 µs.

| Arm | First | Second | Third | Median |
| --- | --- | --- | --- | --- |
| Off | 1666.3 / 987 | 1885.4 / 808 | 1747.6 / 1055 | 1747.6 / 987 |
| SQLite | 1634.9 / 1045 | 1527.8 / 1353 | 1478.4 / 1772 | 1527.8 / 1353 |
| Prior | 1658.5 / 1027 | 1850.5 / 776 | 1622.8 / 1060 | 1658.5 / 1027 |
| Service | 1648.1 / 1068 | 1870.3 / 1156 | 1865.8 / 945 | 1865.8 / 1068 |

Relative to off, SQLite and the pre-review service respectively, TPS
changed by +6.76%, +22.12% and +12.50%. P99 changed by +8.21%, −21.06%
and +3.99%. The six median comparisons met the gate. Service P99 in the
second round was 43.07% higher than off and 48.97% higher than prior.
The off median rose from 842
to 987 µs between h-tp2 and r-tp while service rose from 1042 to 1068.
The reader no longer waits for a concurrent state row lock. These
timings cannot attribute the change in relative P99 to that improvement
or establish tail stability on other hosts.

All enabled cells met all ten deadlines. Each service version used
510 GET including LIST, 60 PUT and 57 DELETE. Median WAL reads were
250,884 bytes for service, 237,520 for prior and 886,176 for SQLite.
The two services had zero rereads. Median WAL distance after publication
and collection was 49,112 bytes (18,184–135,216) for service against
39,112 (18,184–96,608) for prior, a 25.57% increase. SQLite measured
36,180 (22,464–121,976). This diagnostic includes unrelated writes
at varying transaction rates. It does not measure elapsed time and
has no separate latency threshold. Investigate it along with P99
on the target host.

### Revised integration and delivery

* r-service (ltap-ku5do28l) passed 4/4 in 136.971 s, exit 0 with
  the revised reader. The second session checked and read the old cut
  while another session held the state row. Expiry during GET rejected
  the result. The earlier publication, backup and SQL cases also ran.
* r-site (ltap-0lwlne4y) passed 1/1 in 11.058 s, exit 0. The local
  peer checked eight groups at 22282360, released its lease and
  confirmed HTTP 404 on the collected v2 key. The local services
  stopped. This used the same loopback adaptation as h-site.
* Root Ruff formatting and lint passed again, as did clean-source
  mypy on 372 files. The ignored duplicate module remains in the
  working directory. The Linux PG17 boundary is unchanged.
* The review series isolates 51 paths in five ordered patches against
  de8b218. They cover the physical foundation, batch WAL, publisher
  and peer, reconstruction, and replica SQL. Each includes its own
  tests and applicable documentation. Test results describe integrated
  code. Intermediate checks cover patch order, dependencies and reversal.
  The series excludes unrelated local changes and drafts.
* On December 30, repeated SSH attempts to the original target
  timed out on port 22. See the [replacement host](#replacement-host-on-2026-12-31)
  for subsequent site and x86-64 results. Cleanup on the original
  host remains unverified. Hosted CI was not run.

### Revised SQL comparisons

All six unmodified statement-perf runs passed one collected case each
with exit 0. Values are microseconds. Each warm column shows PG / LTAP.

| Run | Cut | Setup | First use | Warm 1 | Warm 2 | Warm 3 |
| --- | ---: | ---: | ---: | --- | --- | --- |
| r-oldsql1 | 22695936 | 1306972 | 5431663 | 259585 / 143808 | 259098 / 86871 | 258359 / 97135 |
| r-newsql1 | 22704208 | 885507 | 1989941 | 257367 / 81226 | 258870 / 78548 | 258265 / 80849 |
| r-newsql2 | 22704208 | 951542 | 2233353 | 260228 / 91812 | 259778 / 120109 | 259233 / 84939 |
| r-oldsql2 | 22704208 | 904859 | 2030286 | 256926 / 81790 | 258452 / 78943 | 258345 / 79601 |
| r-oldsql3 | 22704208 | 937417 | 2003214 | 257661 / 82516 | 257811 / 79100 | 257521 / 129777 |
| r-newsql3 | 22704208 | 1116047 | 2298699 | 259644 / 83612 | 252485 / 80568 | 259454 / 83828 |

Median setup changed from 937,417 to 951,542 µs (+1.51%). Median
first use including setup changed from 2,030,286 to 2,233,353 µs
(+10.00%). The nine warm reports per revision had medians of 82,516
and 83,612 µs (+1.33%). Native medians were 258,345 and 259,233 µs
(+0.34%). Repeated reports on one snapshot were 3.10× faster than
the candidate's native control. First use remained slower. Warm report
observations ranged from 78,943 to 143,808 µs before the review and
78,548 to 120,109 µs after. Both stages used the same fixed data and
checked all eight groups. The first prior cluster used a different
physical cut. Every comparison with native SQL used its own matching
snapshot. These results do not isolate the source of the variation.

## Replacement host on 2026-12-31

The target changed to a fresh Ubuntu 26.04 x86-64 machine with 16
logical CPUs. Keep the reviewed 32-file digest `4808d8866183be37c74e943d0f3ea5bc801ba0c42dc66b029b1f57f82b2d93de`.
Use public Neon fa504217 with PG17.5 at 1e01fce, Rust 1.88.0,
testing release with opt-level 1 and debug disabled, Python 3.11,
std-fs and LFC off. Keep wrap in its own PG prefix.

Require exact collection and JUnit membership with no failures, skips
or reruns and zero process exit status for service (4), physical (15),
restart (2), incremental (10), wrap (1) and the two-host site case (1).
Check both site processes, lease release, manifest removal, HTTP 404
and teardown. Keep the [review performance protocol](#review-performance-protocol)
including the original thresholds, all twelve TP cells and the six
serial statement-perf runs. Public environment checks count for zero
LTAP cases. The earlier host and hosted CI remain separate checks.

### Two-host gate

The reviewed reader passed `./scripts/ltap_phase4.py --suite site`
on 2026-12-31 at 00:59 UTC. The driver and both converters ran on
the ARM64 host with the release scanner `2b5208f2…` identified above.
The replacement x86-64 machine ran the dedicated PG17 catalog and
SeaweedFS 4.07 on loopback, reached over SSH. The peer script used
real SSH sessions to run psql, curl and sha256sum on that machine.
No converter migrated between hosts.

* Run ltap-te8amkgx, release-pg17-std-fs, 1/1 in 32.094 s. Driver
  and peer both exited 0. No skips, errors or retries.
* The peer claimed epoch 2 and kept cut 22282360 pinned. The old
  writer was fenced. Its replacement committed 22282976 at epoch 3.
  The peer checked all eight references after the first collection.
  Releasing the pin allowed removal of the older manifest and exactly
  one object. The peer verified HTTP 404. The driver counted 42 GET
  including LIST, eight PUT and one DELETE.
* A separate readback confirmed catalog version 2, epoch 3, head
  22282976, stage collected, one image and zero pins. A second GET
  returned 404. The PG cluster, object store and tunnel were stopped.
  No test listeners remained on either end of the tunnel.

### Replacement host preflight

The public testing build with PG17.5 and Python 3.11.18 passed
`./scripts/pytest -n 0 --reruns 0 test_runner/regress/test_combocid.py`
with 5/5 cases in 50.617 s, exit 0. The public checkout and PG gitlink
matched the pinned revisions. Both server banners advertised testing.
DuckDB 1.4.4, PyArrow 26.0.1 and PyIceberg 0.12.0 imported successfully.
No test services remained after the smoke run.

An isolated logical decoding probe failed without neon_rmgr (resource
manager 134) and passed after preloading it. Two independent store
startup probes failed during bucket creation retries. The second
probe was interrupted. The site run used a fresh store, verified an
empty bucket after a successful PUT, GET and DELETE, and completed
the full peer protocol. The earlier failed probes are excluded from
the successful test counts.

Independent review checked the local and remote evidence including
exact test selection, exit codes, the peer transcript and catalog
readback. A subsequent teardown check verified that the local SSH
control socket and listeners were gone and no test services remained
on the new host. The review did not rerun the tests.

### On-host build and selection

After transfer authorization, the 54-file overlay on fa504217
matched the source manifest with digest
`aa2f23baece50af0061b7328dab50c006ed08a285d6320b8d0e145e0d4a6bece`.
Both 32-file digests matched the reviewed candidate and pre-review
control. The latter uses eight file replacements on a separate copy.
Only the TP comparison uses the extra fourth arm in a third copy.

Both scanners were built using `cargo build --offline --locked --release
-p safekeeper --features testing --bin ltap_wal` with the same Rust
toolchain and options as the servers. The public binary digests
matched again after building the scanners.

| Version | Scanner source SHA-256 | Executable SHA-256 |
| --- | --- | --- |
| de8b218 | b65f61c13c35685126305ede8ae0068b554d781ce5ed4d2bf556d4e2fceacf28 | a44a68fcdf61751984f538fb604b20af277e0e5900dd7627757bf474c64b6bbd |
| Reviewed | 34cdb9fba9ec525c9a9a1fccf03757fc9616279e63fa89757f042fa506f8032a | 8c291dd263f9f615e98e4bba8a1b092be5bb8108d346389eddd166530d4bcee3 |

The first service invocation (ltap-cc8b1wvd) exited 1 during collection.
The unprivileged runner could not read test_ltap_service.py or
test_ltap_statement.py. Only two cases were collected and no cases
executed. After granting the test group read access and rechecking
the source hashes, the full suite ran in a new output directory.

### Functional results on the replacement host

Use `./scripts/ltap_phase4.py --suite physical` and
`./scripts/ltap_phase4.py --suite service`. Use
`./scripts/ltap_phase3.py --suite` with restart, incremental or wrap.
Only wrap used the copied installation with the XID accelerator.
Each driver checked the server banners, collected its exact case set
and executed it with pytest workers and reruns disabled.

| Suite | Run | Passed / collected | JUnit seconds | Exit |
| --- | --- | ---: | ---: | ---: |
| physical | ltap-gpnmawc7 | 15 / 15 | 132.929 | 0 |
| restart | ltap-i9f6cjpe | 2 / 2 | 119.185 | 0 |
| incremental | ltap-zpeztdbi | 10 / 10 | 183.187 | 0 |
| wrap | ltap-jjbi5eh_ | 1 / 1 | 46.079 | 0 |
| service | ltap-8k8gd2r6 | 4 / 4 | 149.760 | 0 |

All 32 expected cases matched the collection and JUnit records.
None were skipped or rerun. The earlier two-host case and public
smoke checks are counted separately.

The incremental suite recorded 18 cost combinations with a maximum
visibility delay of 1,699,399,114 ns. After checking the recorded
60,000,251,964 ns idle interval, all 13 acknowledged changes were
observable with zero breaches, zero pending and a maximum delay of
1,265,001,941 ns. The wrap run recorded 43 batches and overlapping
writer XIDs 4294959109 and 4294975489 on opposite sides of the epoch
boundary. Both the ordinary and large-batch restart cases ran.

### On-host TP comparison

The first four-arm run (tp, ltap-7wyl_i41) exited 1. SQLite missed
the first one-second deadline of the last cell by 175.785 ms. The
eleven completed cells contain 209,125 samples. Keep this run separate
from any complete comparison. The following entries give TPS / P99 µs.

| Round | First | Second | Third | Fourth |
| --- | --- | --- | --- | --- |
| 1 | Off 1955.1 / 1071 | SQLite 1852.5 / 1242 | Service 1889.8 / 1125 | Prior 1888.1 / 1100 |
| 2 | SQLite 1830.9 / 1251 | Prior 1915.8 / 1089 | Service 1926.8 / 1087 | Off 1925.1 / 1072 |
| 3 | Service 1882.6 / 1112 | Off 1959.3 / 1046 | Prior 1886.5 / 1123 | SQLite interrupted |

The last logged refresh scanned four streams, reading 2,406,944
WAL bytes including 1,805,208 duplicate bytes. The direct reader
recorded 467,792 µs inside its scan and conversion interval. The first
stream ended at 01:41:06.796782 UTC and the second began at
01:41:07.234123, a gap of 437.341 ms. The interval includes work
between streams. The logs cannot attribute the full delay to any
one operation. The maximum scan and conversion times in completed
enabled cells rose in sequence from 103,211 to 448,498 µs.

The repeat on a fresh cluster (tp2, ltap-3v7y68ve) used the same
binaries, driver, order, deadlines and thresholds. It also exited 1
at tick 0 in the final SQLite cell, this time 224.419 ms late.
The eleven completed cells contain 201,461 samples.

| Round | First | Second | Third | Fourth |
| --- | --- | --- | --- | --- |
| 1 | Off 1912.9 / 1094 | SQLite 1814.9 / 1262 | Service 1891.3 / 1136 | Prior 1855.5 / 1131 |
| 2 | SQLite 1803.3 / 1219 | Prior 1853.1 / 1145 | Service 1820.3 / 1167 | Off 1872.5 / 1109 |
| 3 | Service 1768.3 / 1281 | Off 1782.8 / 1194 | Prior 1771.2 / 1245 | SQLite interrupted |

The last direct read scanned 2,304,832 bytes in four streams with
1,728,624 duplicate bytes. Scan and conversion took 462,437 µs.
The gap between streams one and two was 432.894 ms (01:51:58.615922
to 01:51:59.048816 UTC). Both runs made 93 get_slru_segment calls
on the first Pageserver. The aggregate durations were 19.522 and
18.902 s. Eleven and four calls respectively exceeded 400 ms.
The [direct reader](../../../test_runner/fixtures/ltap_direct.py)
can request CLOG in that gap. The histograms do not identify
individual requests. Timing page fetch, CLOG and conversion
separately would help isolate this part of the delay.

Three complete cells per arm are available for Off, Prior and Service.
The following median changes describe only those arms. Neither
experiment qualifies the four-arm gate. SQLite lacks a third cell in
both runs. Do not combine runs or substitute a cell from another test.

| Run | Service TPS / P99 µs | TPS vs Off | P99 vs Off | TPS vs Prior | P99 vs Prior |
| --- | --- | ---: | ---: | ---: | ---: |
| tp | 1889.8 / 1112 | −3.34% | +3.83% | +0.09% | +1.09% |
| tp2 | 1820.3 / 1167 | −2.79% | +5.23% | −1.77% | +1.92% |

For each run and each service revision, all 30 refreshes made one
scan with zero duplicate bytes. Each recorded 510 GET, 60 PUT, 57
DELETE and 120 catalog connections in total. Service publication
backlog medians were 87,748 and 82,692 bytes, with maxima 107,920
and 105,272. Prior medians were 80,516 and 73,728 bytes, with maxima
137,048 and 124,040. These figures exclude warm-up.

### Unmodified service-tp run

The separate `./scripts/ltap_phase4.py --suite service-tp` run used
the reviewed tree with the original three arms on another fresh
cluster. Run stock (ltap-tsonfgfu) collected one case and failed it
in 160.224 s, exit 1. The first eight cells contributed 147,272
samples, shown as TPS / nearest-rank P99 µs.

| Round | First | Second | Third |
| --- | --- | --- | --- |
| 1 | Off 1836.7 / 1144 | SQLite 1779.6 / 1304 | Service 1829.0 / 1188 |
| 2 | SQLite 1755.2 / 1244 | Service 1836.7 / 1112 | Off 1877.4 / 1072 |
| 3 | Service 1892.8 / 1053 | Off 1919.8 / 1011 | SQLite interrupted |

SQLite missed tick 2 of cell 9 by 180.911 ms. The last direct read
scanned 996,896 bytes in four streams with 747,672 duplicate bytes.
Scan and conversion took 331,527 µs. The first gap between streams
was 309.980 ms. All 62 get_slru_segment calls completed within
400 ms. The deadline applies to the entire refresh and publication.
The failure also occurs without the additional pre-review arm.

Median TPS changed from 1877.4 (Off) to 1836.7 (Service), down 2.17%.
Median P99 changed from 1072 to 1112 µs, up 3.73%. All 30 Service
refreshes completed with a single scan and zero reread bytes.
Publication backlog had a median of 61,384 bytes and a maximum of
87,272. Service recorded 510 GET, 60 PUT, 57 DELETE and 120 catalog
connections. The missing last SQLite cell prevents a complete
comparison against both baselines.

### On-host SQL comparisons

Six serial runs of `./scripts/ltap_phase4.py --suite statement-perf`
each collected and passed one case with exit 0. Each warm pair gives
PG / LTAP in microseconds. Setup and first use are also microseconds.

| Run | Cut | Setup | First use | Warm 1 | Warm 2 | Warm 3 |
| --- | ---: | ---: | ---: | --- | --- | --- |
| oldsql1 | 22743472 | 1625552 | 3470441 | 516532 / 195940 | 518138 / 188004 | 516456 / 192198 |
| newsql1 | 22735200 | 1625786 | 3442572 | 518617 / 191061 | 536886 / 191988 | 529349 / 198251 |
| newsql2 | 22735200 | 1574602 | 3382943 | 526281 / 192927 | 526881 / 192785 | 523127 / 198478 |
| oldsql2 | 22743472 | 1619831 | 3458980 | 524230 / 198530 | 527463 / 193794 | 522688 / 191244 |
| oldsql3 | 22735200 | 1590206 | 3363343 | 521936 / 197994 | 518782 / 192400 | 515382 / 196849 |
| newsql3 | 22743472 | 1563858 | 3328642 | 522972 / 186927 | 533725 / 183912 | 527061 / 187427 |

Setup medians changed from 1,619,831 to 1,574,602 µs (−2.79%).
First use including setup changed from 3,458,980 to 3,382,943 µs
(−2.20%). Warm reports ranged from 188,004 to 198,530 µs for the
prior service and 183,912 to 198,478 µs for the candidate. The
nine-sample medians changed from 193,794 to 191,988 µs (−0.93%).
Native medians changed from 518,782 to 526,881 µs (+1.56%). Each
cluster verified the same eight groups against native PG at its own
cut. The revised warm report was 2.74× faster than native PG on this
grouped join. First use was slower. These samples do not establish
the cause of the small variation between revisions.

### Replacement host disposition

At 01:55 UTC all queues had finished and the serial run lock was
free. The source, comparison driver, scanners and public binary
digests matched. No test processes or test TCP listeners remained.
The isolated build and run directories were retained for diagnosis.

Independent review compared the collections, JUnit results and
exit codes, recomputed the SQL and TP metrics from the raw samples
and checked the stream timestamps, histograms and teardown record.
The reviewer did not rerun the tests.

Functional and SQL checks passed. Both TP protocols failed the
one-second deadline before reaching the final 20% regression checks.
Keep B5 and H4 open. Hosted CI, migration of the converters between
hosts and cleanup on the original machine remain unverified. These
results do not establish merge readiness or production suitability.

### Diagnosis of the three TP deadline failures

All three assertions in the [TP client](../../../test_runner/performance/test_ltap_storage.py)
compare the clock with the scheduled start of a tick plus one second.
The limit covers scheduling, the source UPDATE, validation, refresh,
publication and the final checks. The direct reader's elapsed_us only
covers the inner scan and conversion. Subtracting it from the time
since the scheduled start gives the following breakdown in ms.

| Original run | Cell / tick (zero-based tick) | Entire interval | Inner scan | Outside scan |
| --- | --- | ---: | ---: | ---: |
| tp | 12 / 0 | 1175.785 | 467.792 | 707.993 |
| tp2 | 12 / 0 | 1224.419 | 462.437 | 761.982 |
| stock | 9 / 2 | 1180.911 | 331.527 | 849.384 |

The original logs bracket two intervals containing source checks.
Measure from the logged flush-LSN query after conversion to the next
first-shard attachment response, then from the direct result log to
the next first-shard response during publication. These windows
include other work. The two four-arm failures recorded 182 + 140 ms
and 196 + 147 ms. In the original nine-cell run these windows grew
from 146 + 128 ms and 159 + 121 ms on the two successful ticks of
cell 9 to 232 + 247 ms on the failed tick. The combined increase
from tick 1 to tick 2 was 199 ms. The inner scan grew by only
23.192 ms over those same ticks. The original traces cannot separate
the individual calls within the windows.

The [driver](../../../test_runner/performance/test_ltap_service_tp.py)
creates one cluster for the whole rotation. Dropping the test tables
between cells leaves the timeline, transaction history and system
catalogs in place. SQLite always occupies the last cell. Both protocols
use 1 MB of shared buffers and disable LFC. The [local endpoint default](../../../control_plane/src/endpoint.rs#L467)
deliberately exercises remote page reads.

For diagnosis, instrument separate copies on the same host with the
same binaries, order, load, assertions and deadline. Use monotonic
timestamps around calls in SQLite cells, buffer events until the TP
client exits and record the scheduled and actual start of each tick.
After the last cell, compare reads of leased early and late cuts in
alternating order on shard zero. Compare cold and reused sessions
on the same identity query. Check a fixed CLOG segment before and
after flushing the open layer and requesting compaction with forced
image creation. These interventions occur after measurement on
disposable timelines. They cannot qualify a performance gate.

#### Four-arm reproduction and controls

The first two diagnostic copies lost their test group ownership and
failed on importing ltap_service.py before measurement. After restoring
group read access, both runs used fresh output directories.
Run probe4b (ltap-fo9zskgc) reproduced the deadline failure at cell
12, tick 0, exit 1. Times below are ms. Use medians of ten ticks for
the first two SQLite cells and the single failed tick for cell 12.
Individual columns are measured separately. The publication column
excludes its nested source check, already counted in other columns.

| Cell | Scheduled start to check | Identity SQL ×4 | CLOG | PG connect ×6 | Source bounds | WAL scans ×4 | Publication excluding check |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 475.00 | 230.44 | 60.38 | 52.64 | 49.30 | 23.59 | 3.55 |
| 5 | 731.89 | 359.50 | 170.99 | 53.49 | 49.89 | 22.25 | 3.75 |
| 12 | 1167.53 | 519.34 | 429.34 | 53.44 | 48.92 | 31.55 | 3.17 |

The two largest operations consumed 81.26% of the failed tick.
Scheduling lateness was 0.08 ms. Heap fetch and size checks took
1.18 ms and conversion took 1.38 ms. The six connections, four WAL
scans and SQLite work do not explain the growth across cells.

1. [Direct.refresh](../../../test_runner/fixtures/ltap_direct.py#L517)
   validates the parent, resolves the source under lock and checks
   the new image. [Catalog.publish](../../../test_runner/fixtures/ltap_catalog.py#L74)
   validates again. Each call executes the partition and catalog
   identity query in a separate PostgreSQL session. After the TP
   client stopped, three fresh sessions took 104.67, 107.32 and
   104.68 ms on this same query. The two Pageservers counted 77, 77
   and 73 page requests during those intervals. These counters are
   server-wide. The first query on a
   [reusable session](../../../test_runner/fixtures/ltap_sessions.py#L21)
   cost 99.38 ms with 73 reads. Repeating the same locks and query
   in two new transactions on that backend took 1.23 and 1.00 ms
   with zero page reads. All six results matched the registration.
   Separate EXPLAIN ANALYZE runs confirmed shared block reads during
   both planning and execution for fresh sessions and none on reuse.
   The session comparison changes backend cache state. It does not
   isolate the effect of increasing shared_buffers alone.

2. [WAL ingestion](../../../pageserver/src/walingest.rs#L824)
   appends CLOG changes for transactions on the whole timeline.
   [Direct](../../../test_runner/fixtures/ltap_direct.py#L592) deduplicates
   segment reads only within one refresh. The [Pageserver](../../../pageserver/src/pgdatadir_mapping.rs#L880)
   reconstructs every allocated page of the segment at the requested
   cut. The [open layer](../../../pageserver/src/tenant/storage_layer/inmemory_layer.rs#L409)
   walks the per-key history back to an initializing record or the
   lower bound. After writes stopped, three alternating reads per cut
   on segment zero took a median 48.95 ms at 26472888 (one page)
   and 386.26 ms at 58846016 (eight pages). Only 2.89 ms of median
   redo time was recorded at the latter cut. The segment request
   includes locating and reading versions before applying them.

   At fixed cut 61390608 the nine-page result had identical SHA-256
   across all nine reads. Median latency was 402.73 ms with the open
   layer, 245.65 ms after a flush and 221.72 ms after compaction.
   The new image began **after** this historical cut. Reading a
   newer cut above the image took 0.92 ms, but the digest differed.
   These two cuts cannot establish a same-version improvement.

#### Three-arm reproduction and same-cut control

Run probe3b (ltap-pyrftv6b, exit 1) failed in the last SQLite cell.
Tick 0 exceeded the deadline by 5.035 ms. The original stock run
failed at tick 2 by 180.911 ms. The failing cell and the two major
costs reproduced. The tick number and overrun varied. Instrumentation
overhead could affect a near-threshold observation.

| Cell | Scheduled start to check | Identity SQL ×4 | CLOG | PG connect ×6 | Source bounds | WAL scans ×4 | Publication excluding check |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 466.13 | 221.16 | 62.00 | 50.99 | 49.31 | 22.87 | 3.58 |
| 4 | 614.35 | 286.65 | 128.91 | 55.27 | 49.76 | 24.03 | 3.57 |
| 9 | 1005.03 | 481.49 | 309.75 | 48.53 | 52.29 | 31.36 | 3.45 |

The table uses the same ms and tick counts as the four-arm table.
Identity SQL and CLOG occupied 78.73% of the failed interval. Three
fresh backend queries after the load took 182.94, 98.13 and 96.14 ms.
The pooled backend took 99.64 ms on first use, then 1.33 and 1.06 ms
with zero additional page requests. Alternating CLOG reads had
medians of 48.67 and 284.62 ms at the early and late leased cuts.

After flushing shard zero without compaction, emit a WAL marker and
wait until the Pageserver reaches it. Use that fixed cut for three
reads before and three after compaction with forced image creation.
Keep the earlier cut as a control in the same layer layout. Interleave
its reads with the two series at the later cut after compaction. All
these segment-zero reads returned the same seven pages, digest
prefix c37bad45.

| Cut | Before compaction, ms | After compaction, ms | Image available at cut |
| --- | ---: | ---: | --- |
| 51976096 | 193.832 | 198.660 | No |
| 51976216 | 180.601 | 0.827 | Yes |

The image starts at 51976097. At 51976216 the median server-side
segment time fell from 180.318 to 0.588 ms. The counted redo work
went from seven calls to zero per read. The earlier snapshot still
required reconstruction. This control implicates the cost of gathering
and rebuilding history. It does not establish a general policy for
checkpointing or compaction.

#### Diagnostic conclusion

Repeated cold-session catalog reads and segment reconstruction
together consume most of the one-second budget late in these runs.
The fixed order gives the last SQLite cell the longest transaction
history. The exact contribution of each call to the three original
failures is unknown. A test of a remedy must preserve the validated
source identity, connection failure semantics, snapshot cut, workload,
original baselines and every deadline. No production code or performance
gate changed. After the runs, the original drivers, readers, catalogs,
service and binary hashes matched. No test processes or listeners
remained on the replacement host.

Independent review recomputed the original timing windows, both
instrumented runs and the paired controls from the saved evidence.
The reviewer checked the driver and probe digests and the shutdown
record. The TP acceptance decision remains unchanged.

### Refresh repair matrix

Before implementation, freeze the reviewed 54-file overlay aa2f23ba,
the prior control 725564dd, scanner pair and public binaries above.
Use the same host and release configuration. Keep the earlier failures.
All profiles require the original one-second deadlines, ten refreshes
per enabled cell and the original 20% median TPS and P99 limits.

* R1. Include the new source session test in the mandatory physical
  suite. Check stable idle backend identities, nested independence,
  unchanged validations, loss of a connection, unchanged head on
  failure, resume and DDL rejection. Run the resident service suite too.
* R2. Keep the original cold run and separately label the pooled
  four-scan comparison. Run the original nine and extended twelve
  cell orders with the repaired writer, plus three rotating rounds on
  independent branches with both SQLite variants. Verify per-cell
  cut, scan counts, deadlines, TPS and nearest-rank P99 from samples.
* R3. Run the cold writer with opt-in native image settings under
  the same shared history. Start with 2 MiB checkpoint distance,
  compaction threshold 2, period 1 s, image creation threshold 1 and
  image check threshold 0. Require a new image covering the CLOG key
  before a measured read, record layer size, CPU, writes and latency.
  Compare to the unchanged default configuration separately. Exercise
  a leased historical cut across image creation. Do not infer a cost
  bound for a long-lived tenant from these short experiments.
* R4. Check collection, JUnit, exits, manifests, teardown, Python
  checks, documentation and independent review. CI runs the functional
  cases with the existing physical and service gates. Performance
  requires an idle machine and both scanner builds.

### Refresh repair results on the replacement host

Use the [refresh design](../../rfcs/2026-12-31-ltap-refresh.md) and
[driver instructions](../../../test_runner/regress/ltap-service.md#source-sessions-and-history).
Keep the release binaries, scanner pair and 54-file input listed in
[the build record](#on-host-build-and-selection). Apply the nine-file
repair overlay (manifest SHA-256
`40439402ea79a44c8d204604a3e0802bff054a717ef549d1f7ce7e0ad3463f6e`).
The final overlay
`2dd7117f63f6173b6f644d26cf72ad93fbefd2e1c92c8a49a705f385ae87058c`
adds the physical history test and registers it in the physical suite.
The measurement code is identical between the two overlays. Use the
frozen pre-review publisher only in the extended shared comparisons.
Keep every run separate and serialize test processes on the host.

#### Reproduction

* With only the new test added to the old reader, r31red failed on
  missing Direct.sessions. The identical node passed in r31green
  (7.570 s). This checks the new API. The load runs test the deadline.
* Unmodified service-tp (r31cold, ltap-t1jv5ak4) exited 1 after
  163.216 s. Only eight cells and 148,316 client samples were complete.
  Tick 2 of the last cold SQLite cell missed its deadline by 267.47 ms.
* Final service-tp with counters and default tenant settings
  (r31metrics9, ltap-uscznyyi) also exited 1 in 164.232 s. Eight
  cells and 148,015 samples completed. In cell nine, tick 0 took
  1,003,837 µs before the deadline assertion. Keep the original
  comparison open even when an opt-in profile passes.
* The extended cold comparison on the final tree (r31metrics12,
  ltap-vlx4w6pn, 210.320 s, exit 1) retained 202,688 samples across
  eleven complete cells. Tick 0 of the last SQLite cell took 1,183,749 µs.
  Neither partial comparison qualifies for the median gate.

#### Completed TP comparisons

Each row below is a separate fresh cluster and one passing JUnit case
with exit 0. Run IDs are the keys in the evidence archive. The two
pool runs use the repaired four-scan writer on the default tenant.
The two image runs retain cold SQLite and change the disposable
tenant policy. The isolated run uses twelve distinct timelines from
the same main cut 22353544, checked on both shards. Every enabled cell
completed all ten ticks within one second each, including all checks.

| Run | Test directory | Seconds | Cells | Client samples |
| --- | --- | ---: | ---: | ---: |
| r31pool9 | ltap-_gfsuvbz | 163.227 | 9 | 162,914 |
| r31pool12 | ltap-l0ihi1pp | 209.270 | 12 | 223,132 |
| r31iso | ltap-mfpy4j05 | 201.272 | 12 | 212,918 |
| r31im9 | ltap-ytvcv083 | 160.298 | 9 | 162,536 |
| r31im12 | ltap-_ly37ryk | 200.273 | 12 | 217,330 |

For each cell use sample count divided by ten seconds and nearest
rank P99 of client latencies. Report the three-cell median and range.
Tick columns show median and maximum elapsed time from scheduled start
through final validation over 30 ticks per enabled arm. Inspect
`service-tp.json` in each run for the original order, raw samples,
cuts and counters. Pooled and cold SQLite both perform four scans.
Service and prior use one with zero reread bytes and collect garbage
on every tick.

| Run | Arm | TPS | P99 µs | Tick ms |
| --- | --- | ---: | ---: | ---: |
| r31pool9 | off | 1843.3 (1830.5–1877.0) | 1131 (1108–1154) | — |
| r31pool9 | pooled | 1750.8 (1749.3–1845.9) | 1392 (1265–1405) | 233.17 / 449.50 |
| r31pool9 | service | 1782.0 (1780.5–1832.1) | 1209 (1174–1369) | 290.69 / 433.44 |
| r31pool12 | off | 1884.1 (1835.5–1980.5) | 1076 (1043–1184) | — |
| r31pool12 | pooled | 1827.9 (1765.8–1900.2) | 1316 (1182–1418) | 256.81 / 547.90 |
| r31pool12 | service | 1853.5 (1818.3–1904.1) | 1120 (1113–1216) | 355.92 / 505.16 |
| r31pool12 | prior | 1870.0 (1794.0–1879.3) | 1103 (1099–1268) | 335.62 / 557.23 |
| r31iso | off | 1837.6 (1747.4–1837.9) | 1173 (1139–1319) | — |
| r31iso | sqlite | 1711.9 (1671.6–1784.3) | 1526 (1314–1565) | 371.70 / 402.36 |
| r31iso | service | 1793.1 (1776.2–1832.8) | 1258 (1151–1304) | 136.45 / 209.55 |
| r31iso | pooled | 1764.9 (1756.3–1777.8) | 1407 (1329–1434) | 117.07 / 134.31 |
| r31im9 | off | 1832.6 (1812.9–1911.4) | 1141 (1116–1141) | — |
| r31im9 | sqlite | 1809.1 (1749.8–1815.0) | 1315 (1313–1320) | 408.19 / 506.96 |
| r31im9 | service | 1776.0 (1752.4–1794.4) | 1229 (1222–1343) | 150.06 / 250.52 |
| r31im12 | off | 1848.3 (1814.9–1873.8) | 1134 (1126–1210) | — |
| r31im12 | sqlite | 1760.6 (1730.9–1766.3) | 1342 (1331–1374) | 436.10 / 529.28 |
| r31im12 | service | 1799.3 (1792.0–1856.6) | 1198 (1130–1263) | 149.61 / 272.97 |
| r31im12 | prior | 1822.4 (1811.1–1856.8) | 1184 (1154–1187) | 149.38 / 160.83 |

Percentage changes below compare Service to each control. Positive
TPS and negative P99 indicate improvement. Every required median
comparison passed the original 20% bound.

| Run | Off TPS / P99 | Four scans TPS / P99 | Prior TPS / P99 |
| --- | ---: | ---: | ---: |
| r31pool9 | −3.33 / +6.90 | +1.78 / −13.15 | — |
| r31pool12 | −1.62 / +4.09 | +1.40 / −14.89 | −0.88 / +1.54 |
| r31iso | −2.42 / +7.25 | +4.74 / −17.56 cold, +1.60 / −10.59 pooled | — |
| r31im9 | −3.09 / +7.71 | −1.83 / −6.54 | — |
| r31im12 | −2.65 / +5.64 | +2.20 / −10.73 | −1.27 / +1.18 |

On the isolated branches, pooled versus cold SQLite improved TPS
by 3.10% and P99 by 7.80%. Median scheduled refresh time fell 68.50%
and maximum time fell 66.62%. Both idle source PIDs survived each
pooled cell. This supports backend reuse with identical validations.
The rise from 160.28 to 547.90 ms in pooled cell maxima between
the first and last SQLite cells of r31pool12 also shows that history
still matters. These short runs establish no steady-state bound.

SQLite remains a control. Its P99 relative to Off was +23.08% and
+22.30% for shared pooled runs, +30.09% cold and +19.95% pooled on
isolated branches. The pooled writer alone therefore cannot claim a
20% P99 bound against Off across these workloads. The experiments
separate repeated catalog access from accumulated history. They do
not isolate each source of client latency variation.

#### Image coverage and costs

A new image covered the segment-zero block-zero key before 40 of
60 measured refreshes in r31im9 and 70 of 90 in r31im12. Each run
re-read the original segment at the same leased cut and checked all
bytes. The server's exact choice of layer per request is unknown.
The independent physical regression also verified rejection of a
missing image and compared both snapshots with static PostgreSQL.
Only that functional regression forced maintenance.

Use only the common complete prefix of each cold rotation to compare
resources. These diagnostics include both Pageserver processes,
cell setup, teardown and background work between samples. The layer
inventory covers shard zero before each included cell. Differences
in TPS change the number of transactions. Process write bytes are
Linux counters, not device write amplification.

| Pair and cells | CPU seconds, default → images | Write bytes, default → images | Peak image bytes, default → images |
| --- | ---: | ---: | ---: |
| r31metrics9 / r31im9, 1–8 | 44.95 → 42.69 (−5.03%) | 25,124,864 → 177,307,648 (+605.71%) | 0 → 7,684,096 |
| r31metrics12 / r31im12, 1–11 | 62.94 → 58.41 (−7.20%) | 34,553,856 → 234,954,752 (+579.97%) | 0 → 11,558,912 |

The tenant settings move work into checkpointing, layer creation
and background compaction. Write volume rose far beyond 20%.
This rules out promoting this policy as a general repair. CPU time
and image availability alone do not establish the net cost of a
production policy. Default tenant settings remain unchanged.

#### Functional checks and disposition

Use `./scripts/ltap_phase4.py --suite physical` and
`./scripts/ltap_phase4.py --suite service`. All collected cases
matched JUnit with no failures, skips or retries. Both new tests
ran through the mandatory physical entry point. The release Linux
x64 CI job uses these same entry points. Hosted CI remains unverified.

| Platform | Suite | Run | Passed | JUnit seconds |
| --- | --- | --- | ---: | ---: |
| x86-64 | physical | ltap-12p49grb | 17/17 | 146.891 |
| x86-64 | service | ltap-r95gbws3 | 4/4 | 156.765 |
| ARM64 | physical | ltap-a_vhq6jc | 17/17 | 145.614 |
| ARM64 | service | ltap-qdxo_4pv | 4/4 | 144.006 |

ARM64 service ran before the additional physical node was registered.
The earlier ARM64 physical run (16/16) and the direct invocations of
the two new cases count separately. No test totals combine runs.

`poetry run ruff format --check .` and `poetry run ruff check .`
passed. In the development tree `poetry run mypy .` stopped on
duplicate csn_horizon modules in pre-existing ignored test outputs.
The same check passed on a clean inventory of the source files
(375 checked), as did targeted checking of the nine modified Python
modules in the initial repair overlay.

The final split-host site run ltap-546p4qwe passed 1/1 in 33.610 s.
The first SSH control socket failed before launch. After relocating
the socket, the S3 preflight PUT failed with HTTP 500 during volume
allocation. That cluster stopped before pytest. A fresh cluster passed
the PUT, GET, DELETE and 404 preflight. The ARM64 driver and the peer
using the replacement x86-64 host exited 0. The peer pinned cut
22290632, verified eight groups and released the pin. At epoch 3 the
head was 22291304. Only one manifest survived, with zero pins.
The peer and an additional GET confirmed HTTP 404 for the retired key.
Both converters remained on ARM64. The test establishes no converter
migration guarantee.

After shutdown the SSH tunnel ports were closed. The replacement host
had no test listeners or processes. The 54-file base overlay, both
repair manifests, frozen publisher and scanner digests, and public
server binary digests matched the inputs. The earlier host's shutdown
remains unverified. The patch series applied and reversed on de8b218
and matched all 55 scoped files. No commits or production configuration
changes were made.

Accept the scoped session repair and the two opt-in experiments.
Keep the original default cold gate open. P2 was excluded. None of
these results qualify the service for production.

Independent review of the scoped implementation and downloaded
evidence confirmed the mandatory sets on both architectures, site
readback, teardown, the failed cold runs, all five completed rotations
and the limits above. Recalculation matched the recorded results.
The reviewer also checked the patch series against de8b218. This
review did not rerun the remote workloads or hosted CI.

### Boundary matrix

Use 020ee86, the existing release testing build and PG17.5 on the
replacement x86-64 host. Keep the original project Off path, de8b218
scanner, frozen pre-review publisher and 020ee86 as stage control.
No change to the default tenant, client or timing protocol.

* C1. Run physical including a differential identity and rejection test.
  Compare the prior representation, invalid partitions, columns and
  settings. Verify four distinct identity backends per cold incremental
  refresh. Reproduce the original deadline failure with unchanged input.
* C2. Run service including local process takeover and a mismatched
  registration rejection before claim. Repeat across two hosts with
  different machine architectures. Require live scan and conversion,
  epoch, exact row sets for both roots, stale writer rejection, pins,
  GC and missing object status. Keep the existing site entry separate.
* C3. After functional checks run the original service-tp and
  LTAP_TP_PRIOR=1 service-tp on fresh clusters serially. Pair stage
  and candidate runs, alternating the order. Use three rotations per arm, one timeline per
  run, 2 s warmup, 10 s sampling, 10 scheduled ticks per cell, strict
  one second each. Recompute nearest-rank P99, TPS and median changes
  against every control with the original 20% limits. Compare matching
  completed prefixes with the stage for process CPU, write bytes and
  client metrics. Missing cells invalidate full comparisons. Report
  SQLite separately as a control, with storage-tp for standalone
  eligibility. No promotion based on a partial run.
* C4. Check the actual hosted x64 PG17 job and original test host
  shutdown when reachable. Separate local or self-managed reruns,
  collection/selection checks and configuration inspection from CI.
* Integration. Check Python formatting, lint, types, full delta and
  teardown. Independent review must cover both changes and evidence.

#### Revision 2 checks

C1 requires four fresh backend PIDs matching the planned connections,
six new connections for a cold incremental request, all closed on exit,
unchanged pooled behavior, and a preparation failure that leaves the
previous head and no sessions behind. DDL between planning and actual
use must invalidate publication. A disconnected backend must fail the
operation without replacement. Retain the serial failures and include
the concurrent planning time in each deadline. C2–C4 retain the original matrix.

### Boundary runs on the replacement host

The original tests used the same [replacement build](#replacement-host-on-2026-12-31)
with release PG17.5 at 1e01fce, testing Neon fa504217 and the control
and candidate scanners. The workspace gitlink matched. Its local PG17
submodule was uninitialized. The installed postgres, extension and
Neon binary hashes on x86-64 matched the previous campaign. Neither
the PG sources nor the server binaries changed.

Run the [original three-arm and extended four-arm controls](../../../test_runner/regress/ltap-service.md#source-sessions-and-history)
with the standard filesystem engine and the same frozen publisher
and scanners. The optional prior publisher imports the Direct version
of its run. The separate stage rotations preserve the full 020ee86
reader. Keep the one-second deadline and the same required medians
against Off, SQLite and, when enabled, prior. This workload measures
one TP writer on a different table. Off performs setup but has no
timed conversion. SQLite executes four scans. Service and prior run
one scan, publication and collection for every tick.

#### Initial failures

| Reader | Run | Last cell / tick | Elapsed µs | Completed cells |
| --- | --- | --- | ---: | ---: |
| 020ee86 | c31stage9 | 9 / 2 | 1,193,583 | 8 |
| 020ee86 | c31stage12 | 12 / 0 | 1,162,142 | 11 |
| Serial projection | c31a9 | 9 / 3 | 1,068,192 | 8 |
| Serial projection | c31a12 | 12 / 0 | 1,113,965 | 11 |

All four returned 1. The serial projection retained the original
query schedule. Its median cold refresh fell from 545.27 to 479.84 ms
(−12.00%) and from 614.00 to 520.15 ms (−15.28%) over the matching
complete prefixes. The last SQLite cell still overran in each case.
The ninth cell's failed tick included 318.34 ms in the scanner and
converter, leaving 749.85 ms outside them. These failures triggered
[revision 2](../../rfcs/2026-12-31-ltap-boundaries.md#revision-2-overlap-cold-catalog-planning).
All elapsed times include planning and connection setup on the revised
path. Each check runs on a separate fresh backend within that tick.
EXPLAIN warms the backend's catalog caches. No backend survives the
refresh. Peak validation connections rise to four.

The new migration test on ARM64 against 020ee86 (c31before) failed at
Connections.capture when the attached Pageserver lacked an HTTP port.
This is a distinct failure from a network outage. The new code retains
each storage node's HTTP and PG ports across attachment and spawn.

#### Revision 3 checks

Independent review accepted overlapping the first check with three
plans. Require four distinct identity PIDs including the three planned
backends, six connections, concurrent participation, idle handoff and
no early fence. Cover parent and planning failures, a lost connection,
DDL contention and a schema change before the next validation. Verify
head stability, cleanup and retry. Repeat the C3 matrix unchanged.

Revision 2 (c31b9) passed nine cells with a peak cold refresh of
851,180 µs. Service TPS and P99 changes were −4.39% and +11.20%
against Off and +2.17% and −11.25% against SQLite. SQLite P99 was
25.30% above Off. The twelve-cell run c31b12 failed at cell 12 tick 2
in 1,005,795 µs. Initial validation took about 100 ms longer than on
the preceding tick. The scan and conversion took 455,979 µs. This
motivated [revision 3](../../rfcs/2026-12-31-ltap-boundaries.md#revision-3-plan-while-validating-the-parent).
The additional standalone and functional runs queued for revision 2
were reassigned to revision 3 before launch. Both partial and complete
revision 2 TP results are retained.

#### CI and original machine

The [PR workflow](../../../.github/workflows/build_and_test.yml)
includes x64 release PG17 without LFC and has no path condition on
this build job. Implementation, test and runner changes all reach
the same matrix for eligible PRs. The [local build workflow](../../../.github/workflows/_build-and-test-locally.yml)
enables testing and installs the binary targets from Cargo metadata,
including the [testing scanner](../../../safekeeper/Cargo.toml).
The unrestricted, unsanitized x64 release step uses tokio-epoll-uring.
The [runner](../../../scripts/ltap_phase4.py) now requires 18 physical
and five service cases. A static comparison matched the test functions
and rejecting each individual omission worked for both suites and the
manual migration selection. Manual migration requires a private handoff
path. It stays separate from the local CI process test.

The remote development branch still pointed to de8b218. The local
series and this delta have no hosted result. No push or hosted job
was initiated. Two read-only SSH attempts to check the original host
timed out before login. Its isolated service state remains unknown.

#### Revision 4 checks

Run c31c12 failed on cell 12 tick 5 at 1,006,575 µs, including
442,531 µs scanning and converting. The preceding five ticks took
955–992 ms. Over the first eleven cells, the cold median improved
36.10% against the stage. Process CPU changed −1.08% and write bytes
+1.53%. Initial validation still took about 400 ms on the failed
tick. Independent review accepted the [split schedule](../../rfcs/2026-12-31-ltap-boundaries.md#revision-4-split-planning-into-two-phases).
Verify both overlaps with barriers, the same checks, independent PIDs,
idle transactions, failure before fencing, and failure after fencing
without publication or leaked backends. Keep the C3 criteria unchanged.

The corresponding c31c9 passed with peak cold time 985,439 µs.
Service changes were −1.30% TPS and +8.50% P99 against Off and +2.06%
and −12.28% against SQLite. SQLite P99 exceeded Off by 23.68%.
Remaining standalone and functional runs in the x86-64 queue were
moved to revision 4 before starting. ARM64 ran physical and service
on revisions 2 and 3 with 18/18 and 5/5 on each.

#### Cross-host converter relocation

The [migration gate](../../../test_runner/regress/ltap-service.md#converter-migration)
c31dmigrate (ltap-6iki1rii, 74.123 s) passed 1/1 with both commands
exiting 0. The first peer launch selected the Poetry tool interpreter
and failed on importing psycopg2 before making any connection. With
the project interpreter, the peer connected within the original
175-second wait. The new SSH tunnel closed after completion.

The x86-64 driver published 22321120. On ARM64 the worker at epoch 2
published 22321720 with one scan, 600 WAL bytes, zero rereads and two
modified pages. Its scanner SHA-256 was
`2b5208f2a7d92b3855a0f52cc4d9e27ad766547175b94bd91e98e802b14bd717`.
The receipt matched the peer PID, digest and cut. The catalog manifest
digest was `8499432c58d1cba860deeef3dd0e2cff907fee0ead5fecb65c750f030804d0fc`.
The original writer was fenced and the pin survived GC. Epoch 3 on
x86-64 advanced to 22322392. Exact rows from both roots matched the
primary after each handoff. After release, GC removed two manifests
and five distinct keys, each confirmed missing with HTTP 404. A
second sweep removed nothing. This covers an immutable main mapping
and a surviving source and catalog, with one peer at a time.

#### Revision 5 checks

Revision 4 c31d12 failed at cell 12 tick 5 with 1,095,145 µs,
including 470,851 µs before closing the scan stack. Use scheduled_us
for the deadline because elapsed_us excludes waiting for outstanding
plans during stack teardown. Against c31stage12 the matching eleven
cells used 0.45% less Pageserver CPU and 2.28% more write bytes.
See [revision 5](../../rfcs/2026-12-31-ltap-boundaries.md#revision-5-use-the-same-planning-sequence-in-both-phases)
for the observed timing windows and hypothesis. Independent review
required all previous checks plus a per-PID check of lock acquisition
for planning and actual validation. Keep the same deadline, retry
interval, TPS, P99, sample count and write-cost checks.

Run c31d9 passed nine cells with a cold maximum of 943,618 µs.
Service TPS and P99 changes were +0.36% and −0.35% against Off
and +2.49% and −7.91% against SQLite. SQLite P99 was +8.21%
against Off. Physical and service passed 18/18 and 5/5 on ARM64.
The first two-host migration above also used revision 4. The general
Service path never enters the SQLite planning scope.

#### Revision 6 checks

Revision 5 failed tick 3 of the last cell in c31e12 at 1,162,732 µs.
The matching eleven cells used 1.73% less Pageserver CPU and 0.02%
fewer process write bytes than c31stage12. The matching SQLite
median fell 40.18%. This does not qualify a full rotation.
Independent review accepted one final [prefetch comparison](../../rfcs/2026-12-31-ltap-boundaries.md#revision-6-prefetch-the-two-final-catalog-reads).
Keep all revision 5 checks and require the original four live checks
and two discarded catalog SELECTs on six total connections per tick.
Check a schema change after the prefetch. Preserve partial results
and give the extended control its own verdict.

The preceding c31e9 rotation passed with a peak cold refresh of
803,023 µs. Service TPS and P99 changed −3.41% and +11.55% against
Off, +3.70% and −11.64% against SQLite. The four-scan control P99
was +26.24% against Off. On the separate standalone rotation
c31e6 it was +15.42%, down from +29.37% on c31stage6. The Off
median also moved from 1,069 to 1,174 µs (+9.82%). The raw SQLite
P99 changed from 1,383 to 1,355 µs (−2.02%). Do not attribute the
whole relative change to the reader. ARM64 revision 5 passed 18/18
physical and 5/5 service. Only the final revision was selected for
the full x86-64 functional suites.

### Final cold controls

Use the [same invocation and cold profile](../../../test_runner/regress/ltap-service.md#source-sessions-and-history).
In c31f9 (ltap-90f1fby2), all nine cells completed with 164,068 TP
samples. Each cell has ten scheduled ticks. All 30 SQLite and 30 Service
refreshes met the deadline. The three-cell medians and ranges are below.
TPS changes use signed differences, so a negative value is a loss.

| Arm | TPS (range) | P99 µs (range) | Scheduled median / peak µs | TPS vs Off | P99 vs Off |
| --- | --- | --- | --- | ---: | ---: |
| Off | 1876.7 (1866.3–1877.6) | 1067 (1062–1152) | — | — | — |
| SQLite | 1773.9 (1731.1–1818.8) | 1255 (1241–1400) | 356391.5 / 739331 | −5.48% | +17.62% |
| Service | 1820.1 (1798.1–1844.2) | 1176 (1136–1219) | 286194 / 392195 | −3.02% | +10.22% |

Service gained 2.60% TPS and reduced P99 by 6.29% relative to SQLite.
The maximum SQLite cell P99 was 1,400 µs. The median test passes
despite this variation. Compared with c31e9, the SQLite scheduled
median decreased 8.00%, TPS rose 0.41% and P99 fell 5.14%. Service
TPS and P99 moved −0.65% and +0.60%. Total Pageserver process CPU
fell 1.50% and write bytes stayed at 28,119,040.

The extended run c31f12 (ltap-r2qvdque) **failed**. In the final
SQLite cell, scheduled times in µs were 833240, 779386, 790776, 765073,
841037, 866980, 937349 and **1002000**. Tick 7 included 443907 µs
in the scan and conversion, leaving 558093 µs outside that measurement.
The first two attachment windows from the scheduled start took about
406 and 88 ms, including work before each response. The two post-scan
windows took about 11 and 7 ms. This tick read one CLOG segment and
performed four WAL scans. It reread 784848 bytes. The slowest Service
and prior ticks were 527841 and 576541 µs. No completed third SQLite
cell or full comparison exists. Retain this failure regardless of the
outcome of one additional identical twelve-cell run for variability.
Stop changing the order of the catalog reads.

Compare only matching completed cells of each stage and final pair.
These figures cannot qualify the incomplete rotations.

| Cells | Arm | TPS stage → final | P99 µs stage → final | Scheduled median ms stage → final |
| --- | --- | --- | --- | --- |
| 1–8 of 9 | Off | 1845.6 → 1876.7 (+1.69%) | 1156 → 1067 (−7.70%) | — |
| | SQLite | 1785.95 → 1774.95 (−0.62%) | 1322.5 → 1320.5 (−0.15%) | 545.27 → 334.05 (−38.74%) |
| | Service | 1860 → 1820.1 (−2.15%) | 1148 → 1176 (+2.44%) | 292.55 → 286.19 (−2.17%) |
| 1–11 of 12 | Off | 1859 → 1853.4 (−0.30%) | 1119 → 1134 (+1.34%) | — |
| | SQLite | 1784.8 → 1768.4 (−0.92%) | 1294 → 1316.5 (+1.74%) | 614.00 → 343.48 (−44.06%) |
| | Service | 1810.8 → 1862.8 (+2.87%) | 1227 → 1136 (−7.42%) | 355.95 → 372.64 (+4.69%) |
| | Prior | 1867.8 → 1859.3 (−0.46%) | 1133 → 1096 (−3.27%) | 330.45 → 327.15 (−1.00%) |

The eight-cell CPU total moved from 42.39 to 41.46 s (−2.19%).
Write bytes moved from 24,862,720 to 24,797,184 (−0.26%). For eleven
cells, CPU moved from 64.00 to 63.37 s (−0.98%) with 34,365,440
bytes in each run. Against the same eleven cells of c31e12, final
CPU rose 0.76%, write bytes rose 0.02% and the SQLite scheduled
median fell 6.48%. SQLite TPS fell 2.52% and P99 rose 4.44%.
These process counters exclude the incomplete last cell. They cannot
bound long-term compaction or total device writes.

#### Standalone SQLite

The original storage-tp suite c31f6 (ltap-bst1_48s) passed all six
cells, 112,377 samples and 30 refreshes. SQLite TPS was 1820.3
(1808.7–1882.5) versus 1894.4 (1884.6–1947.2) for Off, down 3.91%.
P99 was 1252 µs (1166–1408) versus 1064 (1054–1067), up 17.67%.
The scheduled median and maximum were 277836 and 491944 µs.

Against c31stage6, SQLite TPS rose 3.82%, P99 fell 9.47% and the
scheduled median fell 44.71%. Off TPS and P99 moved −0.44% and
−0.47%. Against c31e6, SQLite TPS rose 1.78%, P99 fell 7.60% and the
scheduled median fell 9.23%. Off TPS rose 2.51% and P99 fell 9.37%.
The three-cell median passed the original 20% check. Individual
cells still varied widely, including a 1408 µs P99. This short
standalone run does not reproduce the history of a twelve-cell run.

#### Integration checks

The final code ran on ARM64 with the standard filesystem engine.
Physical passed 18/18 in 131.419 s (ltap-wb1eivku) and service passed
5/5 in 177.340 s (ltap-mr3j5v_4). The service suite uses a separate
process for the second converter. The manual test follows below.

The following root commands passed on the final Python delta.

```sh
poetry run ruff format --check .
poetry run ruff check .
```

Running `poetry run mypy .` in the existing workspace stopped at two
unrelated copies of csn_horizon in ignored test output. With tracked
inputs and the two new Python modules in a clean directory and the
project environment, the same command passed all 377 files. An early
attempt with an extra runtime PyArrow path produced a no-any-return
diagnostic in unchanged ltap_scale.py at line 178. The clean check used
the project environment without that optional import path.

On x86-64, the focused identity regression c31fdirect passed 1/1 in
8.595 s. With the CI step's tokio-epoll-uring engine, c31fphysical
(ltap-3fao8uzv) passed 18/18 in 153.340 s. The test compares the old
nine fields, unsupported input rejection, backend counts and lock
order, idle handoff, both concurrent phases, primary error retention,
disconnection, publication refusal after DDL and a successful retry.

On the same engine c31fservice (ltap-xl2dt_m1) passed 5/5 in
190.825 s. The same-host converter took over in epoch 2, published
22321664 and returned control for epoch 3 at 22322280. The other
cases covered batch reads, publication and GC, restore and replica
SQL. For both architectures, collection and JUnit names agreed
exactly with no skips, retries or failures in either final suite.

#### Final cross-host run

The manual migration c31fmigrate (ltap-vbiun_xq) passed 1/1 in
56.104 s. Both processes exited 0 on the first attempt. The final
reader, service and migration code digests agreed across hosts.
The x86-64 driver and ARM64 peer used their native scanners. The
architecture, PID 585778, scanner digest, parent and cut in the
peer output matched the driver. The initial, remote and returned
cuts were 22321120, 22321720 and 22322336 in epochs 1, 2 and 3.
The peer scanned 600 WAL bytes in one pass with zero rereads and
two modified pages. The catalog manifest digest at epoch 2 was
`6857732b4174f3b05c391cf198d4a181e3af443f2c89fd2b023a02009c44f89b`.
The old writer failed, both roots matched the primary, GC preserved
the pin, and after release two manifests and five unreachable objects
were removed. Each GET returned HTTP 404. The next sweep was empty.
The private transfer file on the driver disappeared and the loopback
tunnel closed. The source, catalog, bucket and main mapping remained
in place throughout.

#### Reverse-order controls

The first 020ee86 rotation for each protocol preceded the corresponding
final run. They were separated by intermediate revisions. In chronological
order, c31stage9 preceded the first serial nine-cell trial and c31stage12
preceded the first serial twelve-cell trial. The six-cell baseline ran
after revision 4. The first full x86-64 functional suites ran after
the final performance runs. Each candidate first passed the focused
test on that host. ARM64 functional checks ran independently.

Reverse the order for the second comparison on the same host. For each
protocol run the identical candidate first and the unmodified stage
second, each on its own cluster, in order 12, 9, 6. Use the already
planned single repeat for 12. Compare only the common completed cells
of each pair. The three within-run rotations compare the arms. The two
between-run orders measure reproducibility across versions. Do not
pool samples across runs or replace a failure with a later success.

The second final twelve-cell rotation c31repeat12 (ltap-s9athb_o)
passed the Service runner with 220,956 samples. All 90 refreshes
finished within one second. The slowest cold SQLite tick left
27,763 µs of margin. Across the matching eleven cells of the two final
runs, the SQLite scheduled median changed from 343478 to 326672 µs
(−4.89%). CPU changed +1.01% and write bytes +0.75%.

| Arm | TPS (range) | P99 µs (range) | Scheduled median / peak µs | Service TPS vs arm | Service P99 vs arm |
| --- | --- | --- | --- | ---: | ---: |
| Off | 1899 (1817.5–1907.3) | 1119 (1070–1181) | — | −1.62% | +1.25% |
| SQLite | 1759.2 (1720.6–1839) | 1343 (1212–1378) | 408372.5 / 972237 | +6.20% | −15.64% |
| Prior | 1857.2 (1825–1877) | 1138 (1134–1144) | 323205 / 542118 | +0.60% | −0.44% |
| Service | 1868.3 (1855.2–1870.3) | 1133 (1117–1146) | 358011 / 521687 | — | — |

SQLite lost 7.36% TPS against Off and increased P99 by **20.018%**
(1343/1119 − 1). This exceeds the 20% limit for SQLite as a candidate
on this longer workload. The service-tp runner tests Service against
its controls. Its zero exit does not qualify SQLite independently,
and the initial deadline miss still blocks the extended comparison.

In cell 12 tick 7, the repeat took 968686 µs, including 481045 µs
in the scan and 487641 µs outside. Compared with the failed tick
the inner time rose 37138 µs and the remaining time fell 70452 µs.
At the peak on tick 9 the split was 480199 and 492038 µs. The combined
cost leaves little margin. A change to the final validation steps
alone cannot guarantee the deadline. The timings do not isolate a
single cause for run-to-run variation.

Stage run c31back12 (ltap-rbd0rwn1) failed at tick 0 of cell 12 in
1,177,040 µs. On the common first eleven cells, Pageserver CPU moved
from 64.63 to 64.01 s (−0.96%) and write bytes from 34,496,512 to
34,623,488 (+0.37%). The SQLite scheduled median decreased from
591331.5 to 326672 µs (−44.76%). The stage to final changes were
as follows.

| Arm | TPS | P99 µs | Scheduled median µs |
| --- | --- | --- | --- |
| Off | 1895.2 → 1899 (+0.20%) | 1086 → 1119 (+3.04%) | — |
| SQLite | 1802.4 → 1779.8 (−1.25%) | 1237.5 → 1295 (+4.65%) | 591331.5 → 326672 (−44.76%) |
| Service | 1824.7 → 1868.3 (+2.39%) | 1131 → 1133 (+0.18%) | 362400.5 → 358011 (−1.21%) |
| Prior | 1854.1 → 1857.2 (+0.17%) | 1108 → 1138 (+2.71%) | 330875.5 → 323205 (−2.32%) |

The second nine-cell rotation c31repeat9 (ltap-co1s3vbx) passed
with 166,901 samples and all 60 refreshes on time.

| Arm | TPS (range) | P99 µs (range) | Scheduled median / peak µs | TPS vs Off | P99 vs Off |
| --- | --- | --- | --- | ---: | ---: |
| Off | 1894.8 (1885.6–1926.5) | 1045 (1033–1068) | — | — | — |
| SQLite | 1781.4 (1774.3–1833.1) | 1247 (1220–1345) | 354286 / 694528 | −5.98% | +19.33% |
| Service | 1875.8 (1840.2–1878.4) | 1080 (1063–1123) | 280913.5 / 377858 | −1.00% | +3.35% |

Service gained 5.30% TPS and reduced P99 by 13.39% against SQLite.
Stage c31back9 (ltap-80ttg_2h) failed in cell 9 tick 2 at 1,265,044 µs.
For the first eight cells, Pageserver CPU moved from 43.86 to 42.19 s
(−3.81%) and write bytes from 25,190,400 to 25,260,032 (+0.28%).
Relative to the stage, Off TPS and P99 moved +0.26% and −1.04%,
SQLite +2.10% and −4.75% and Service +0.41% and −2.88%. The matching
SQLite scheduled median fell from 547283 to 309422.5 µs (−43.46%)
and Service from 291650.5 to 280913.5 µs (−3.68%).

The second standalone run c31repeat6 (ltap-365229ar) passed with
111,985 samples and 30 refreshes. Off TPS was 1906.1 (1904.2–1915.7)
and P99 was 1079 µs (1035–1079). SQLite TPS was 1813.9 (1813.7–1844.9)
and P99 was 1266 µs (1203–1280), changes of −4.84% and +17.33%.
Its scheduled median and maximum were 280534.5 and 511355 µs.
The stage also passed this time. In c31back6 (ltap-5ctojpd3), SQLite
P99 was 1226 µs against 1078 µs (+13.73%). This variation in the
baseline limits attribution of the first P99 improvement. Against
this second stage run, final Off TPS and P99 moved +0.49% and +0.09%,
SQLite −1.46% and +3.26%. The SQLite scheduled median decreased
43.18% from 493749.5 µs.

#### Final disposition

The remote test overlay contained 51 LTAP Python files matching the
stage and 53 matching the candidate, including the two new modules.
The candidate digests also matched on ARM64. The remote overlay
excluded unrelated tests. The nine installed PG and Neon binary
checks passed, as did the scanner and frozen publisher digest checks.
At 05:01 UTC on the replacement machine the serial run lock was free,
the migration files were gone, only SSH and DNS listeners remained
and there were no live test service processes. The forwarded local
ports had closed. This check does not establish the original host's
state.

C1 functional coverage and C2 migration passed. Both nine-cell and
standalone rotations passed on the candidate. C3, B5 and H4 remain
blocked by the extended deadline failure. The longer SQLite control
also exceeded the P99 limit on the complete repeat. Keep the cold
reader experimental. It adds catalog reads and raises the peak
number of source connections. The evidence covers the original
short workload and a fixed two-host mapping. Hosted CI and the
original host check remain open under C4. The server protocol,
PG build, tenant defaults and format are unchanged.

Independent review reproduced the original and reverse comparisons
from the saved samples, checked collection against JUnit, examined
the source digests, migration receipt and teardown records, and
verified the fourteen-file patch against 020ee86. The reviewer
confirmed the scoped functional passes and the remaining C3 and C4
blockers without rerunning the remote tests. Overall acceptance,
merge readiness and production readiness remain unestablished.

### Review hardening matrix

Use the reviewed revision 6 tree as the immediate control. The
original changes start at 020ee86. Do not change the seven lock
acquisitions, four independent checks, WAL format or catalog protocol.

* D1. Hold only the second advisory lock exclusively. Fail preparation
  and check connection closure and availability of the first lock
  before the enclosing stack exits. Exercise nested use and exhaustion
  without silent reconnection. Retain the physical suite's success,
  DDL, error precedence, disconnect and retry checks.
* D2. Reject duplicate nodes per role before catalog access and an
  invalid destination before cluster setup. Check the local child with
  a fixture-resolved binary directory, empty and explicit scanner
  settings, and a round trip with a native scanner on another host.
* D3. Compare the same negative cases before and after repair. Run
  physical and service on the replacement host, check collection,
  JUnit, Python checks, docs, teardown and independent acceptance.
  The repair does not target TP performance. Prior measurements
  describe revision 6 only. The extended comparison remains open.

#### Negative controls and repair

On 2026-12-31 the control was the reviewed revision 6 overlay on
020ee86. The six Python files touched by this follow-up were compared
by SHA-256 between the local sources and the test copies. The harness
and the dedicated `testing` build use the same replacement host as
the preceding tests. Use PG17.5, release, LFC off and zero retries.

* With the original migration test and no `NEON_BIN`, h31noenv failed
  with `KeyError: 'NEON_BIN'` in the local peer. The pytest fixture
  had already located the build, but the child lacked the variable.
  With `LTAP_WAL=''`, h31empty failed in the initial publication
  with an empty executable name (errno 13), before the peer could
  calculate its scanner digest. Each invocation exited 1.
* The new tests over the original implementation, h31red, failed
  2/2. Under contention for the second advisory lock, the first
  transaction lock had been acquired and the connection was still
  open when preparation returned an error. A failed try-lock returns
  false without aborting the transaction. A PostgreSQL statement
  error need not retain those locks. The second test observed a
  registration error for duplicate Pageserver IDs, proving that the
  old peer had reached the catalog lookup.
* The old migration CLI accepted a missing parent and a dangling
  symlink as far as build checks in a deliberately empty installation.
  The repaired CLI returned 2 before creating the test output for
  both inputs, a relative path and an existing file. The occupied
  entries remained intact.

The focused command for h31both used the project's standard target
layout, the phase four dependencies and `LTAP_WEED`. Run from the
repository root with the PG17 release environment.

```sh
env -u NEON_BIN LTAP_PHASE4=1 LTAP_SERVICE=1 LTAP_WAL='' \
    ./scripts/pytest -n 0 --reruns 0 -o xfail_strict=true \
    test_runner/regress/test_ltap_migrate.py::test_ltap_migrate -ra
```

With the repair, h31both passed 1/1 in 49.100 s, including a real
publish, a local process takeover and return. The peer scanner
digest matched the installed release helper. Both the digest check
and the actual WAL execution now use the same scanner selection.
The test also covers an explicit relative path and a command on PATH.
The remote peer continues to require its own local `NEON_BIN`.

#### Functional checks after the review

Run the [phase four](../../../test_runner/README.md#ltap-phase-four)
physical and service suites with the pinned object server and an
explicit `LTAP_WAL`. ARM64 used std-fs. The x86-64 runs used
tokio-epoll-uring. The new assertions run inside the two existing
mandatory tests. The collection checker rejected every single-case
omission in the 18 physical, five service and one manual selection.

The physical test holds advisory key 1 until the failed reader has
closed, then obtains key 0 exclusively under a five-second lock
timeout while the outer stack is still alive. It also rejects nesting
with and without a parent, switching an active cold reader to pooled
sessions and consuming more than the planned connections. No fallback
connection may open. The migration test distinguishes a duplicate ID
in each role from an invalid registration and checks that the epoch
and head remain unchanged. It also checks CLI preflight and scanner
selection before running the local peer.

| Host | Suite | Result directory | Tests | JUnit seconds |
| --- | --- | --- | ---: | ---: |
| ARM64 | physical | ltap-l7r6t4db | 18/18 | 158.872 |
| ARM64 | service | ltap-8f13kkpt | 5/5 | 183.290 |
| x86-64 | physical | ltap-6a7nxfqc | 18/18 | 153.420 |
| x86-64 | service | ltap-lw1fxoem | 5/5 | 196.325 |
| x86-64 | incremental | ltap-3_4ge4mi | 10/10 | 183.310 |
| x86-64 and ARM64 | migrate | ltap-be4b8sok | 1/1 | 59.129 |

The [phase three](../../../scripts/ltap_phase3.py) incremental suite
ran because scanner selection is shared. It and the manual migration
used std-fs on the driver. The peer used its own ARM64 scanner.
All post-repair collections matched JUnit with no skips or retries.
The manual driver and peer exited 0. Epochs 1, 2 and 3 published
22329392, 22329992 and 22330608 respectively. The receipt agreed
on the peer PID, scanner digest and cut. The peer scanned 600 WAL
bytes once, modified two pages and reread zero bytes. After pin
release the driver checked HTTP 404 for all five retired objects.
The private handoff and tunnel were removed. At 07:39 UTC the run
lock was free and no live test services or test listeners remained
on the replacement host.

Ruff formatting and lint passed from the repository root. The
workspace mypy run encountered the pre-existing duplicate csn_horizon
modules in ignored output. A clean copy of the tracked Python inputs
and both new modules passed mypy on 377 files. The documentation
examples passed shell syntax checks. The two patch scopes were
checked for whitespace and replayed against their respective inputs.
This follow-up targets failure cleanup and configuration validation.
The TP rotations were not repeated. Neither the extended deadline
failure nor the hosted CI and original machine checks are closed.

Independent review checked the full delta and the follow-up patch,
replayed the recorded results, matched JUnit to the required suite
selections, and confirmed the failure controls and cleanup. It did
not rerun the remote tests. The regular CI runner sets NEON_BIN, so
the unset case relies on the focused command above. Hosted timing
against the 20-minute job step remains unverified.
