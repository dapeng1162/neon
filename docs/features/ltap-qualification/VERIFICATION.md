# LTAP qualification evidence

## Matrix fixed before implementation

All integration cases use release testing builds on Linux, PG17.5,
isolated new tenants and loopback services. The dedicated PG17 x64
release job runs scripts/ltap_phase4.py through scripts/pytest,
one serial collection and JUnit check per suite. Require exact node
sets, no skips, errors, failures, missing or extra cases.

| ID | Required inputs, observable path and falsifiers | State |
| --- | --- | --- |
| R1 | Deferred replica with shared cache, two held slots plus native overflow, cancel, DuckDB low-memory error, PG temp file refusal. Check same-snapshot results, reservation, slot release, no post-start retry and healthy reuse. | PASS |
| R2 | Pause replay around committed change, DDL conflict with blocked statement and conflict counter, cold restart, distinct same-history primary after old writer exit. Prove replica identity and ordered rows before/after barriers. | PASS |
| S1 | Two live shards, two range leaves, 100,000 rows with duplicates, 10,000 or more changed in one transaction including cross-leaf movement. Independent expected bag and self-join, old reader, reject 120,001 rows or over 64 MiB, check stable shard generations and pre-snapshot DDL exclusion. | PASS |
| S2 | Add default column, reject old registration, rebuild and verify old and new rows on fresh UUID, preserve pinned old version. Record bootstrap separately and each commit through external visibility including failure. | PASS |
| M1 | Independent destinations, fail a catalog request, advance the peer, recover and reconcile lost acknowledgement, verify stopped-source read. Preserve samples including pending and outages. | PASS |
| M2 | Multi-file to fewer files at identical progress, live pin and staged attempt block cleanup, real expiry and reachability-based deletion after release, foreign and retained files survive. Reject wrong owner and unresolved old head. Prove compaction identity beyond equal progress. | PASS |
| Y | Y registration at 32 pages and 1024 rows, staged retry, changed history refused and verified new-UUID rebuild, old generation still readable. | PASS |
| J | Phase four joint campaign below, positive and mutated replay with wrong build, path, counts or layout. Verify SQL benefit separately. | PASS |
| O | Check architecture and runbook links, CI workflow and selection for test, driver and fixture only, full Ruff and mypy, diff including additions. | PASS locally with workspace caveat |
| V | Independent review against d515443 and all requirements. Distinguish execution from review of logs and blocked environments. | PASS for the experimental scope on both hosts |

## Performance protocol

Before timing require the functional gates. Keep the C4 fixture
(256 MiB primary, ff30, single tenant, one Pageserver and Safekeeper,
fsync off, checkpoint distance 8 MiB, no long writer). For the four
serial rotations of ABHIJ, A uses b3df668, B and the experiments use
d515443 services unchanged by this fixture-only work. H uses the private
deferred replica, I uses Y (32 pages, 1024 rows), J uses both. Four
clients, 100,000 accounts, 250 warmup transactions each, 60 s, six
100-row transactions on 6400 items and 120 scheduled reports over
65536 facts. Same release settings, host and input in every cell.
Keep raw samples, medians and ranges over four blocks. Compare TPS
and ingest bytes/s (higher), WAL bytes/commit, P50/95/99 (lower)
for H/I/J separately against A and B. Compare J's median report and
visibility latency with H and I respectively. Reject over 20% loss on
any gate. Reject missing visibility and each result over 30 seconds,
record P50/95/99, max, count and outages. Require J overlap on every
event. Run the matching deferred native and accelerated report controls
separately via a stage-specific shared benchmark. Rotate ABPS for four
blocks on the same revisions as above, native A/B, private P and shared
S. Preserve all shared gates. Also gate first, independent, warm and
post-change latency for P against A and B at 20%, require strictly faster
warm medians for P and S against both native controls. Retain C1 as open.
Record acks before capture and preserve pending samples on failures.
Report expanded full-copy costs separately. Never generalize Y timings
to other profiles, layouts, durability or source classes.

## Design review

Independent verifier accepted R1/R2 in v1 and all tasks in v2 before
their implementation. V2 addresses delayed commits after an apparent
failure, partition DDL preceding snapshot acquisition, concrete limits,
unobserved failures and the old 0ffd47b service revision in legacy replay.
The design review confers no functional or deployment approval.

## Evidence and final assessment

### AArch64 environment and reproduction

Series on top of d515443, 2026-12-23 UTC. Single openEuler 24.03
AArch64 host, cgroup quota equivalent to ten CPUs and 14 GiB memory,
Python 3.11.6, release Neon with testing enabled, Cargo release debug
information disabled, PG17.5 at 1e01fce with -O2, std-fs Pageserver.
Two separate service builds at the revisions in [PLAN](PLAN.md),
one common B PG installation and the B testing WAL helper. Each
campaign manifest records executable identities and source hashes.
The changes are confined to test drivers, fixtures, CI and documentation.
No service, PG, WAL, disk or extension implementation changed.

Use the [clean setup and commands](../../../test_runner/README.md#ltap-phase-four).
This run used an isolated checkout with the candidate files overlaid,
loopback proxy bypass and a process reaper. The additional wheels came
from the pinned list. All functional runs collected and executed the
same exact sets with release-pg17-std-fs and no retries or skips.
The run names below identify temporary test artifacts relative to
TEST_OUTPUT. Preserve the complete campaign directory for offline replay.
For functional runs inspect collection.txt, results.xml and each
test directory's visibility.json where applicable.

### Functional evidence

| Command after scripts/ltap_phase4.py | Run | Executed | Result |
| --- | --- | --- | --- |
| --suite replica | ltap-p_jfsdwt | 3/3 | PASS, 22.56 s |
| --suite physical | ltap-njfo6pr3 | 1/1 | PASS, 10.38 s |
| --suite scale | ltap-6z4iv6ok | 4/4 | PASS, 34.55 s |

R1 and R2 checked the native execution snapshot reference, actual DuckDB
inputs, two owners, native overflow, cancel, timeout, engine memory error,
PG disk sort refusal and recovery. A replayed DDL lock conflict increased
the conflict counter. The surviving replica saw the old value while
paused and the new value after the barrier. A cold restart and a
controlled replacement of the sole writer on the same history both passed.

S1 proved both shards grew. The first export after a 10,000-row move
saw version 1 even though an independent equal-count update committed
between preflight and scan. The next export saw version 2. The original
reader kept its complete ordered bag. The two oversized initial loads
made no REST commit. S2 rejected the stale schema and rebuilt a fresh
UUID with stored and defaulted values. M1 kept a peer advancing through
a real 503, reconciled a lost reply, then read both heads after abandoning
both owners and stopping the primary. M2 compacted two files to one.
It rejected early cleanup, survived a lost expiration response and an
interrupted delete pass, then removed two expired files and an orphan.
It retained the foreign object and current data, including an empty
image. An ambiguous write with the old head visible required a rebuild.

Y verified actual 1,024-row groups plus tails. A staged failure left
the old head visible. Retry preserved the other group. After restarting
the primary mid-publication, the old source history was refused twice.
A new registration and UUID passed initial and incremental reads.
The previous generation remained readable.

All times below are milliseconds. Bootstrap includes registration and
first verified read for full copies. Commit samples include queueing,
retry and rebuild. Percentiles use nearest rank within each table.
All 11 commits had a fresh read, zero pending and zero over 30 s.
The isolated catalog outage lasted 531.565 ms through recovery.
The other rows recorded no unavailable interval. Failure injection
during staging or restart elapsed inside the corresponding sample.

| Case | Bootstrap | Samples in commit order | P50 | P95 / P99 / max |
| --- | ---: | --- | ---: | ---: |
| Two shards, 100,000 rows, 13 files | 1151.980 | 1479.947, 1964.111 | 1479.947 | 1964.111 |
| Schema | 348.506 | 304.281, 249.762 | 249.762 | 304.281 |
| Catalog failure | 335.632 | 531.607 | 531.607 | 531.607 |
| Independent peer | 299.139 | 256.674 | 256.674 | 256.674 |
| Maintenance | 370.488 | 355.806, 457.418 | 355.806 | 457.418 |
| Y retry, rebuild, next change | separate joint control | 1009.826, 1702.502, 621.846 | 1009.826 | 1702.502 |

### Final full-copy assertion and negative control

An isolated mutation changed only the export isolation level to READ
COMMITTED. The first attempt timed out in Python's difflib formatting
the difference between 100,000-row results. The final assertion checks
the snapshot ID, length and every ordered row, stopping with a bounded
preview at the first difference. With that assertion the same mutation
in ltap-4b0cnti1 failed at row 50,001, where version 1 expected
`moved/v0/0` and received the later `late/moved/v0/0`. Teardown
also rejected both pending samples. A complete rerun with the exact
candidate restored passed 4/4 in 35.21 s in ltap-lwe0rnc5. The earlier
scale measurements above describe the version before this diagnostic
change. The final run had eight observed commits, no pending or breached
limits and a 516.211 ms catalog outage. Independent review confirmed
the first mismatched row, the bounded diagnostics and the restored run.

| Final case | Bootstrap ms | All commit samples in order, ms | P50 ms | P95 / P99 / max ms |
| --- | ---: | --- | ---: | ---: |
| Export | 1090.289 | 1636.500, 2065.937 | 1636.500 | 2065.937 |
| Schema | 329.415 | 314.880, 259.977 | 259.977 | 314.880 |
| Catalog failure | 343.333 | 516.250 | 516.250 | 516.250 |
| Independent peer | 288.681 | 249.482 | 249.482 | 249.482 |
| Maintenance | 386.463 | 337.809, 462.606 | 337.809 | 462.606 |

### SQL benefit

The [SQL campaign](../../../test_runner/performance/ltap-shared.md#phase-four-benefit-check)
passed. The BPS smoke run shared-39els8me rejected 36 corrupt samples
and checked the exact threshold and missing benefit. The full run
shared-nkiosmk5 and its offline replay both exited 0. All 16 cells,
20 comparisons and four strict benefit checks passed. Per-cell data
are in each arm's shared.json and summary.json contains the four
measurements per metric in block order. Times are medians [min, max]
in milliseconds. Positive changes mean slower.

| Metric | Native A | Native B | Private P | Shared S |
| --- | --- | --- | --- | --- |
| First | 153.92 [145.57, 172.29] | 148.72 [145.56, 169.72] | 57.03 [48.72, 66.82] | 51.07 [50.57, 58.17] |
| Independent | 130.50 [128.78, 130.90] | 129.27 [128.48, 134.33] | 31.06 [30.92, 33.95] | 30.67 [28.47, 32.97] |
| Warm | 128.87 [128.27, 132.98] | 130.97 [128.52, 148.57] | 7.54 [7.30, 7.91] | 7.57 [7.34, 8.45] |
| Changed | 130.21 [130.01, 133.38] | 132.49 [129.61, 136.36] | 10.43 [10.29, 10.67] | 10.24 [10.17, 11.04] |

| Change (%) | P/A | P/B | S/A | S/B | S/P |
| --- | ---: | ---: | ---: | ---: | ---: |
| First | -62.95 | -61.65 | -66.82 | -65.66 | -10.45 |
| Independent | -76.20 | -75.98 | -76.50 | -76.28 | -1.26 |
| Warm | -94.15 | -94.24 | -94.13 | -94.22 | +0.35 |
| Changed | -91.99 | -92.13 | -92.14 | -92.27 | -1.82 |

Native reads touched 393 fact heap blocks per statement. Both accelerated
modes avoided those reads when warm and refreshed 128 blocks after a
change. Only S also avoided fact heap reads in the next session. It
reserved 2,384,816 bytes. Its 0.026 ms warm increase over P lies inside
the observed variation. These runs cannot isolate a cause for that
small difference or establish a warm benefit from sharing itself.

### Failed and superseded attempts

The first setup attempts encountered HTTP proxy routing for local
services, unreaped orphan postmasters and overlapping port allocations.
Those runs are invalid. The first transition assertions expected a
clean refresh immediately after writer replacement. Ordinary commits
left an XID gap. The test now holds a real pending transaction, requires
partial refresh, closes it, emits a running-transactions record at a
checkpoint, proves replay and requires another refresh and cache hit.
The earlier four-case scale run ltap-aazg1016 is superseded by the
stronger S1/M1/M2 cases above.

The first joint smoke attempt coexist-pb99g7ul failed in H1. The raw
wall-to-monotonic offset stepped by about -1,678 and +1,400 microseconds.
No comparison uses that attempt. On Linux the pinned PG17 pgbench
samples epoch_shift once at startup and timestamps transactions using
the monotonic clock. The [phase four protocol](../../../test_runner/performance/ltap-coexist.md#phase-four-joint-stream)
now checks independent brackets around startup and reconstructs the
same fixed-offset time domain. The original wall readings remain
available for diagnosis and lease validation. A pause between the
two internal pgbench clock calls or opposing steps during startup
cannot be observed directly from outside that process.

### Regression and CI coverage

* Both open-table cases passed on a complete rerun of
  `./scripts/ltap_prototypes.py --suite open` in
  prototypes-3odp114f/ltap-oqk21m5g (76.23 s). A previous attempt
  had a setup error from a socket lock left by a terminated test
  postmaster. The obsolete fixture sockets were retired after checking
  their original data directories and process states. The first attempt
  does not count. A separate smoke invocation with unreadable copied
  scripts never started and is also excluded.
* The existing incremental suite passed all ten cases including both
  history rebuilds, native Iceberg reads and the final 60-second idle
  interval. Run `./scripts/ltap_phase3.py --suite incremental` with the
  optional wheels and standard PG prefix. The local run ltap-zn2a4tyx
  finished in 160.18 s.
* Both workflows parsed, and the new step passed `bash -n`. The
  [caller](../../../.github/workflows/build_and_test.yml) selects the
  local job by run kind, independent of file filters. A change only to
  a fixture, regression or driver follows the same route on a regular
  PR. The [local job](../../../.github/workflows/_build-and-test-locally.yml)
  builds testing binaries including ltap_wal. The release x64 PG17
  without-LFC matrix entry with default selection and disabled
  sanitizers runs the three suites, both smoke profiles and negative
  replays. It enables the required LFC fixture explicitly. This covers
  functional paths. The full rotated campaigns remain separate.
  The hosted job has not run. The separate x86-64 run below uses
  the same Pageserver I/O backend.
* `poetry run ruff format --check .` and `poetry run ruff check .`
  passed. `poetry run mypy .` in the original workspace encountered two
  pre-existing modules named csn_horizon under ignored tmp_check.
  The clean checkout passed unfiltered mypy for 346 files. The original
  workspace also passed `poetry run mypy --exclude '^tmp_check/' .`.
  No Rust or PG code changed. Core and broad Rust regression suites
  were outside the tested scope.

### Joint stream

The [phase four commands](../../../test_runner/performance/ltap-coexist.md#phase-four-joint-stream)
passed on the candidate. The four-arm smoke run coexist-xr3x_s0x
rejected 97 corrupt observations. The full run coexist-n5vsat7c
and its offline replay returned 0 with 38/38 comparisons within budget.
Order was ABHIJ, BHIJA, HIJAB and IJABH. All 20 cells ran separately
and logged a total of 6,041,051 timed pgbench transactions. The H and
J cells completed 960 scheduled reports. Each of the 24 J updates
had a three-way intersection through catalog commit. In each arm
directory retain the pgbench commands and txn log, collection, JUnit
and coexist.json, plus visibility.json and archived Parquet for I/J.
The summary contains per-block samples, startup costs and overlap
witnesses. A and B include the same six changes to the source relation
as every other arm. They have no analytical consumer.

Values are four-block medians [min, max]. Ingest is decimal MB/s
computed from WAL bytes through Pageserver catch-up. Report and
visibility use within-cell medians before aggregation. Bootstrap is
diagnostic and separate from commit visibility.

| Metric | Pure A | Pure B | H, reports | I, Y | J, both |
| --- | --- | --- | --- | --- | --- |
| TPS | 5187.09 [5173.27, 5223.46] | 5148.48 [5134.75, 5158.55] | 4813.59 [4771.14, 4825.25] | 5198.67 [5175.64, 5205.66] | 4827.35 [4801.38, 4869.55] |
| P50 µs | 748 [743, 750] | 749.5 [749, 752] | 800.5 [800, 802] | 745.5 [744, 747] | 798.5 [796, 801] |
| P95 µs | 959.5 [946, 964] | 971.5 [964, 977] | 1053 [1046, 1062] | 965.5 [959, 971] | 1056 [1042, 1065] |
| P99 µs | 1097.5 [1081, 1116] | 1140 [1121, 1175] | 1236.5 [1236, 1297] | 1117 [1111, 1135] | 1242.5 [1201, 1328] |
| WAL B/commit | 379.363 [379.347, 379.393] | 379.317 [379.304, 379.334] | 379.325 [379.316, 379.344] | 379.012 [379.003, 379.027] | 379.060 [379.056, 379.069] |
| Ingest MB/s | 1.967 [1.962, 1.981] | 1.952 [1.947, 1.956] | 1.825 [1.809, 1.830] | 1.970 [1.961, 1.973] | 1.829 [1.820, 1.846] |
| Report ms | – | – | 10.443 [10.195, 10.555] | – | 10.107 [9.834, 10.258] |
| Visibility ms | – | – | – | 903.47 [862.32, 923.39] | 1030.37 [961.08, 1128.59] |
| Bootstrap ms | – | – | – | 968.78 [929.55, 986.56] | 977.40 [934.85, 1005.18] |

Positive percentages indicate a throughput loss or an increase in
latency or WAL per commit. J/H report latency changed by **-3.21%**.
J/I visibility increased **14.05%**. Both gates passed individually.

| Degradation (%) | H/A | H/B | I/A | I/B | J/A | J/B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| TPS | +7.20 | +6.50 | -0.22 | -0.97 | +6.94 | +6.24 |
| P50 | +7.02 | +6.80 | -0.33 | -0.53 | +6.75 | +6.54 |
| P95 | +9.74 | +8.39 | +0.63 | -0.62 | +10.06 | +8.70 |
| P99 | +12.67 | +8.46 | +1.78 | -2.02 | +13.21 | +8.99 |
| WAL B/commit | -0.01 | +0.00 | -0.09 | -0.08 | -0.08 | -0.07 |
| Ingest | +7.21 | +6.50 | -0.15 | -0.92 | +7.00 | +6.28 |

Nearest ranks below pool all individual acknowledgements by arm.
All 48 samples completed with zero breaches, pending commits or
unavailable intervals. The maximum deadline applies per sample.

| Arm | Count | P50 ms | P95 ms | P99 ms | Maximum ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| I | 24 | 897.987 | 1116.099 | 1120.593 | 1120.593 |
| J | 24 | 1019.832 | 1296.181 | 1344.762 | 1344.762 |

The TP losses tracked the replica arms H and J. WAL per commit
changed by less than 0.1%, so ingest followed TPS. Grouping the raw
transactions by whether their completion fell inside a report's
projected start/end interval gave per-cell P99 ranges of 1,525–3,689 µs
inside and 1,192–1,305 µs outside. Only about 2% of transactions
finished during a report. The increased latency also outside those
windows is consistent with additional replication work. The controls
cannot isolate CPU scheduling from WAL replay and other shared resources.

For I and J the respective pooled median source rows read were both
1,398 and median Parquet output was 12,052 bytes. Median elapsed
time to catalog commit rose from 845.09 to 967.80 ms. Static endpoint
startup rose from 283.15 to 336.59 ms, including a change in median
compute-reported base backup time from 174.5 to 240.5 ms. Median WAL
decoding stayed near 26 ms. These observations locate part of the added
cost before catalog commit. Component medians are not additive.

### AArch64 independent review and decision

An independent reviewer checked the complete series from d515443,
the [operational matrix](../../ltap.md#phase-four-qualification), workflow
selection and the exact functional collection and JUnit records.
The reviewer executed both full replays and both smoke negative suites.
Independent recomputation covered every timed pgbench record, all 960
reports, 48 visibility observations, the per-version Parquet rows for
56 publication states and 24 three-way intersections. SQL timings and
all 58 relative comparisons agreed with the summaries. The reviewer
also rejected missing, repeated, skipped, failed and errored functional
cases in altered evidence. Cluster execution was performed by the lead.
These were series checks on the working tree. No commit-level CI result
or human merge approval is implied.

Local evidence is limited to the stated combinations. The full-copy
path has functional and per-commit evidence under controlled writers
and fixed placement. It has no mixed-load performance qualification.
The joint stream exercises Y and private reports with fsync disabled.
The shared image has separate SQL and recovery evidence. The sustained
[low-XID issue C1](../../ltap.md#sustained-writes-with-a-long-transaction)
remains open. Re-run with the intended durability, failure domains,
engine versions, writer concurrency, placement changes and retention
window before considering deployment. No automatic writer election,
distributed cleanup, uncoordinated writes or production availability
commitment follows from these tests.

## Replacement x86-64 ECS run

### Environment and controls

Fresh instance, 2026-12-23 UTC. Ubuntu 26.04.1, Linux 7.0.0-44,
Xeon Platinum 8369B, 16 vCPUs on eight cores, 61 GiB RAM. The unprivileged
test account used loopback services, Python 3.11.18, Poetry 2.1.3,
the locked test dependencies and the same optional wheels by version.
The Pageserver startup logs report `TokioEpollUring`. All tests select
`release-pg17`. Results are separate from the AArch64 measurements.

The [build procedure](../../../test_runner/README.md#ltap-baseline)
used independent release testing targets for the two source revisions
in [PLAN](PLAN.md), Rust 1.88.0 and `CARGO_PROFILE_RELEASE_DEBUG=0`.
Both use the same B PG17.5 installation, WAL proposer library, testing
WAL helper and separate replica prefix. The PG17 gitlink, sources and
banner agreed with the version table. The candidate code and workflow
were checked by SHA-256 against the working tree before execution.
The build used `CFLAGS=-std=gnu17` with GCC 15. The first extension
build stopped when PGXS passed its variable-length array warning
policy to jemalloc. Setting
`CFLAGS_x86_64_unknown_linux_gnu="-std=gnu17 -Wno-error=vla"`
for Cargo's native dependencies resolved the build error. No changes
to the PG sources, test assertions or acceptance limits were needed.

The isolated READ COMMITTED negative control ran during the A build.
Its timings are excluded. In ltap-pcinw681, the export failed at
row 50,001 with `late/moved/v0/0` in place of `moved/v0/0` and teardown
rejected two pending commits. The other three cases passed. This
reproduces the isolation error independently of the first host.

### ECS functional evidence

After both builds finished, the unmodified candidate ran serially.
The same collection and JUnit checks passed, with no skips, errors,
failures or retries. All 12 Pageserver starts in the three suites
used the requested I/O engine.

| Suite | Run | Executed | Result |
| --- | --- | ---: | --- |
| Scale and maintenance | ltap-qrsiifnn | 4/4 | PASS, 47.17 s |
| Physical Y recovery | ltap-chghmfbl | 1/1 | PASS, 13.64 s |
| Replica faults | ltap-osb5_79a | 3/3 | PASS, 26.57 s |

The two-shard export produced 13 files and preserved the ordered
100,000-row image across the interleaved update. The next read
matched the new version. During the injected catalog failure the
peer continued publishing. The affected table recorded a single
1,188.346 ms outage through recovery. All 11 commit samples completed
within 30 seconds, with zero pending and no other outages.

| Case | Bootstrap ms | All commit samples in order, ms | P50 ms | P95 / P99 / max ms |
| --- | ---: | --- | ---: | ---: |
| Export | 2135.802 | 3047.820, 3706.388 | 3047.820 | 3706.388 |
| Schema | 714.360 | 709.958, 672.286 | 672.286 | 709.958 |
| Catalog failure | 696.236 | 1188.415 | 1188.415 | 1188.415 |
| Independent peer | 677.480 | 559.577 | 559.577 | 559.577 |
| Maintenance | 900.272 | 842.024, 1179.155 | 842.024 | 1179.155 |
| Y retry, rebuild, next change | separate joint control | 1308.660, 2771.860, 657.456 | 1308.660 | 2771.860 |

The following adjacent suites passed under the standard PG prefix.
Their measurements do not enter the performance comparisons.

| Invocation | Run | Executed | Result |
| --- | --- | ---: | --- |
| `scripts/ltap_phase3.py --suite incremental` | ltap-4wcyoe76 | 10/10 | PASS, 186.36 s |
| `scripts/ltap_prototypes.py --suite open` | prototypes-mt3er072/ltap-_vxg24fo | 2/2 | PASS, 79.16 s |
| `scripts/ltap_baseline.py` | ltap-cwsh7u1f | 5/5 | PASS, 21.56 s |

### ECS SQL benefit

The smoke run shared-z9ppmoy3 rejected 36 corrupt observations.
Full run shared-wneabu9r used ABPS, BPSA, PSAB and SABP. All 16 cells,
20 comparisons and four strict warm benefit checks passed, including
offline replay on the other host. The same definitions and commands
apply as in [SQL benefit](#sql-benefit). Values are medians [min, max]
in milliseconds.

| Metric | Native A | Native B | Private P | Shared S |
| --- | --- | --- | --- | --- |
| First | 362.017 [357.639, 378.395] | 363.214 [357.658, 368.560] | 185.313 [177.973, 190.044] | 184.013 [179.435, 188.579] |
| Independent | 254.590 [251.329, 258.049] | 252.104 [251.353, 253.266] | 66.194 [64.963, 67.455] | 62.055 [60.835, 63.481] |
| Warm | 253.182 [251.391, 256.171] | 253.399 [250.664, 256.229] | 17.825 [17.293, 18.407] | 17.505 [17.227, 17.843] |
| Changed | 253.583 [252.494, 255.986] | 253.094 [250.535, 255.657] | 20.125 [18.159, 20.735] | 19.608 [19.442, 19.945] |

| Change (%) | P/A | P/B | S/A | S/B | S/P |
| --- | ---: | ---: | ---: | ---: | ---: |
| First | -48.81 | -48.98 | -49.17 | -49.34 | -0.70 |
| Independent | -74.00 | -73.74 | -75.63 | -75.39 | -6.25 |
| Warm | -92.96 | -92.97 | -93.09 | -93.09 | -1.80 |
| Changed | -92.06 | -92.05 | -92.27 | -92.25 | -2.57 |

Every native statement touched 393 fact heap blocks. Both accelerated
arms avoided fact heap reads when warm and refreshed 128 blocks after
the change. Only S avoided the 393-block rebuild in the independent
session, with a 2,384,816-byte reservation. The independent session
was 6.25% faster than P. The warm P and S ranges overlap.

### ECS joint stream

Smoke run coexist-mto45qmk completed BHIJ. The negative replay rejected
97 corrupt samples. The full comparison uses the same
[joint protocol](#joint-stream) and the same order of rotations as
the AArch64 run. The raw archives are separate. After each JUnit file
closed, a low-priority copy of the completed cell ran between timed
intervals to preserve the evidence on the ephemeral host.
The final H4 copy hit the five-second transfer limit. A separate
sync after the campaign completed recovered the full original log.
This did not require rerunning or replacing a measurement.

Run coexist-phmvqb4z completed 20 cells, 14,452,624 timed transactions
and 960 scheduled reports. All 38 comparisons passed. Values are
four-block medians [min, max]. Report and visibility use within-cell
medians. Ingest is decimal MB/s.

| Metric | Pure A | Pure B | H, reports | I, Y | J, both |
| --- | --- | --- | --- | --- | --- |
| TPS | 12421.95 [12321.93, 12543.60] | 12490.70 [12473.80, 12538.82] | 11562.18 [11521.33, 11634.10] | 12346.02 [12262.14, 12373.59] | 11373.42 [11364.41, 11480.43] |
| P50 µs | 314 [311, 317] | 312 [311, 313] | 336 [334, 337] | 315.5 [315, 318] | 341 [337, 341] |
| P95 µs | 382.5 [379, 385] | 380 [377, 380] | 410 [408, 412] | 387 [386, 390] | 420.5 [417, 422] |
| P99 µs | 426.5 [423, 431] | 424.5 [421, 425] | 461.5 [459, 464] | 433.5 [432, 438] | 475 [473, 478] |
| WAL B/commit | 378.218 [378.217, 378.222] | 378.225 [378.214, 378.233] | 378.237 [378.234, 378.244] | 378.182 [378.180, 378.187] | 378.219 [378.214, 378.222] |
| Ingest MB/s | 4.697 [4.659, 4.743] | 4.723 [4.717, 4.741] | 4.368 [4.314, 4.399] | 4.668 [4.636, 4.678] | 4.301 [4.290, 4.341] |
| Report ms | – | – | 25.136 [24.873, 25.416] | – | 25.456 [25.185, 25.643] |
| Visibility ms | – | – | – | 1950.78 [1927.03, 2113.51] | 1917.67 [1844.02, 1933.92] |
| Bootstrap ms | – | – | – | 1338.51 [1254.08, 1390.41] | 1383.12 [1349.29, 1409.45] |

Positive values are losses. J/H report latency changed by **+1.28%**
and J/I visibility by **-1.70%**. Both changes fall within overlapping
ranges. The largest regression was **+11.90%** for J/B P99.

| Degradation (%) | H/A | H/B | I/A | I/B | J/A | J/B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| TPS | +6.92 | +7.43 | +0.61 | +1.16 | +8.44 | +8.94 |
| P50 | +7.01 | +7.69 | +0.48 | +1.12 | +8.60 | +9.29 |
| P95 | +7.19 | +7.89 | +1.18 | +1.84 | +9.93 | +10.66 |
| P99 | +8.21 | +8.72 | +1.64 | +2.12 | +11.37 | +11.90 |
| WAL B/commit | +0.0052 | +0.0033 | -0.0096 | -0.0115 | +0.0003 | -0.0016 |
| Ingest | +7.01 | +7.52 | +0.62 | +1.17 | +8.44 | +8.95 |

All 48 acknowledgements were visible, with zero pending commits,
breaches or unavailable intervals. Each of the 24 J events had
a three-way overlap. Nearest ranks over individual commits by arm
are separate from the comparison of within-cell medians.

| Arm | Count | P50 ms | P95 ms | P99 ms | Maximum ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| I | 24 | 2001.650 | 2406.872 | 2634.905 | 2634.905 |
| J | 24 | 1855.211 | 2785.304 | 2807.177 | 2807.177 |

WAL per commit changed by less than 0.012%, so ingest tracked TPS.
The larger losses occurred in H and J. Grouping transactions by
completion inside or outside a scheduled report's projected interval
gave P99 ranges of 480–491 versus 457–462 µs for H and 505–514 versus
471–475 µs for J. Fewer than 5% of completions fell inside those
intervals. The remaining latency increase relative to pure TP is
consistent with ongoing replica work. The measurements do not
distinguish CPU scheduling, replay and other resource contention.

I and J both read a median 1,398 source rows and wrote 12,052 Parquet
bytes per change. The respective pooled medians for catalog commit
were 1,916.92 and 1,782.18 ms, including endpoint startup at 757.43
and 811.97 ms. WAL decoding took 141.46 and 140.76 ms. The lower
relative visibility median in J does not imply a tighter upper bound.

### ECS evidence and replay

The archive `ltap-qualification-x86_64-20261223.tar.gz` has SHA-256
`0993ebd1ce1405cdae219f9d1f8fb3b85743c6d8295cbda388ab48a9ff4e2178`.
It is a test artifact. The implementation and fresh runs do not
depend on it. The extracted `commands.txt` and `evidence.txt` identify
invocations, binary digests and I/O engine logs for all 16 SQL and
20 joint cells, both smoke runs and the three phase four suites.
All 699 files in the host's `reports.sha256` matched after extraction.
To replay from the repository root with the optional wheels available,
set `out` to the extraction directory and run

```sh
(cd "$out" && sha256sum -c reports.sha256)
poetry run python scripts/ltap_shared.py --phase4 --replay "$out"/sqlfull/shared-*
poetry run python scripts/ltap_shared.py --phase4 --smoke --replay "$out"/sharedsm/shared-*
poetry run python scripts/test_ltap_shared_replay.py --phase4 "$out"/sharedsm/shared-*
poetry run python scripts/ltap_coexist.py --phase4 --replay "$out"/jointfull/coexist-*
poetry run python scripts/ltap_coexist.py --phase4 --smoke --replay "$out"/jointsm/coexist-*
poetry run python scripts/test_ltap_coexist.py --phase4 "$out"/jointsm/coexist-*
```

### ECS independent review and decision

The lead ran the clusters and the six replay commands. An independent
reviewer checked the entire working-tree series against d515443,
verified the archive digest and all 699 checksums, and ran the six
commands independently. This included rejection of 36 SQL and 97 joint
counterexamples. The reviewer verified the exact 25 positive test cases,
the isolation mutation, 76 recorded Pageserver starts and the candidate
Python and workflow digests. Independent calculations covered the 96
timed SQL statements, all timed TP transactions, 960 scheduled reports,
48 commit observations, 56 Parquet snapshot images, 24 intersections
and all 58 relative comparisons. Rechecking H4 corrected the upper
end of the diagnostic H report-window P99 range to 491 µs. All four
blocks were present in the original comparison. The reviewer used
the transferred evidence without operating or rebuilding the ECS host.

The experimental matrix passed on both hosts. No performance result
was pooled across hosts. The hosted workflow and human merge review
are outstanding. The tests preceded the local commit. No production
rollout was made. The
[operational limits](../../ltap.md#phase-four-qualification) still apply.
Production use remains unqualified because the long-transaction C1
case is open and the suite lacks production durability, remote failure
domains, mixed-load coverage for expanded tables, automatic writer
election and distributed reclamation.
