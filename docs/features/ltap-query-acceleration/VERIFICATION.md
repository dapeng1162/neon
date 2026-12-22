# Phase three verification

Revision 2 passed independent design review. Retain the isolated phase-two
installation to avoid changing the previous RR and cancellation controls.
Measure real execution separately from testing-only differential runs.
Standard PG17 release testing build, new tenants, closed collection and
JUnit checks, no skipped, deselected, retried or interrupted cases.
Require baseline five and prototype eight plus new dedicated cases
through the x64 release PG17 without-LFC job with explicit suite selection.
Require PG17 core, Python format, Ruff, mypy, affected Rust checks, link
and complete diff checks and independent integrated review. Hosted CI
remains a separate result.

## Required cases

| ID | Failure controls and observations | State |
| --- | --- | --- |
| A1 | Executed bounded join/group with both table scans and native fallback control, force cannot override policy | PASS |
| A2 | Same backend and active execution snapshot with native differential and independent expected rows, replay between binding and scan | PASS |
| A3 | Delayed cursor fetch, two-table commit, paused replay, next RC statement refresh | PASS |
| A4 | Allowed and denied roles, column privileges, SQLSTATE, RLS, views and bypass attempts | PASS |
| A5 | Generic and custom PREPARE, parameters, DDL, revoke, NULL, empty and overflow, negative and duplicate values | PASS |
| A6 | Actual thread and worker behavior, admission, memory, spill, timeout, cancellation and reuse | PASS |
| A7 | Pre-init refusal preserves the snapshot, error after first row never retries | PASS |
| P | Both baselines, previous adapter, guarded and native comparisons | FAIL |
| G | Dedicated PG17 selection and raw gate | PASS locally, hosted unverified |
| I | Integration and independent review | FAIL |

## Measurement protocol

Use the [existing protocol](../ltap-rc-prototype/VERIFICATION.md#measurement-protocol)
including six directional TP metrics, 10,000 measured transactions per run,
four rotating serial blocks, 2 Hz, cold, warm, refill and fully overlapping
mixed reports. Add separate primary preload, old and guarded plugins on
identical bounded data, disabled mode, a longer 60-second steady state
and an enlarged heap exceeding shared buffers plus LFC. Repeat the
bounded proof for larger data. Test 1/2/4 threads, 256/512 MiB and 1/2/4
clients separately. Measure startup, replay, memory, disk, cancellations,
route counts and raw samples. Require each target report median to beat
both native modes. For each comparable metric require at most 20 percent
degradation separately against b3df668 and 0ffd47b. Keep per-run values,
median and range. Fail on missing paths, samples or required combinations.

## Execution record

Follow [the functional setup](../../../test_runner/README.md#ltap-phase-three)
and [the campaign instructions](../../../test_runner/performance/README.md#ltap-phase-three).
The [guard tests](../../../test_runner/regress/test_ltap_guard.py) run
in a new installation with the same PG17.5 and DuckDB shared library
as the phase-two control. No kernel changes. Inspect the
[guard limits](../../../test_runner/regress/ltap-guard.md) before running.

* A1, A4 and A5 cover the primary, replica and mismatched static
  endpoint, actual DuckDB binding and both PG table scans, validated
  bounds, SQLSTATE, RLS, role and column permissions, direct engine
  calls, prepared statements, parameters and DDL. Only the bounded
  report family is eligible.
* A2 and A3 compare independently derived rows and a PG executor on
  the same backend with the same execution snapshot. Replay barriers
  exercise changes to both tables, a delayed FETCH, a long portal
  and the next read-committed statement. Never count an EXPLAIN alone
  as execution evidence.
* A6 and A7 cover multiple threads, nonblocking admission, cancellation,
  runtime and memory errors, a failed spill with local access disabled,
  error propagation after a row, and backend reuse. A delayed FETCH
  rechecks execution context, effective role and timeout. PG scan
  workers stay disabled.

The x86-64 ECS release testing build passed PG17 core regression
(222/222), the five baseline controls and all eight previous prototype
cases. The first LFC refill check failed when the filesystem returned
EAGAIN and Neon disabled LFC. A fresh tmpfs run retained the full cache
assertions and passed all eight cases. The three guard cases passed
before the later FETCH and static endpoint checks. SSH became unavailable
during the next combined run. Final local evidence below is separate.

On AArch64, reusing a copied PGXS prefix at a different path failed to
load libduckdb.so. Mounting the private distribution at the original
installation path restored its RUNPATH. A concurrent large data load
timed out during setup on a busy filesystem. The loader now inserts
the same 4,194,304 rows in blocks of 65,536 before measuring. No timing
or scan assertion was relaxed. The final functional plugin SHA-256 is
`fbc86a102bbe731a88fee7a6dfce1ad326ce6d54452d66d873c426d388d9d3f5`.
The offline replay tests reject duplicated transaction sequences,
wrong resource profiles, inconsistent metrics and absent scan or overlap
evidence. They run independently of the performance threshold.

On the final AArch64 functional run the PG17 release gate selected exactly
eight incremental cases, three guarded cases and one mixed guard case.
All 12 passed with no skipped or retried tests. The guard smoke check
also invoked the raw campaign validator, including actual TP overlap.
Python 3.11.6 format checks on 295 files, Ruff, mypy on 303 files, the
previous campaign control and six replay tests passed in a clean checkout.
The original working directory contains duplicate Python modules under
an ignored scratch tree, so running mypy directly there stopped before
checking the project. See [Rust checks and integration limits](../ltap-incremental-publish/VERIFICATION.md#rust-verification).

The first four-block local campaign completed 36 workloads but failed
raw validation. On the third native run the measured refill interval
exceeded the wall-clock interval by 6.410334 ms. Keep this run invalid.
For diagnosis the repeated campaign records the time to start the
primary separately from extension creation and repeats the replay
barrier on the same connection. The original combined startup and
first barrier retain their thresholds.

## Refresh of the previous adapter

The first two core runs and the large run used the correct server
builds but a stale phase-two plugin for O. Its SHA-256 was
`c35521222ebe50f44601dc5d3ce7b151c0b35d0903e5c9fe7a329a088bf43cdd`.
It predated the permission diagnostic fix. With a permitted view joined
to a restricted table it incorrectly identified the view as denied.
The direct phase-two RC gate detected the error. Treat those runs as
superseded, including all comparisons against O. The earlier repeat
reported ten threshold failures, which remain in its original summary.

The replacement O SHA-256 was
`b95939810cd66f741e88db5773e09e104e14667c493018e3d2f6e573894881d0`.
The project and stage references and the guarded build were unchanged.
Both adapters use the same PG17.5 server and DuckDB shared library,
as verified in the manifest. All five baseline cases passed locally.
With the corrected installation all eight prototype cases passed.
All four guard cases, including raw mixed-sample validation, also passed.
The measurement driver now requires both previous RC cases on the stage
services before any comparison. Failures abort the campaign.

## Core campaign

Each column is a mode from the [campaign protocol](../../../test_runner/performance/README.md#ltap-phase-three).
Cells give the median and the minimum to maximum over four serial runs.
Rates use transactions or bytes per second, percentiles use microseconds
and report, startup and replay times use milliseconds.

| Metric | A | B | C |
| --- | ---: | ---: | ---: |
| `mixed.ingest_bytes_per_second` | 1963504 (1962025–1981753) | 1974771 (1954423–1982489) | 1972891 (1953275–1988464) |
| `mixed.p50_us` | 744.00 (742.00–748.00) | 744.00 (743.00–746.00) | 745.50 (741.00–747.00) |
| `mixed.p95_us` | 945.50 (917.00–956.00) | 924.50 (923.00–960.00) | 924.50 (916.00–949.00) |
| `mixed.p99_us` | 1088.50 (1005.00–1143.00) | 1021.00 (1015.00–1113.00) | 1015.00 (1013.00–1101.00) |
| `mixed.tps` | 5148.78 (5141.59–5191.46) | 5177.18 (5127.69–5194.88) | 5172.32 (5120.33–5210.48) |
| `mixed.wal_bytes_per_commit` | 382.98 (382.74–383.06) | 382.84 (382.71–383.09) | 382.80 (382.72–382.92) |
| `primary_start_ms` | 111.76 (111.21–117.86) | 111.84 (111.00–113.24) | 110.97 (110.21–112.65) |

| Metric | P | N | L |
| --- | ---: | ---: | ---: |
| `cold.report_ms` | — | 175.25 (174.52–202.65) | 143.62 (142.90–148.06) |
| `mixed.ingest_bytes_per_second` | 1974533 (1957957–1984812) | 1789597 (1772115–1803384) | 1796838 (1778772–1805538) |
| `mixed.p50_us` | 745.00 (742.00–747.00) | 812.50 (807.00–820.00) | 811.00 (809.00–820.00) |
| `mixed.p95_us` | 924.00 (921.00–943.00) | 1041.00 (1034.00–1082.00) | 1048.50 (1030.00–1059.00) |
| `mixed.p99_us` | 1024.00 (1012.00–1048.00) | 1158.00 (1147.00–1252.00) | 1167.50 (1146.00–1221.00) |
| `mixed.report_ms` | — | 132.38 (131.62–132.69) | 132.50 (132.08–132.60) |
| `mixed.tps` | 5174.66 (5136.78–5204.84) | 4687.35 (4644.26–4728.06) | 4709.09 (4663.53–4729.00) |
| `mixed.wal_bytes_per_commit` | 382.94 (382.73–383.03) | 383.02 (382.78–383.12) | 382.99 (382.79–383.07) |
| `primary_start_ms` | 175.24 (170.77–184.43) | 110.60 (110.15–112.76) | 111.50 (110.06–111.95) |
| `refill.report_ms` | — | 175.56 (174.40–184.08) | 129.01 (128.45–129.47) |
| `replay_ms` | — | 0.97 (0.93–1.01) | 0.98 (0.96–1.04) |
| `replica_start_ms` | — | 112.19 (112.13–112.37) | 112.59 (111.87–113.17) |
| `warm.report_ms` | — | 128.06 (126.58–191.60) | 131.33 (127.62–153.83) |

| Metric | D | O | G |
| --- | ---: | ---: | ---: |
| `cold.report_ms` | 144.65 (143.48–145.50) | 40.67 (39.68–41.38) | 40.61 (39.96–40.94) |
| `mixed.ingest_bytes_per_second` | 1776318 (1749815–1791201) | 1790449 (1754426–1828742) | 1831319 (1803230–1841686) |
| `mixed.p50_us` | 815.50 (812.00–826.00) | 805.50 (799.00–814.00) | 797.50 (793.00–801.00) |
| `mixed.p95_us` | 1066.50 (1048.00–1087.00) | 1059.00 (1012.00–1147.00) | 1015.00 (1005.00–1036.00) |
| `mixed.p99_us` | 1206.50 (1174.00–1347.00) | 1264.00 (1123.00–1494.00) | 1134.50 (1125.00–1202.00) |
| `mixed.report_ms` | 131.65 (130.56–133.49) | 19.61 (19.07–19.93) | 19.12 (18.82–20.59) |
| `mixed.tps` | 4656.53 (4591.92–4697.08) | 4694.68 (4598.73–4795.69) | 4799.71 (4726.82–4829.74) |
| `mixed.wal_bytes_per_commit` | 382.93 (382.78–383.10) | 382.83 (382.74–382.97) | 382.87 (382.70–383.04) |
| `primary_start_ms` | 173.52 (172.64–174.56) | 172.83 (170.45–175.53) | 172.58 (171.00–177.38) |
| `refill.report_ms` | 127.01 (126.33–130.12) | 18.17 (17.75–18.90) | 17.89 (17.74–18.09) |
| `replay_ms` | 28.50 (27.23–33.86) | 1.44 (1.40–1.63) | 26.99 (23.24–29.80) |
| `replica_start_ms` | 113.04 (112.80–113.36) | 152.99 (145.25–156.12) | 113.01 (112.66–113.17) |
| `warm.report_ms` | 127.29 (126.76–133.68) | 17.75 (17.59–17.92) | 17.72 (17.48–20.73) |

Directional degradation in percent. Negative values indicate improvement.

| Metric | C/A | C/B | P/A | P/B | N/A | N/B | L/A | L/B | D/A | D/B | O/A | O/B | G/A | G/B | G/O |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `cold.report_ms` | — | — | — | — | — | — | — | — | — | — | — | — | — | — | -0.17 |
| `mixed.ingest_bytes_per_second` | -0.48 | +0.10 | -0.56 | +0.01 | +8.86 | +9.38 | +8.49 | +9.01 | +9.53 | +10.05 | +8.81 | +9.33 | +6.73 | +7.26 | -2.28 |
| `mixed.p50_us` | +0.20 | +0.20 | +0.13 | +0.13 | +9.21 | +9.21 | +9.01 | +9.01 | +9.61 | +9.61 | +8.27 | +8.27 | +7.19 | +7.19 | -0.99 |
| `mixed.p95_us` | -2.22 | +0.00 | -2.27 | -0.05 | +10.10 | +12.60 | +10.89 | +13.41 | +12.80 | +15.36 | +12.00 | +14.55 | +7.35 | +9.79 | -4.15 |
| `mixed.p99_us` | -6.75 | -0.59 | -5.93 | +0.29 | +6.38 | +13.42 | +7.26 | +14.35 | +10.84 | +18.17 | +16.12 | +23.80 | +4.23 | +11.12 | -10.25 |
| `mixed.report_ms` | — | — | — | — | — | — | — | — | — | — | — | — | — | — | -2.52 |
| `mixed.tps` | -0.46 | +0.09 | -0.50 | +0.05 | +8.96 | +9.46 | +8.54 | +9.04 | +9.56 | +10.06 | +8.82 | +9.32 | +6.78 | +7.29 | -2.24 |
| `mixed.wal_bytes_per_commit` | -0.05 | -0.01 | -0.01 | +0.02 | +0.01 | +0.04 | +0.00 | +0.04 | -0.01 | +0.02 | -0.04 | -0.00 | -0.03 | +0.01 | +0.01 |
| `primary_start_ms` | -0.71 | -0.78 | +56.80 | +56.69 | -1.04 | -1.11 | -0.23 | -0.30 | +55.26 | +55.16 | +54.65 | +54.54 | +54.41 | +54.31 | -0.15 |
| `refill.report_ms` | — | — | — | — | — | — | — | — | — | — | — | — | — | — | -1.54 |
| `replay_ms` | — | — | — | — | — | — | — | — | — | — | — | — | — | — | +1769.63 |
| `replica_start_ms` | — | — | — | — | — | — | — | — | — | — | — | — | — | — | -26.13 |
| `warm.report_ms` | — | — | — | — | — | — | — | — | — | — | — | — | — | — | -0.16 |

Threshold failures from the raw replay follow.

* core mixed.p99_us O vs B degraded 23.800%
* core primary_start_ms P vs A degraded 56.798%
* core primary_start_ms P vs B degraded 56.692%
* core primary_start_ms D vs A degraded 55.262%
* core primary_start_ms D vs B degraded 55.158%
* core primary_start_ms O vs A degraded 54.646%
* core primary_start_ms O vs B degraded 54.542%
* core primary_start_ms G vs A degraded 54.414%
* core primary_start_ms G vs B degraded 54.311%
* core replay_ms G vs O degraded 1769.634%

### Interpretation

The corrected campaign completed the two previous RC controls and 36
independent 10,000-transaction workloads. The raw checks passed and the
comparisons failed. The guarded report beat both native paths on cold,
warm, refill and mixed reads. The mixed median was 19.12 ms against
132.38 ms without LFC and 132.50 ms with LFC. The largest degradation
among G's six TP metrics against either pure baseline was 11.12 percent
in P99. Keep the failed aggregate gate.

* Primary provisioning includes a fresh connection and
  `CREATE EXTENSION pg_duckdb`. In G, median endpoint startup was
  110.39 ms and the separate extension step cost 62.18 ms. The same
  step cost 62.56 ms in O and 63.99 ms in P. Registration accounts for
  the cold provisioning difference even when acceleration is disabled.
* The first replica replay check took 26.99 ms in G and 1.44 ms in O.
  The repeat on the same connection took 5.59 ms and 6.03 ms respectively,
  with 5 ms polling. Cold replica startup itself was faster in G.
  The first check includes first-statement work. This does not isolate
  how much time the WAL receiver spent replaying. Preserve the failed
  first-check gate independently of the repeated check.
* In O the four P99 observations were 1385, 1143, 1123 and 1494
  microseconds. The median exceeded B by 23.80 percent. D was within
  the threshold on this run. In the superseded run D exceeded B by
  20.335 percent. Keep both results. The trigger for the tail varies.
  Pooling the O transactions for diagnosis gives P99 of 1889 microseconds
  during report overlap and 1274 outside. For G these values were
  2403 and 1134. Only 1492 of 40,000 G transactions overlapped a report.
  The diagnostic identifies a potential contention problem. It cannot
  establish the cause or replace the four-run comparison.

## Larger heap and independent review

Using the superseded plugin for O, all 16 workloads completed on
4,194,304 rows. The raw check rejected
N1, N3, N4, L4, O1, O3, G1 and G2. A monotonic interval exceeded the
corresponding wall-clock interval by 0.276127 to 26.760251 ms, beyond
the one-microsecond rounding allowance. This invalidates the campaign.
The following unqualified medians in milliseconds are diagnostic only.

| Path | Cold | Warm | Refill |
| --- | ---: | ---: | ---: |
| N | 3826.934 | 3647.099 | 3658.498 |
| L | 3787.642 | 3794.378 | 3804.749 |
| O | 3915.836 | 3785.637 | 3872.800 |
| G | 3861.045 | 3844.560 | 3788.091 |

There is no qualified large-heap speedup. Separate the read and compute
costs before considering another storage layout. The full rotating
60-second steady-state and resource scaling profiles remain unverified.

Independent review confirmed the functional scope, the failed comparisons
in the superseded repeat and the rejected timing samples. The reviewer
also reproduced a missing-sample problem by retaining just the first mixed report and
dropping diagnostic fields from a copy of G2. The initial checker accepted
four missing-report cases and six corrupt diagnostics. The revised checker
requires per-client cadence, complete startup, cache and ordered replay
measurements. Replaying the superseded repeat produced a byte-identical
summary, including all ten threshold failures. The large profile still
rejects the same eight runs. The reviewer independently removed each of
the 82 fully overlapping reports from the superseded repeat in separate
copies. The revised checker rejected every omission.

For the corrected run the independent reviewer checked both previous RC
cases, all 36 tenants, 360,000 transactions, 83 fully overlapping reports,
the plugin and service identities and all 13 metrics. All 83 separate
omissions were also rejected. Recomputing the summary reproduced the
same file, including the ten failures. Its
SHA-256 is `301dc4c1e144accc542ec0c3011986a8e8c21d6a9a380e07e9b60f0776cf2409`.
The functional scope passed. Performance and overall acceptance failed.
Keep selection open as described in the [plan](PLAN.md#disposition).
