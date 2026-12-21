# Interactive SQL verification

Use the [baseline topology](../ltap-baseline/VERIFICATION.md) and release
PG17 testing build. Dedicated `./scripts/ltap_prototypes.py` runs the exact
cases below and the [external cases](../ltap-open-table-prototype/VERIFICATION.md)
with `./scripts/pytest -n 0` and no retries. Closed selection and JUnit
checks, including release-pg17 and optional std-fs suffix.

| ID | Mandatory test and falsifier | Status |
| --- | --- | --- |
| A1 | regress test_ltap_rc.py test_ltap_rc. Real installed version, PG17 recovery, read-only, tenant, timeline, port, effective LFC. Require executed DuckDBScan on ordinary SELECT, same-backend held-snapshot native differential with independent expected rows. Distinguish forced native fallback. Deny missing privilege and write, test a permitted role | PASS |
| A2 | Same file test_ltap_rc_replay. RC cursor before commit and first fetch after replay, next RC statement refreshes. Check paused replay and catch-up, bounded cancellation on a proven accelerated query and reuse backend | PASS |
| P | performance test_ltap_mix.py test_ltap_mix. Native, LFC, DuckDB modes and pure control. Reject missed route, cache setup, wrong rows, missing overlap, incomplete TP or replay evidence | PASS |
| G | x64 PG17 release without-LFC job as for baseline. Check triggers for test, code, installer, workflow. Remove mandatory case, require failure | PASS |
| I | Clean checkout of full delta, five baseline cases, both prototypes, repository Ruff format/lint, mypy, links, diff including additions and independent review. Hosted CI separate | PASS |

## Measurement protocol

Use the [TP protocol](../ltap-baseline/VERIFICATION.md#measurement-protocol)
unchanged for counters, size, percentiles and thresholds. Same verified
binaries for both baselines since only tests, instructions and CI differ.
Compare the candidate pure run and each mixed mode against a pure control
on the same machine. Four serial blocks, rotate mode order including
control and candidate. Fresh tenants and identical business data. Mix a
single read-only client issuing a fixed report at 2 Hz during measured
pgbench, require verified overlap. One primary, one replica for mixed,
single shard, local storage. Before mixing, time one Compute-cold and one
warm execution on each replica after setup. Measure completed client SQL,
preserve executed plans, cache evidence and replay barrier times. Target
a deterministic integer join/group report with fanout on at least 65,536
rows. Compare DuckDB to both native modes on the same SQL by median
elapsed time, lower is better. Require a measured benefit for the target
and flag any comparable regression above 20%. Report absolute waiting
time, startup and path counts separately. Preserve individual samples,
medians, ranges and failed runs.

## Design review

Revision 1 approved before implementation on 2026-12-18. Check the actual
PostgresTableReader notices and DuckDBScan plan, including the RC case.
Use a separate RR transaction for the same-snapshot control. Run P with
65,536 facts, 32 keys and 32 matching rows per key, grouping by key and
summing integer products. Label pure reference, candidate, native replica,
LFC replica and DuckDB replica A, B, N, L and D. Run ABNLD, BNLDA,
NLDAB, LDABN in that order. Require a successful AP query
between measured transactions. Only the dedicated job enables the optional
dependencies.

The initial A1 failed during Compute startup on the upstream binary
(`undefined symbol: palloc0_mul`). Symbol inspection also found
ExecCheckOneRelPerms missing. For revision 2 require PGXS installation
from pinned sources, an additional denied view, and repeat A1/A2, P, G
and I. The B path has no dependency on this extension.

## Build and functional results

The independent reviewer checked the loader failure against the original
symbol tables and accepted revision 2 before implementation. The
[installer](../../../scripts/ltap_pg_duckdb.sh) built pg_duckdb v1.2.3
(`b4ef0b46f024fddbf537d744bff7ebc73a497047`) with the PG17.5 headers
and DuckDB 2.0.1 shared library. The [patch](../../../scripts/ltap_pg17.patch)
replaces two references to the private permission checker. No server file
changed. A fresh build from the three verified archives produced the
following Linux AArch64 SHA-256 digests in the private installation.

| Library | Digest |
| --- | --- |
| pg_duckdb.so | `7c8c472ccf66263f34b29332a5ed82fc7f4f198c7eafca0fbcf80850af2c44c2` |
| libduckdb.so | `dd5376a6a9b7c3ea3e1bcbddc8b7a112f96dc98d2ad8ce99f8dcffa8b1a71529` |

The first source build used an explicit `-O1` for plugin C++ sources.
The measurements below describe that binary. It exposed silent native execution in an
explicit transaction following EXPLAIN or while another portal remained
open. Standalone plan probes and actual scan notices distinguish these
cases. The open-portal SELECT is a required fallback control.
The original integrated run counted five
accelerated executions, one explicit native execution, two fallbacks
and a separate interrupted execution. Each completed accelerated report
had notices for both base relations. The analyst could read both tables,
could not read a private table or ungranted view and could not write.

A1 compared original sums 10 and 28 across replay within one read-only
RR transaction. A2 retained those sums in the delayed first fetch after
the two-table update. Both the native fallback with the cursor open and
the accelerated next statement after CLOSE returned 16 and 80 under RC.
The paused replica returned 10 and 28. Catch-up after resume took 52.683 ms
including the marker and polling. The one-second timeout interrupted the
accelerated cross join after 1.005 s. The backend PID remained unchanged
and another accelerated report succeeded.

## Serial comparison

On 2026-12-18 the [campaign](../../../test_runner/performance/README.md#ltap-replica-comparison)
ran on openEuler 24.03 LTS, AArch64, 10 CPUs, 14 GiB cgroup memory.
The standard [release testing binaries](../ltap-baseline/VERIFICATION.md#environment)
matched all nine recorded hashes. The server source, versions and flags
are identical for the fixed and pre-phase revisions. A represents both.
The same harness drives all modes. A and B differ only in repetition.
Only the optional D mode preloads the plugin on **both** primary and
replica. The TP results include the primary hooks. Fixture durability
defaults apply. No other suite or build ran during these 20 measurements.

Every collection and JUnit report had the one required node. All 200,000
timed transactions and 20,000 warmups succeeded. Each cold run read 308
fact heap blocks, warm increased hits without further reads, and refill
increased LFC hits by 324 on L and D and zero on N. Each replica ran
eight reports per repetition. Of the 60 scheduled during pgbench, 16
native, 18 LFC and 20 accelerated queries fell entirely within the logged
transaction interval. The original summary included trailing queries
after the last transaction. Review caught this error. The final runner
recomputed mixed medians from all original timestamps with the overlap
filter. The six partial overlaps remain in raw logs. Only the original
mixed summary is superseded. The verifier independently reproduced the
corrected values. The later shared replay-helper move affects regression
modules only.

### Transaction measurements

All rows show the median [minimum, maximum] over four runs. Percentages
are degradation against A for both baselines. The two process counters
show signed changes without a threshold. Ingest uses decimal MB/s.
The largest degradation was P95 with native LFC at +16.70%.

| Metric | A | B | N | L | D |
| --- | --- | --- | --- | --- | --- |
| TPS | 4979.35 [4716.16, 5141.22] | 5048.75 [4829.55, 5134.13] -1.394% | 4688.84 [4548.55, 4704.35] +5.834% | 4499.90 [4401.51, 4642.01] +9.629% | 4656.15 [4578.82, 4715.84] +6.491% |
| P50 µs | 751.0 [743.0, 780.0] | 752.0 [745.0, 759.0] +0.133% | 813.0 [810.0, 822.0] +8.256% | 826.0 [815.0, 844.0] +9.987% | 807.0 [805.0, 813.0] +7.457% |
| P95 µs | 1003.0 [944.0, 1153.0] | 989.0 [954.0, 1065.0] -1.396% | 1065.0 [1052.0, 1120.0] +6.181% | 1170.5 [1081.0, 1239.0] +16.700% | 1066.5 [1035.0, 1113.0] +6.331% |
| P99 µs | 1301.5 [1058.0, 1679.0] | 1201.5 [1084.0, 2043.0] -7.683% | 1226.5 [1180.0, 1587.0] -5.763% | 1480.5 [1263.0, 1636.0] +13.753% | 1266.5 [1178.0, 1500.0] -2.689% |
| WAL B/tx | 382.8232 [382.7640, 383.0592] | 382.8972 [382.8128, 383.0592] +0.019% | 382.8456 [382.7856, 383.0184] +0.006% | 382.9004 [382.7352, 383.1096] +0.020% | 382.8820 [382.3024, 383.0256] +0.015% |
| Ingest MB/s | 1.8971 [1.7951, 1.9589] | 1.9219 [1.8395, 1.9560] -1.306% | 1.7869 [1.7335, 1.7915] +5.810% | 1.7120 [1.6751, 1.7692] +9.755% | 1.7718 [1.7445, 1.7979] +6.602% |
| Received B | 2568356.5 [2557611.0, 2592899.0] | 2569954.0 [2537348.0, 2594658.0] +0.062% | 2579030.0 [2557106.0, 2631717.0] +0.416% | 2597390.0 [2586588.0, 2610761.0] +1.130% | 2584591.0 [2567623.0, 2594045.0] +0.632% |
| Records | 40956.5 [40944.0, 40995.0] | 40968.5 [40953.0, 40995.0] +0.029% | 40960.0 [40949.0, 40988.0] +0.009% | 40969.0 [40942.0, 41003.0] +0.031% | 40966.0 [40872.0, 40992.0] +0.023% |

### Report and catch-up times

Milliseconds, same statistics. Speedup divides the native median by the
accelerated median. The diagnostic replay sample starts after obtaining
the marker. It measures a one-time setup barrier on the same history.

| Stage | N | L | D | N/D | L/D |
| --- | --- | --- | --- | --- | --- |
| Cold | 175.111 [170.904, 195.337] | 131.752 [130.386, 141.832] | 25.676 [23.472, 47.892] | 6.82× | 5.13× |
| Warm | 128.613 [127.715, 130.514] | 128.908 [128.300, 130.166] | 17.930 [17.552, 19.294] | 7.17× | 7.19× |
| Refill | 175.069 [169.580, 188.963] | 130.908 [129.072, 134.351] | 18.699 [17.860, 22.235] | 9.36× | 7.00× |
| Mixed | 132.453 [131.826, 133.073] | 134.642 [131.673, 137.099] | 19.575 [19.117, 20.252] | 6.77× | 6.88× |
| Replay | 3.308 [0.243, 6.603] | 6.349 [0.295, 7.555] | 42.029 [0.717, 42.621] | — | — |

### Raw values by run

Read left to right in order of execution. Units are the same as above.
The last five columns are milliseconds. A dash means there was no replica.

| Run | TPS | P50 | P95 | P99 | WAL | Ingest | Received | Records | Cold | Warm | Refill | Mixed | Replay |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| A1 | 4956.78 | 743 | 1009 | 1314 | 382.7640 | 1.8885 | 2592899 | 40944 | — | — | — | — | — |
| B1 | 4829.55 | 753 | 1065 | 2043 | 382.8464 | 1.8395 | 2560700 | 40958 | — | — | — | — | — |
| N1 | 4680.10 | 813 | 1073 | 1252 | 383.0184 | 1.7835 | 2576930 | 40988 | 195.337 | 130.514 | 177.484 | 132.337 | 0.496 |
| L1 | 4529.96 | 824 | 1167 | 1414 | 382.9640 | 1.7189 | 2586588 | 40981 | 132.244 | 128.484 | 134.351 | 136.275 | 6.534 |
| D1 | 4673.74 | 805 | 1055 | 1241 | 383.0256 | 1.7798 | 2594045 | 40992 | 27.812 | 17.552 | 18.927 | 20.252 | 42.200 |
| B2 | 4982.34 | 759 | 1018 | 1268 | 383.0592 | 1.8954 | 2594658 | 40995 | — | — | — | — | — |
| N2 | 4697.57 | 810 | 1057 | 1201 | 382.7856 | 1.7902 | 2581130 | 40949 | 176.611 | 128.456 | 172.654 | 132.569 | 0.243 |
| L2 | 4401.51 | 844 | 1239 | 1636 | 382.7352 | 1.6751 | 2590731 | 40942 | 130.386 | 129.332 | 132.448 | 137.099 | 0.295 |
| D2 | 4638.57 | 808 | 1078 | 1292 | 382.3024 | 1.7639 | 2592774 | 40872 | 23.472 | 17.621 | 22.235 | 19.124 | 42.621 |
| A2 | 5141.22 | 745 | 944 | 1058 | 382.7672 | 1.9589 | 2557611 | 40946 | — | — | — | — | — |
| N3 | 4704.35 | 813 | 1052 | 1180 | 382.8320 | 1.7915 | 2557106 | 40955 | 173.612 | 127.715 | 169.580 | 131.826 | 6.603 |
| L3 | 4469.84 | 828 | 1174 | 1547 | 383.1096 | 1.7052 | 2604049 | 41003 | 131.260 | 130.166 | 129.367 | 133.009 | 7.555 |
| D3 | 4578.82 | 813 | 1113 | 1500 | 382.8368 | 1.7445 | 2576408 | 40957 | 23.541 | 19.294 | 18.471 | 19.117 | 41.857 |
| A3 | 4716.16 | 780 | 1153 | 1679 | 382.8792 | 1.7951 | 2562907 | 40967 | — | — | — | — | — |
| B3 | 5115.16 | 751 | 954 | 1084 | 382.8128 | 1.9484 | 2579208 | 40953 | — | — | — | — | — |
| L4 | 4642.01 | 815 | 1081 | 1263 | 382.8368 | 1.7692 | 2610761 | 40957 | 141.832 | 128.300 | 129.072 | 131.673 | 6.164 |
| D4 | 4715.84 | 806 | 1035 | 1178 | 382.9272 | 1.7979 | 2567623 | 40975 | 47.892 | 18.240 | 17.860 | 20.025 | 0.717 |
| A4 | 5001.91 | 757 | 997 | 1289 | 383.0592 | 1.9057 | 2573806 | 40995 | — | — | — | — | — |
| B4 | 5134.13 | 745 | 960 | 1135 | 382.9480 | 1.9560 | 2537348 | 40979 | — | — | — | — | — |
| N4 | 4548.55 | 822 | 1120 | 1587 | 382.8592 | 1.7335 | 2631717 | 40965 | 170.904 | 128.770 | 188.963 | 133.073 | 6.120 |

### Interpretation and limits

A and B use the same code. Their ranges show scheduling variation,
especially P99. Adding a streaming replica and reader adds work on this
shared host. All three mixed modes reduced throughput. Ingest rate tracks
it because WAL per transaction moved by less than a byte and the rate
includes client execution. N versus L isolates enabling the file cache
on the replica. L reduced initial and refill read times but had the
largest P95 increase. The measurements do not isolate a particular CPU
or I/O cause for the tail variation. D spent much less time in the join
and aggregation and showed a smaller P95 increase. These medians apply
only to this fanout, data size and request rate.

The measured transaction intervals spanned 1.944 to 2.271 seconds with
four or five fully overlapping reports each. The fact heap alone occupies
about 2.4 MiB and the working set fits in 32 MiB of shared buffers. Cache
counters end at refill, so they cannot establish a mixed hit rate or
attribute tail latency to disk contention. L's P99 was 13.753% above
the predefined A reference and 23.221% above the B repetition. This
sensitivity warrants a longer steady state, a larger working set and
direct I/O measurements before selecting a production configuration.

From the fixture's endpoint start log to its last cache setting log,
replica startup in milliseconds was N 113.5 [111,114], L 113.5 [110,116]
and D 115 [114,175]. Barrier polling varied across runs, with three D
samples around 42 ms. This measures the lag remaining at the instant of
one setup marker. The initial replay backlog and polling phase vary.
It is not part of the local-RC request or a primary freshness SLO.
The comparison does not claim a reduction in replay wait.

To recompute, run the [campaign](../../../scripts/ltap_prototypes.py)
or call its `summarize` function with the directory holding A1 through
N4. The evidence bundle stores it under `tp`. Each run includes
`collection.txt`, `results.xml`, pgbench outputs, `txn.*`, `tp.json`
and, where applicable, `mix.json`. All six directional TP metrics were
within 20% against both baselines. D beat both native modes in all four
report comparisons.

## Gate and independent acceptance

Review on 2026-12-18 accepted A1, A2, P, G and I for the phase-two
prototype. The reviewed delta comprises 30 files from `dc63d83`.
Only evidence and task status were finalized after review.

* The documented [combined command](../../../test_runner/README.md#ltap-prototypes)
  on a fresh clone plus this delta passed 8/8. An independent reviewer
  reran 8/8 with new tenants. The release-pg17 reports under `all` and
  `independent` each contain two open-table cases, two replica cases and
  one case for each mode B, N, L and D. No missing, deselected, skipped
  or retried tests. Only the separate serial campaign supplied performance
  results. The reviewer checked 20 collections, 20 JUnit reports, the
  raw transactions, timing windows, LSNs, counter deltas and all medians.
* The independent replica run counted the same routes. Replay after
  resume took 53.676 ms and cancellation 1004.699 ms. The baseline
  entry with the original installation passed 5/5 again after extracting
  the shared replay helper.
* The first repository mypy check detected a duplicate import of a test
  module. The helper now lives in the shared fixture. From the clone root
  `poetry run ruff format --check .` (280 files), `poetry run ruff check .`
  and `poetry run mypy .` (288 files) all exited 0. Mypy passed with
  and without the optional packages. The reviewer repeated the three
  commands.
* A partial copy for PG core initially omitted the repository install
  helper. With the repository files restored in the separate build,
  `BUILD_TYPE=release LANG=C LC_ALL=C make -s -j5 postgres-check-v17`
  exited 0, 222/222. This is a standard server check.
  Plugin behavior is covered in the dedicated gate.
* The local workflow matrix expansion selected the x64 release PG17
  without-LFC lane once for ordinary eligible PR and main events.
  Implementation, tests, build tools, installer and workflow changes
  all reach the same job without a path filter. The build-tools image
  tag includes its Dockerfile. The job receives the testing artifacts
  and Poetry environment before the private install. A failure propagates
  to the conclusion job. Deliberately excluding either the retry test
  or the RC replay test made the corresponding gate exit 1. Synthetic
  skipped, failed and erroneous JUnit cases were rejected.
* Both Git whitespace checks passed. The complete patch, including
  new files, reapplied with whitespace errors fatal. The evidence bundle
  includes link validation and hashes for the reapplied tree.

Hosted CI, x86-64 runtime verification, full repository integration and
human approval remain outstanding. This local result establishes neither
production readiness nor qualification for other PG or DuckDB versions.

## Review of dec133d

The original results describe the 2026-12-18 build. Its A1 scan ran
before the update, so even a scan taking a new snapshot at execution
could pass. It also lacked a denial with a permitted view first.
The following review matrix replaces the affected evidence for this build.

| ID | Required evidence |
| --- | --- |
| A1 | Native old rows before replay, independent new rows after replay, first DuckDB scan and native old rows on the original backend, new sums after commit. An RC substitution must fail. Reproduce incorrect attribution with the previous plugin and require 42501 for the actual denied object. |
| A2 | Retain the RC cursor, pause, replay, cancellation and backend reuse checks, and verify both actual table scans for completed accelerated reports. |
| P | Same report, driver, overlap and directional metrics as the original comparison. Add the old plugin as a stage control and verify both plugin identities. |
| G/I | Build with COPT=-Werror in the outer environment, run PG17 core, baseline, both prototypes, Python checks, validate CI selection, then independently review the full delta and results. |

### Paired plugin comparison

Use the same release PG17.5 and Neon testing binaries for all samples.
There are no server code differences between the project baseline
`b3df668`, pre-review `dec133d` and this change. A is their shared pure
reference. B is a pure repetition. N and L share the same native execution
across revisions. O uses the plugin built by `dec133d` at -O1. D uses the
updated PGXS build. Keep the same headers and DuckDB library. Run four
serial blocks ABNLOD, BNLDOA, NLODAB and LDOABN on one idle host with
fresh tenants. Alternate which plugin goes first. Keep the original
10,000 timed transactions per run and 2 Hz report schedule.
Compare all six directional TP medians with A, and D against O for
the six TP and four report medians. Each comparable degradation must
be at most 20%. D must also beat both N and L on each report median.
Replay and raw counters remain diagnostic. Do not combine different
hosts, failed campaigns or compiler settings into one sample.

### ECS results on 2026-12-21

Ubuntu 26.04.1 x86-64, 16 vCPUs on AMD EPYC 9T24, 61 GiB RAM,
GCC/G++ 14, Rust 1.88.0 and Python 3.11.18. The PG17.5 gitlink
matched the version table. The server binaries came from the same
release build with the testing feature and no sanitizers. Tests ran
as a non-root user with private network, PID and mount namespaces.
All 24 collections and JUnit reports contained one completed case each.
The 24,000 warmups and 240,000 measured transactions all succeeded.

The [paired command](../../../test_runner/performance/README.md#comparing-two-plugin-builds)
recorded these SHA-256 digests in every installation record. The same
PostgreSQL binary and DuckDB library were selected on every run.
Before measuring either plugin the primary and replica both reported
the expected private library path through `pg_config`.

| Artifact | SHA-256 |
| --- | --- |
| postgres | `49ab8ba8f779e5db755d05d571c92259eb74afdb286e3def820b56da3f82679a` |
| libduckdb.so | `8c21ed8e6016bda56658332f00cc3c36c9fe37950a18ce5fd25d963d848e2b8b` |
| O pg_duckdb.so | `f3dba3d2704852701dd938bb9ac1c53808f264dddb5f4956e92274f4610839e0` |
| D pg_duckdb.so | `5377b2ca09a174b061a899571760a55609027f06d83228172d38bb629119739d` |

Values are medians [minimum, maximum] across four runs. Signed
percentages indicate degradation relative to A, except in the final
column. Positive numbers indicate worse performance. The two process
counters and the replay barrier have no percentage gate. The external
evidence archive contains `ecs/campaign/samples.json` and the per-run
inputs under `ecs/campaign/<mode><round>`.

| Metric | A | B | N | L | O | D | D vs O |
|---|---|---|---|---|---|---|---|
| TPS | 12074.37 [11889.29, 12220.64] | 12088.96 [11818.40, 12354.51] -0.121% | 11531.72 [11472.89, 11645.43] +4.494% | 11604.68 [11474.92, 11638.52] +3.890% | 11263.69 [11227.10, 11649.89] +6.714% | 11393.94 [11244.82, 11418.33] +5.635% | -1.156% |
| P50 µs | 317.5 [314.0, 323.0] | 315.0 [309.0, 326.0] -0.787% | 333.0 [330.0, 337.0] +4.882% | 332.0 [331.0, 336.0] +4.567% | 341.0 [330.0, 343.0] +7.402% | 337.5 [337.0, 342.0] +6.299% | -1.026% |
| P95 µs | 368.0 [365.0, 373.0] | 370.5 [365.0, 375.0] +0.679% | 382.5 [380.0, 385.0] +3.940% | 382.0 [379.0, 386.0] +3.804% | 391.0 [383.0, 394.0] +6.250% | 390.0 [387.0, 396.0] +5.978% | -0.256% |
| P99 µs | 397.0 [395.0, 399.0] | 399.5 [394.0, 406.0] +0.630% | 412.5 [412.0, 415.0] +3.904% | 408.0 [405.0, 413.0] +2.771% | 422.0 [417.0, 426.0] +6.297% | 423.0 [419.0, 427.0] +6.549% | +0.237% |
| WAL B/tx | 382.967 [382.953, 382.980] | 382.934 [382.712, 383.013] -0.008% | 383.008 [382.898, 383.026] +0.011% | 383.024 [382.926, 383.062] +0.015% | 383.004 [382.880, 383.091] +0.010% | 382.804 [382.476, 383.155] -0.042% | -0.052% |
| Ingest MB/s | 4.5446 [4.4768, 4.5984] | 4.5501 [4.4495, 4.6453] -0.122% | 4.3435 [4.3227, 4.3843] +4.425% | 4.3699 [4.3238, 4.3837] +3.844% | 4.2387 [4.2240, 4.3834] +6.731% | 4.2838 [4.2325, 4.2909] +5.738% | -1.065% |
| Received B | 2614623.0 [2504074.0, 2643164.0] | 2642824.5 [2509210.0, 2695464.0] | 2514531.5 [2480322.0, 2537008.0] | 2500416.0 [2455851.0, 2541584.0] | 2511997.0 [2476704.0, 2546016.0] | 2524151.5 [2473551.0, 2539332.0] | — |
| Records | 40979.5 [40977.0, 40982.0] | 40976.0 [40937.0, 40989.0] | 40986.5 [40969.0, 40990.0] | 40989.0 [40974.0, 40995.0] | 40986.5 [40966.0, 40999.0] | 40953.5 [40899.0, 41009.0] | — |
| Cold ms | — | — | 311.233 [309.274, 318.585] | 248.064 [247.043, 253.994] | 55.479 [33.260, 97.589] | 32.916 [32.806, 37.734] | -40.669% |
| Warm ms | — | — | 245.356 [244.453, 250.047] | 243.774 [242.945, 246.142] | 27.241 [27.028, 27.524] | 26.620 [26.589, 27.429] | -2.278% |
| Refill ms | — | — | 310.538 [309.545, 316.295] | 246.665 [245.202, 249.779] | 29.133 [29.018, 30.037] | 28.553 [28.311, 29.436] | -1.989% |
| Mixed ms | — | — | 286.488 [276.876, 293.036] | 281.706 [276.519, 296.365] | 33.494 [31.411, 35.116] | 33.370 [32.207, 35.942] | -0.372% |
| Replay ms | — | — | 26.613 [0.250, 42.475] | 5.685 [0.223, 10.930] | 1.350 [1.178, 57.785] | 1.335 [1.251, 64.833] | — |

All comparisons passed the 20% ceiling. D improved on N by 9.46×
cold, 9.22× warm, 10.88× refill and 8.59× mixed. The O cold sample
range is wide, so the measured cold difference cannot be attributed
to compiler optimization alone. Mixed throughput fell with a replica
and reader in every mode. WAL per transaction stayed within 0.05% of
A, so the timed ingest rate closely followed transaction throughput.
The difference in D versus O P99 was 1 µs with overlapping ranges.
Neither primary hook cost nor LFC device contention was isolated.

The first-to-last transaction intervals were 0.808–0.889 seconds.
Of eight scheduled reports per mode, five each for N and L and all
eight each for O and D fit entirely in those intervals. The remaining
six are preserved and excluded from the mixed medians. These short
CPU-intensive runs exercise the existing acceptance workload. They
cannot establish a steady-state or sustained cache-miss bound.

### Review controls and reproducibility

* The previous plugin reported `permission denied for view permitted`
  for an allowed view joined to the restricted table. The same test with
  the updated plugin returned SQLSTATE 42501 for the correct table or
  view in all four cases. The local PGXS command trace retained
  `-O2` and the upstream C++17 options without a global `-Werror`.
  The x86-64 installer succeeded with `COPT=-Werror` in its environment.
  Permission-hook deduplication and general view or foreign-table
  support remain outside the approved scope.
* One backend read 10 and 28 natively. After confirmed replay a second
  backend saw 14 and 32. The first accelerated execution on the original
  backend and its native control both returned 10 and 28. After commit
  the accelerated query returned 14 and 32. Replacing RR with RC in an
  isolated copy failed on the first accelerated result with 14 and 32.
  The two replica tests recorded six completed accelerated executions,
  three native reads, two fallbacks and one separate cancellation.
* The paired summary originally allowed the default replay call to drop
  O. Review reproduced this with a 25% P95 regression. The runner now
  recognizes paired input even without the flag. The permanent
  `poetry run python scripts/test_ltap_campaign.py` checks both replay
  calls and refuses identical builds. Recomputing the 2026-12-18
  20-run archive produced byte-identical `samples.json`.
* CI workflow expansion selected the release x64 PG17 lane without
  LFC once. The job clears AWS credentials and both region variables
  before installing or running the optional components. Test selection
  and environment checks were local. Hosted CI remains unverified.

### Integrated verification on 2026-12-21

On the ECS host, `BUILD_TYPE=release LANG=C LC_ALL=C make -s -j9 postgres-check-v17`
passed 222/222 and `./scripts/ltap_baseline.py` passed 5/5. The initial
and final `./scripts/ltap_prototypes.py` runs passed 8/8 each without
retries, skips or deselections. The final run included the added server
library directory check. A2 replay after resume took 50.769 ms, the
cancelled execution lasted 1001.775 ms and the same backend was reused.
The [publication report](../ltap-open-table-prototype/VERIFICATION.md#results-on-2026-12-21)
covers the online interval and the two failure controls.

From the repository root, `poetry run ruff format --check .` and
`poetry run ruff check .` passed. `poetry run mypy .` passed for 289 files
both with and without the optional wheels. A second reviewer independently
rebuilt the measurement tables from all 24 transaction logs and checked
the two negative controls. An independent AArch64 rerun passed 8/8 using
the new private installation. The first attempt to relocate that build
lost its absolute library search path. Keeping the original prefix
restored startup before the full rerun. These are targeted checks.
Full repository integration, hosted CI and production qualification
remain outside these results.
