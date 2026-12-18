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

The first source-build run (a2) exposed silent native execution in an
explicit transaction following EXPLAIN or while another portal remained
open. Standalone plan probes and actual scan notices distinguish these
cases. The open-portal SELECT is a required fallback control. The worker
verified both cases in a4. The integrated run under `all` counted five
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
Only the optional D mode loads the extra libraries. Fixture durability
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
  the shared replay helper. See `baseline` and `logs/baseline2`.
* The first repository mypy check detected a duplicate import of a test
  module. The helper now lives in the shared fixture. From the clone root
  `poetry run ruff format --check .` (280 files), `poetry run ruff check .`
  and `poetry run mypy .` (288 files) all exited 0. Mypy passed with
  and without the optional packages. The reviewer repeated the three
  commands. See `logs/lint2` and `logs/independent-lint`.
* A partial copy for PG core initially omitted the repository install
  helper. With the repository files restored in the separate build,
  `BUILD_TYPE=release LANG=C LC_ALL=C make -s -j5 postgres-check-v17`
  exited 0, 222/222. See `logs/pgcore`. This is a standard server check.
  Plugin behavior is covered in the dedicated gate.
* The local workflow matrix expansion selected the x64 release PG17
  without-LFC lane once for ordinary eligible PR and main events.
  Implementation, tests, build tools, installer and workflow changes
  all reach the same job without a path filter. The build-tools image
  tag includes its Dockerfile. The job receives the testing artifacts
  and Poetry environment before the private install. A failure propagates
  to the conclusion job. Deliberately excluding either the retry test
  or the RC replay test made the corresponding gate exit 1. Synthetic
  skipped, failed and erroneous JUnit cases were rejected. See
  `logs/ci`, `logs/negative` and `logs/independent-negative`.
* Both Git whitespace checks passed. The complete patch, including
  new files, reapplied with whitespace errors fatal. The evidence bundle
  includes link validation and hashes for the reapplied tree.

Hosted CI, x86-64 runtime verification, full repository integration and
human approval remain outstanding. This local result establishes neither
production readiness nor qualification for other PG or DuckDB versions.
