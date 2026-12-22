# Online replica verification

## Matrix before implementation

| ID | Cases and falsifiers | State |
| --- | --- | --- |
| V1 | Existing PG17 guard assertions plus paired versus reduced plan, actual path counters, ordered reference under es_snapshot, optional generic/custom parameter, extreme and negative keys, zero, NULL/empty, duplicates by key, fallback, RLS, column ACL and slot/portal checks | PASS |
| V2 | Arrow miss, hit with different parameter, large batches, full change rebuild, separate backend, error then successful reuse/rebuild, bounded memory and unsupported path | PASS |
| V3 | Slice counts and correct results for sparse commits, insert/growth, delete, updates of both tables, replay while cursor open, uncommitted transaction followed by commit and abort, cross-group updates with checked CTIDs, COPY growth, VACUUM FULL, DDL/truncate, overflow, a lower XID committing last, tracking disabled and unsafe recovery policy. Never consume a dirty image on error | PASS |
| V4 | Fixed protocol below, negative replay checks for missing results, wrong paths, stale rows and skipped tests. CI quick run and previous guard tests through scripts/ltap_phase3.py and a separate smoke invocation | PASS |
| V5 | Review whole delta from ef4200a, reproducibility from clean tree, PG17 release testing build, Python static checks and CI selection, limitations | PASS |

## Performance protocol

Same ECS, serial fresh tenants, PG17.5, one Pageserver and one Safekeeper,
same-timeline replica, RC, 32 MiB shared buffers, 256 MiB LFC, 2 DuckDB
threads. Report 4194304 facts and 1024 weights over 32 buckets. Use 65536
facts for CI smoke. Match primary and replica PG capacity settings and require wait for
CLOG overflow in all arms. After startup generate 1025 committed WAL-bearing
transactions on an unrelated relation and wait for replay, covering Neon's
1024-XID checkpoint rounding. Prime the heap via PG before the first measured report
to distinguish cold column construction from remote fetch. One client.
A uses project services b3df668 and B stage services 0ffd47b with the
unchanged private guard at ef4200a (the same plugin control on both, since
older services predate the plugin). Candidate uses stage services as
ef4200a introduces no runtime server delta. Compare the new build in default guard mode O,
paired row join J, preaggregation P, full Arrow R, selective
Arrow D. Four rotations of ABOJPRD, moving one place per block. Use one
first read, three repeated reads, then a synchronous sparse update of two
distant facts and replay followed by the same report. Compare first, median
repeat and post-change latency separately, in ms. Report min/median/max
over four blocks. Every candidate intended for use (O/P/R/D) must stay
within 20% of both baselines on all three medians. Also report J against both baselines.
Require matching execution counters, zero fact buffer accesses on hits and
positive sub-table accesses on selective post-change reads. Require P faster than J, R faster than P on
repeat and D faster than R after change, with path evidence. Counters and
write/replay timings explain the experiment. There is no new primary code
on the write path. Concurrent TP throughput and production admission remain
outside this isolated campaign. Retain failures and missing coverage.

## Review and evidence

Independent review required the wait policy, a clean snapshot for reuse,
priming and explicit path counters. Revision 2 passed design review.
The independent code review verified the PG17.5 redo and transaction
frontier ordering. It also recommended cross-group non-HOT updates and
stronger offline counter checks. Both have dedicated negative or
integration cases. A transactional replay marker can itself be in flight.
A bypass in a measured cell invalidates the sample.

### Build and checks

* Linux x86-64 ECS, AMD EPYC 9T24, 16 vCPUs, 61 GiB RAM. PG17.5
  1e01fce and release Neon binaries with testing enabled. Isolated network
  namespaces, non-root test processes, disposable tenants, single-host
  local storage with test durability settings. Private pg_duckdb 1.2.3
  with DuckDB 2.0.1 built by scripts/ltap_pg_duckdb.sh using --guard.
  The installer checked all three pinned archives on both Linux x86-64
  and AArch64.
* AArch64 PG17.5 compilation and standalone arithmetic checks covered the
  integer limits and weight group cap. PyArrow 26.0.1 imported both Arrow
  C Data columns at lengths 0, 23680 and 37248 from the isolated batch
  test. The ring test compared 160000 randomized wrap and overwrite
  inputs. These supplemental checks used allocation and state stubs.
  The independent reviewer repeated the ABI and sanitizer checks.
* The local AArch64 guard suite passed all ten SQL cases followed by one
  guard mix case. A preliminary COPY test filled the 65536-entry ring when
  index page traffic was included. The final growth case uses two COPY
  intervals and checks each refresh. The 16-entry overflow case separately
  requires a complete rebuild. Discarded setup attempts included a driver
  placeholder escaping error and an invocation without execute permission.
* The earlier comparison script accepted impossible batch, event and block
  counts offline. The final validator rejects these, including non-integers.
  Test and measurement inputs are unchanged. The evidence archive retains
  the original runner alongside the stricter replay script.
* The dedicated x64 release PG17 CI job selects the guard suite and a
  smoke comparison. Its run_cases entry checks exact names at collection
  and exact successful JUnit results after execution. Static workflow
  and shell validation and missing, duplicate, failed, errored and skipped
  case counterexamples passed. Hosted CI was not run.

### Spill control

The initial x86-64 guard run passed all six new cases available at that
point plus two original cases. The existing spill test failed before
trying local file access. At the same 24 MB budget, the previous guard
reproduced the same allocation failure. Three paired trials with that
binary reached OOM at two threads and the expected local filesystem denial
at one thread. The spill subcase now fixes one DuckDB thread, preserving
the original 24 MB limit, input size, denial and directory checks. The
separate 1 MB OOM test and thread-count checks stay in place. The
comparison still uses two DuckDB threads on every arm.

## ECS measurements

Client latency in ms, median [minimum, maximum] across blocks.

| Arm | First | Repeat | Changed |
| --- | ---: | ---: | ---: |
| A | 1635.81 [1630.70, 1640.98] | 1640.01 [1639.12, 1643.27] | 1638.48 [1633.35, 1640.66] |
| B | 1654.39 [1631.54, 1660.36] | 1639.23 [1636.77, 1647.44] | 1639.43 [1630.98, 1656.23] |
| O | 1634.18 [1624.88, 1638.69] | 1637.26 [1627.31, 1647.73] | 1630.83 [1622.95, 1650.20] |
| J | 262.00 [261.33, 262.18] | 260.61 [259.95, 261.19] | 260.09 [259.63, 261.41] |
| P | 156.09 [155.30, 156.34] | 154.32 [153.26, 155.11] | 154.21 [152.60, 157.66] |
| R | 189.92 [189.01, 191.94] | 10.92 [10.90, 11.01] | 179.47 [178.02, 183.49] |
| D | 190.30 [189.94, 200.17] | 10.91 [10.88, 10.92] | 12.40 [12.37, 12.43] |

Latency changes in percent. Each pair compares with A then B.

| Arm | First | Repeat | Changed |
| --- | ---: | ---: | ---: |
| O | -0.100 / -1.222 | -0.167 / -0.120 | -0.467 / -0.525 |
| J | -83.984 / -84.164 | -84.109 / -84.102 | -84.126 / -84.135 |
| P | -90.458 / -90.565 | -90.590 / -90.586 | -90.588 / -90.593 |
| R | -88.390 / -88.520 | -99.334 / -99.334 | -89.047 / -89.053 |
| D | -88.367 / -88.498 | -99.335 / -99.335 | -99.243 / -99.243 |

| Comparison | Stage | Speedup | Latency change |
| --- | --- | ---: | ---: |
| P vs J | repeat | 1.69x | -40.783% |
| R vs P | repeat | 14.13x | -92.922% |
| D vs R | changed | 14.47x | -93.089% |
| D vs P | first | 0.82x | +21.911% |
| D vs P | repeat | 14.15x | -92.933% |
| D vs B | repeat | 150.30x | -99.335% |
| D vs B | changed | 132.18x | -99.243% |

J and P share the same provider, key lookup and heap scans. P reduced the
number of multiplications from 134217728 to 32. The difference between
the old guard and P also includes replacing the execution engine and its
scan bridge. Do not attribute that entire difference to the rewrite.

The fact heap contained 25116 pages (196.22 MiB, fillfactor 90). Each
cache scan consumed 197 Arrow batches with up to 21376 rows per batch.
On repeat both Arrow modes recorded zero fact buffer accesses. After the
commit R read all 25116 pages. D reloaded two groups, touching exactly 256
pages. Weights were read under the same query snapshot in all cases.
The cache holds no precomputed result. D took 21.91% longer than P on
the first read. This comparison isolates the cost of building the
columns within the candidate. P is the better option for a single
report. In these runs a second unchanged read more than covered the
extra construction time. Sparse update results do not predict performance
when the ring overflows or the replica rarely reaches a clean horizon.

All 140 measured reports were checked against independently derived rows.
The actual transaction and replay waits are separate diagnostic series in
summary.json. The local service settings do not provide production
durability or a primary freshness guarantee. Neither ambient writes during
the measured queries nor sustained TP performance of the new modes were
tested. The existing mixed test covers the default guard only.

All 30 directional comparisons stayed inside the 20% gate. Default-mode
differences are within observed latency variation. One D replay wait took
50.74 ms, including a 50 ms polling interval after a progress check missed
the marker. The D replay wait median was 0.36 ms. This outlier is retained.
These waits cannot measure sub-millisecond replay lag precisely.

## Final evidence

The [guard entry](../../../test_runner/regress/ltap-guard.md#build-and-test)
and [campaign commands](../../../test_runner/performance/README.md#ltap-online-report-ablation)
ran from the ef4200a base with this increment. The PG17 guard shared
library SHA-256 was
`65086f9d44396596204cbe4b4d9b5734076455a2321132e2f2b76812c977b9e6`.
The earlier guard was
`ad3e6ff317ba8251e309bdfffc890ac4d5f97b3d8b53cb49050f0dacdab0c563`.
No standard PG core or Neon service sources changed.

| Evidence | Outcome |
| --- | --- |
| V1–3, guard | Both architectures ran 7 new and 3 original PG17 regressions plus 1 default guard mix case. Exact collection and JUnit, no skips. The corrected spill check also passed with the previous x86-64 guard |
| V4, smoke | One ECS cell, 21 invalid variants rejected. Collection and JUnit negative tests also reject incomplete runs |
| V4, full | All 28 cells passed. Four rotations, seven arms, no retries. Both the measured and stricter runners reproduced the summary. All 101 downloaded measurement, test and build identity records matched ECS checksums |
| V5, integration | Clean patch application at ef4200a and the combined series at 0ffd47b. Ruff format and lint passed for the workspace, mypy passed for 312 Python files. All 89 internal documentation links and anchors checked |

The evidence archive contains the manifests, per-cell collection and JUnit,
cache.json samples, summary.json, the latency CSV and offline replay tools.
The guard results include the PG transaction log for the mix control.
Synthetic data directories are disposable. Hosted CI, full PG core regression,
an online service deployment, high-availability failover and general SQL
equivalence remain unverified. This experiment leaves the earlier phase
three mixed-load and publication qualification decisions unchanged.

The independent verifier checked all 24 files from ef4200a, recomputed
70 metric series, 30 baseline comparisons and the three target benefits,
and verified the guard and smoke outcomes against collection and JUnit.
V1–V5 passed for this private report family. This review does not replace
human PR approval. No merge or production rollout is part of this result.
