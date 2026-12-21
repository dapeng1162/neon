# Scan ablation protocol

## Preregistered cases

Use the PG17.5 release testing build with the private guarded extension
at the [phase-three installation](../../../test_runner/README.md#ltap-phase-three).
The fixed project reference is `b3df668`. The stage reference `3438259`
uses services from the previous phase-three working tree on `0ffd47b`,
including the optional WAL publisher binary. This experiment changes
no service binary.
Use the same PG and extension hashes for both service builds. This measures
the effects of cache and plan changes with a common client and plugin.
The fixed project does not supply its own guarded plugin.

| Case | Required evidence | State |
| --- | --- | --- |
| S1 | Check role and replica identity, cache settings, replay, expected ordered report, binding and both scan notices on accelerated queries, no native misrouting. Require page and cache deltas on large reads and retain plans | PASS |
| S2 | Check source snapshot, binary rows and sizes, Arrow and internal scan plans, exact output, delta and full refresh equivalence. Reject incomplete rows, mismatched results or accepting an old image as current | PASS |
| S3 | Closed PG17 smoke, raw campaign, complete cases, comparisons, static checks and independent review | PASS |

## Measurement

Use fresh tenants for each run. PG17 shared buffers are 32 MiB. Set LFC
on the replica to 64 or 256 MiB. Use 4,194,304 integer facts and 1,024
weights for the full campaign and 65,536 facts for smoke. Use the existing
two DuckDB threads and 256 MB engine setting. No other load. Collect
initial and repeated scans separately. Include native PG, guarded PG,
a scan and aggregate control, and preaggregation. Time each client operation
through complete retrieval using a monotonic clock. There is no concurrent
TP window to align with transaction logs. Keep the separate mixed gate
and its clock checks unchanged.

For the local cache record COPY, conversion, resident column bytes, build,
initial and repeated execution, update plus refresh costs and output checks.
Separate the engine, snapshot and transport differences. No speedup on this
path by itself qualifies a live report. Keep validation outside measured
queries and account for required work before a hit.

Run four serial blocks rotating A, B, C, D. A and B use the fixed and
stage services respectively with 64 MiB. C and D use the corresponding
services with 256 MiB. Alternate query order across blocks after warmup.
Report medians and ranges. Compare like-for-like initial and repeated
report latency against both applicable reference distributions, treating
a regression above 20 percent separately from the target improvement.
Compare the rewrite with its unmodified query. Counterfactuals and new
standalone operations have absolute costs. No outlier removal. Missing
cells, false routes, incomplete evidence and unexpected rows invalidate
a comparison. No inference about mixed TP performance, production RC
safety, or large-scale deployment follows from a passing isolated run.

## Order and controls

Design 1 received independent approval for an isolated diagnostic.
Freeze the order as ABCD, BCDA, CDAB, DABC. On every fresh replica
clear shared buffers and measure one first guarded read. Then time
one call per path, rotating guarded, native, scan-only grouped sum and
native rewrite one position per block. Keep planned parallelism and use
the whole quiet replica for counter deltas, including workers.
For the two local representations take one initial read and three
repeats per query. Alternate Arrow first on odd blocks and internal
tables first on even blocks. Execute the original pair followed by the
preaggregated pair. Use the median of each triple, then the median of
the four blocks. Compare only the same SQL and engine for storage effects.
Use a single clock per duration. The preliminary small and large probes
are setup checks and cannot fill a campaign cell.

After the read experiments update the amounts at keys 1 and N/2 + 1
in one confirmed commit. Use a new snapshot after replay. Copy only
those keys, replace their two 4,096-value amount chunks and verify all
columns against a full rebuild in that same snapshot. Require different
totals on the old and new images and verify both. This is an optimistic
refresh cost with a known complete key list and unchanged dimension.

S2 also includes an approved batch-size probe. Run the identical SQL
over a one-chunk copy after each Arrow and internal table pair. Charge
the combine and registration work separately. Original chunks share a
backing allocation. This probe varies batch boundaries, including their
effect on parallel execution. It does not simulate fragmentation.

## ECS campaign

Run on one AMD EPYC 9T24 ECS instance with 16 vCPUs and 61 GiB RAM,
Linux x86-64, PG 17.5 at `1e01fce`, release services with the testing
feature, and the same PG and plugin hashes across all cases. The Rust service
sources differ only in the stage addition of the optional `ltap_wal`
binary and its Cargo entry. The test does not run that binary. PG17 was
built from the pinned submodule. After building the guarded plugin, the
Neon PG extensions from that same PG build were installed in its prefix.
The runner and services ran as an unprivileged user in an isolated network
namespace. The data directory, including LFC, was on tmpfs. These
measurements include the local Pageserver path and do not estimate SSD
or cross-machine latency. Client-side times include result retrieval.
The extra wheels were PyArrow 26.0.1, DuckDB 1.4.4 and NumPy 2.3.5 with
Python 3.11.9. The in-process PG plugin uses DuckDB 2.0.1.

The small run checks collection, execution, teardown, 25 invalid
measurements and replay. It does not contribute a latency sample.
An earlier local campaign stopped in A2 and had a teardown error. No
local sample contributes to the ECS comparison. See the
[replay commands](../../../test_runner/performance/README.md#ltap-scan-ablation).
The artifact contains the manifests with binary and source digests,
per-case collection, JUnit results, counters, plans, ordered reports and
individual measurements. The summary preserves unrounded numbers.

The 4,194,304-row fact heap spans 22,672 PG pages. Binary COPY of the
fact and dimension transfers 109,070,378 bytes including framing. The
uncompressed Arrow data buffers total 50,339,840 bytes. This excludes
transient sort and COPY buffers, chunk metadata, DuckDB and materialized
copies. It is not peak resident memory. The 1,024 chunks each contain
4,096 fact rows. The controlled update changes one amount in each of
two distinct chunks. Replacing those two value buffers copies 32 KiB.

### Findings

All 16 large cases executed once with distinct tenants. The offline
summaries matched both on ECS and after transfer. All 20 latency
comparisons below meet the 20 percent bound. The largest increase was
0.91 percent on the first guarded read. Its range overlaps the reference
and it still needs about 22,700 page requests. A larger LFC did not
make the first scan faster in any consistent way.

* With the stage services, increasing replica LFC from 64 to 256 MiB
  reduced repeated guarded latency from 4,620.52 to 1,636.79 ms. Heap
  reads remained at a median 22,496. LFC hits replaced all GetPage
  requests. The 2,890 ms accumulated GetPage wait disappears. This
  isolates the cost of fetching a working set too large for the smaller
  cache. It does not partition the remaining time into heap decoding,
  execution and synchronization.
* After page reuse, the main native PG cost is processing the expanded
  join. The exact integer identity for each bucket is
  `sum(amount * weight) = sum(amount) * sum(weight)` where the left sum
  covers all matching pairs and the right sums use each input once.
  The measured DuckDB join cardinalities are 134,217,728 and 32. The PG
  plan places both aggregates below the join in the second case. The
  rewrite reduces native latency by 76.21, 76.88, 96.94 and 96.95 percent
  in A through D. In D it takes 154.35 ms, close to the 155.86 ms
  fact-only control. No production change to SQL or routing was made.
* In D, COPY accounts for about 86 percent of the 862.62 ms Arrow
  build. Combining chunks costs another 4.07 ms plus registration.
  The original report changes little with batch count. After reducing
  the join, warm reads cost 24.23 ms on chunked Arrow, 13.57 ms on
  combined Arrow and 6.60 ms on internal tables. Loading the latter
  adds 165.37 ms. These three paths share a DuckDB version. Comparing
  their times directly to the plugin cannot isolate the effect of the
  representation.
* To estimate reuse, for each block compute
  `(build + first + (N - 1) * warm) / N`. Compare its median over
  blocks to the median PG rewrite in that cell. For the preaggregated
  report the first cheaper integer N is 3 in A and B and 7 in C and D
  for all three representations. For C, the internal table estimate
  at seven reads is 153.40 ms against 153.52 ms in PG. Differences
  this small are within run-to-run variation. This model includes the initial
  query and build, excludes setup, validation, concurrent writes and
  invalidation, and assumes one unchanged snapshot. Only one initial
  and three warm executions were timed per query.
* D's known-key Arrow refresh takes 3.81 ms versus 793.76 ms to
  rebuild after replay. Both exclude the write, replay wait and query.
  One replay wait in A reached 52.14 ms and is retained. A full-image
  equality check at the new cut validates this particular replacement.
  It does not establish a complete change feed or an RC cache hit.

Prioritize measuring the bounded PG rewrite with a realistic LFC budget
under concurrent writes. For reusable independent analytical snapshots,
try a local column image with large scan batches and selective replacement.
Require a complete change source, visibility and privilege checks, a
memory budget and a safe fallback on gaps before proposing online reuse.
The isolated results do not qualify the phase-three mixed workload.

### Results on the full fixture

Times in milliseconds. Each cell is the median and range over four blocks.
Counters are counts. GetPage requests combine prefetch and synchronous
requests. Wait durations accumulate across processes.
The `order` measurement is included in `convert`. The `arrow_build`
measurement sums COPY, conversion and registration per run. The totals
for `flat_build` and `ctas_build` start from that cost and add combination
and registration, or table creation, respectively. The `delta` and
`rebuild` rows include registration. Components are summarized separately
and their medians need not add up to the median total.

| Measure | A | B | C | D |
| --- | ---: | ---: | ---: | ---: |
| `first` | 4704.37 (4652.72–4757.11) | 4630.41 (4618.29–4669.34) | 4672.74 (4649.20–4709.56) | 4653.62 (4624.72–4837.54) |
| `guarded` | 4626.04 (4588.79–4716.30) | 4620.52 (4611.45–4645.20) | 1630.88 (1622.22–1648.44) | 1636.79 (1631.82–1638.38) |
| `native` | 5884.40 (5870.66–6163.12) | 5941.18 (5828.72–6133.02) | 5023.02 (5008.28–5042.50) | 5064.71 (5013.75–5138.00) |
| `scan` | 1414.02 (1350.21–1437.22) | 1367.71 (1356.04–1386.34) | 152.45 (152.19–154.17) | 155.86 (154.19–156.45) |
| `rewrite` | 1399.65 (1376.77–1435.49) | 1373.70 (1343.08–1410.39) | 153.52 (151.75–155.76) | 154.35 (152.32–157.31) |
| `first_req` | 22714.00 (22711.00–22714.00) | 22714.00 (22714.00–22714.00) | 22701.00 (22701.00–22701.00) | 22701.00 (22701.00–22701.00) |
| `guarded_req` | 22496.00 (22352.00–22640.00) | 22496.00 (22352.00–22640.00) | 0.00 (0.00–0.00) | 0.00 (0.00–0.00) |
| `native_req` | 22620.50 (22417.00–22758.00) | 22621.00 (22417.00–22759.00) | 0.00 (0.00–0.00) | 0.00 (0.00–0.00) |
| `scan_req` | 22528.00 (22416.00–22757.00) | 22528.00 (22416.00–22758.00) | 0.00 (0.00–0.00) | 0.00 (0.00–0.00) |
| `rewrite_req` | 22496.00 (22416.00–22758.00) | 22496.00 (22416.00–22757.00) | 0.00 (0.00–0.00) | 0.00 (0.00–0.00) |
| `first_wait` | 2967.17 (2915.88–3004.75) | 2912.48 (2896.00–2921.95) | 2935.27 (2907.72–2971.97) | 2929.62 (2903.60–3058.76) |
| `guarded_wait` | 2878.83 (2851.86–2939.12) | 2890.42 (2854.68–2899.50) | 0.00 (0.00–0.00) | 0.00 (0.00–0.00) |
| `guarded_lfc` | 0.00 (0.00–0.00) | 0.00 (0.00–0.00) | 22496.00 (22352.00–22640.00) | 22496.00 (22352.00–22640.00) |
| `guarded_heap` | 22496.00 (22352.00–22640.00) | 22496.00 (22352.00–22640.00) | 22496.00 (22352.00–22640.00) | 22496.00 (22352.00–22640.00) |
| `copy` | 3708.68 (3687.94–3823.88) | 3706.82 (3687.55–3711.62) | 735.27 (726.43–742.55) | 739.21 (723.99–746.86) |
| `convert` | 124.37 (122.52–126.20) | 123.49 (122.62–124.29) | 123.46 (122.58–126.80) | 123.84 (122.64–127.76) |
| `order` | 8.49 (8.45–9.66) | 8.61 (8.45–9.54) | 8.66 (8.45–9.64) | 8.44 (8.27–9.36) |
| `register` | 0.67 (0.65–0.68) | 0.66 (0.65–0.68) | 0.66 (0.65–0.69) | 0.66 (0.66–0.67) |
| `arrow_build` | 3833.71 (3812.55–3949.34) | 3830.93 (3811.18–3836.30) | 859.03 (853.88–866.53) | 862.62 (852.41–872.34) |
| `ctas_load` | 169.24 (165.20–198.74) | 167.06 (164.18–170.06) | 169.72 (164.57–171.94) | 165.37 (163.55–170.83) |
| `flatten` | 4.02 (3.95–4.14) | 4.16 (3.94–5.03) | 3.98 (3.95–4.02) | 4.07 (3.96–4.08) |
| `flat_register` | 0.97 (0.95–1.02) | 0.96 (0.95–0.98) | 0.98 (0.96–1.00) | 1.01 (0.97–1.04) |
| `flat_build` | 3838.74 (3817.50–3954.38) | 3836.52 (3816.27–3841.20) | 864.01 (858.87–871.44) | 867.64 (857.48–877.43) |
| `ctas_build` | 4017.55 (3982.09–4114.54) | 3998.06 (3975.63–4005.97) | 1027.73 (1020.50–1038.46) | 1027.99 (1015.96–1043.17) |
| `arrow_first` | 799.00 (797.95–806.81) | 798.75 (796.37–807.25) | 796.73 (793.09–804.83) | 796.64 (795.57–797.45) |
| `flat_first` | 793.87 (787.23–814.05) | 793.16 (786.98–800.42) | 790.55 (788.96–793.45) | 793.94 (792.25–802.14) |
| `ctas_first` | 392.10 (386.46–398.41) | 391.06 (387.30–395.53) | 387.10 (385.31–389.31) | 388.43 (386.57–403.55) |
| `arrow` | 799.24 (798.69–807.46) | 797.31 (795.10–801.44) | 797.78 (796.01–803.48) | 797.89 (794.95–799.53) |
| `flat` | 796.03 (790.89–799.82) | 793.17 (789.89–807.29) | 794.47 (789.75–796.02) | 793.97 (789.79–796.84) |
| `ctas` | 389.83 (387.79–391.08) | 387.78 (386.17–390.21) | 388.17 (385.45–389.05) | 389.56 (385.38–396.85) |
| `arrow_preagg_first` | 25.04 (24.86–32.63) | 24.79 (24.52–26.10) | 25.03 (24.85–25.25) | 31.57 (24.49–33.93) |
| `flat_preagg_first` | 13.70 (13.41–14.40) | 13.40 (13.32–13.68) | 13.52 (13.44–14.21) | 14.37 (13.95–14.89) |
| `ctas_preagg_first` | 7.08 (6.91–7.69) | 6.94 (6.85–6.99) | 6.94 (6.83–7.08) | 6.92 (6.86–7.33) |
| `arrow_preagg` | 25.01 (24.04–27.61) | 24.30 (24.17–24.69) | 24.48 (24.39–24.82) | 24.23 (24.09–24.78) |
| `flat_preagg` | 13.48 (13.37–13.60) | 13.37 (13.31–13.41) | 13.51 (13.24–13.81) | 13.57 (13.25–14.26) |
| `ctas_preagg` | 6.45 (6.33–6.64) | 6.46 (6.22–6.67) | 6.67 (6.37–6.68) | 6.60 (6.30–6.83) |
| `update` | 7.95 (7.67–9.61) | 8.04 (7.95–8.49) | 7.67 (7.03–8.22) | 7.96 (7.33–8.42) |
| `replay` | 1.74 (1.64–52.14) | 1.70 (1.64–1.74) | 1.66 (1.64–1.68) | 1.67 (1.66–1.76) |
| `delta_copy` | 2.31 (2.05–2.37) | 2.14 (2.09–2.91) | 2.42 (1.94–2.50) | 1.97 (1.93–2.00) |
| `delta_convert` | 0.19 (0.18–0.20) | 0.19 (0.18–0.20) | 0.19 (0.18–0.19) | 0.20 (0.18–0.21) |
| `delta_apply` | 0.77 (0.75–0.77) | 0.77 (0.76–0.80) | 0.78 (0.76–0.80) | 0.76 (0.74–0.79) |
| `delta_register` | 0.86 (0.81–0.94) | 0.85 (0.82–0.88) | 0.89 (0.84–0.92) | 0.86 (0.84–0.94) |
| `delta` | 4.12 (3.81–4.28) | 3.97 (3.90–4.71) | 4.25 (3.83–4.34) | 3.81 (3.77–3.81) |
| `rebuild` | 3756.27 (3747.16–3806.52) | 3785.98 (3734.22–3811.12) | 797.46 (788.42–817.29) | 793.76 (789.61–798.92) |
| `delta_query` | 802.47 (800.90–805.79) | 804.22 (801.17–810.24) | 803.61 (801.40–813.47) | 801.12 (792.30–813.43) |
| `rebuild_query` | 798.85 (797.06–823.58) | 804.21 (800.44–807.79) | 802.65 (795.99–810.30) | 798.67 (788.38–805.21) |

Change in replica latency as a percentage of each reference. A positive
number denotes a regression.

| Path | C/A | C/B | D/A | D/B |
| --- | ---: | ---: | ---: | ---: |
| first | -0.67 | +0.91 | -1.08 | +0.50 |
| guarded | -64.75 | -64.70 | -64.62 | -64.58 |
| native | -14.64 | -15.45 | -13.93 | -14.75 |
| scan | -89.22 | -88.85 | -88.98 | -88.60 |
| rewrite | -89.03 | -88.82 | -88.97 | -88.76 |

### Verification scope

Independent review reproduced the per-case checks and the 20 comparisons
from the archived measurements, including the cost model. Ruff format
and lint, mypy, the workflow syntax and local documentation links passed.
Hosted CI has not run. This verifies the isolated study only. Production
RC routing, mixed TP latency, recovery and the phase-three publication
gate are outside its scope.
