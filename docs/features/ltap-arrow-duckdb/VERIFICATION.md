# PG17 Arrow and DuckDB verification

The initial matrix preceded implementation. Run release PG17 testing
builds through scripts/ltap_phase3.py and scripts/ltap_cache.py with the
dedicated guard install. The exact collection and JUnit checks must fail
on a missing, skipped or failed named case. Preserve old controls.

| ID | Required observations and falsifiers | State |
| --- | --- | --- |
| V1 | All DuckDB modes, stream rows and join cardinalities, same-snapshot ordered PG reference, negative and extreme keys, duplicates, NULL and generic/custom predicate, empty input, ACL/RLS, delayed cursor, cancellation/error recovery, bounded resources | PASS for tested modes |
| V2 | Actual batches and two-group refresh, zero fact accesses on hits, all phases, fail replay on false engine, stale rows, missing samples or counter mismatch. ECS rotations below | PASS on ECS |
| V3 | Busy read with unrelated writes and dirty groups, repeated pending reads, low XID commit only, subabort, rollback, growth, old portal, mode switch, overflow and refresh errors. Native reference at the same snapshot. Assert reused and refreshed groups | PASS |
| V4 | Compare primary provisioning, first and repeat replay, throughput, WAL per commit, ingest and P50/95/99, actual concurrent reports. Retain historical failures. Four rotations of same fixed 10000-transaction four-client workload before long and scale profiles | Historical repeat and held-writer failures. See [requalification](#p0-mixed-workload-requalification) |
| V5 | Preserve B4/B8–10 and P in incremental publication matrix, independent reader and per-commit 30 s including idle, replay and failures | PARTIAL |
| V6a | [Independent sessions](PLAN.md#s1-admission-qualification), strict native fallback, lock release, delayed portals, selective refresh per PID | PASS |
| V6 | Compare new shapes to same-snapshot native results, type and resource boundaries, cost choices, pressure and role changes | PENDING |
| V7 | Full series, closed selection and workflow triggers, formatting, clean replay, independent review. Hosted CI reported separately | Local checks complete, performance blocked |

V2 inherits the [ECS protocol](../ltap-replica-cache/VERIFICATION.md#performance-protocol).
Use b3df668 and 0ffd47b services and original guard for A and B, stage
services for all experiments. Four rotating serial blocks, same 4194304
facts / 1024 weights, 256 MiB primed LFC, 32 MiB shared buffers, two
threads, 256 MiB DuckDB, fresh tenants and single reader. First, median
of three repeats, two distant committed changes then catch-up then changed.
Keep writes and replay waits separate. Compare medians and ranges of
first/repeat/changed latency for every candidate against both bases,
20% maximum regression per metric. Measure C preaggregation and C delta
as additional controls, DuckDB raw join vs preaggregation on hits and
full vs selective replacement after change. Require the two directional
improvements. The 250/25/35 ms and 50x warm speedup goals are hypotheses.
Apply the 20% rule independently to both baselines in V4. Check raw paths,
timings and identities before accepting results. Record failed attempts.

Independent design review accepted E1–3. Keep borrowed batches alive through
engine teardown. Treat a retained bit as a change even without a new event.
Check a switch to C after commit-only replay. Run the existing A/B/O/J/P/R/D
controls and extend the rotations in order with F (duck_join full),
G (duck_preagg full), H (duck_delta selective). V1 checks executed stream
row counts and measured input to the final aggregation or matching groups.

V4 design 2. Reject plugin registration on the writer, a missing opt-in
or role accepted as authorized, a generic plan leaking modes, a fetch
after role change, a missing busy hit or a false PG reference. Confirm
startup, replay and executed streams on the same ECS. Four rotations of
A/B pure TP, M/N native PG on fixed/stage and H replica-only duck_delta on stage
services. Fixed 65536 facts, 1024 weights, one report every 500 ms
starting 100 ms after stream launch, 256 MiB LFC, 32 MiB shared buffers.
All three mixed arms (M, N and H) hold the same unrelated pending change. Check each TP
metric and primary startup against A and B, replica startup, first and
repeat replay check and report latency against both M and N (each within 20%). Keep the previous
plugin's results separately. Measure ranges and require faster reports than both. Use ABMNH rotations.
Check missing role even for superusers, a nonmember with SELECT, a
member without SELECT, revoked membership, a conflicting FDW and generic
plan switches from duck_delta to guard and C. Retain original authorization
source and mode across FETCH. No access to plugin user metadata for
unregistered execution.
Use identical workload role DDL and report it separately. Check
_transactions and _overlap plus each mixed report's pending hit.

V2 follow-up U. Keep the original ten-arm full run. Design 3 adds a separate four-block rotating ABHU study using the same
configuration. A and B retain the original guard, H and U use the same
new binary. Preserve all three end-to-end gates, count fresh and reused
instances, record initialization time and RSS, require warm improvement
vs H, <=20% regression vs H on other comparable query metrics and the
original 20% gates vs A and B. Require actual new connections with
changing thresholds, weights and facts, role and budget reset, error and
cancel recovery, zero borrowed descriptors at connection close, a fresh
session and unchanged older modes. Dedicated CI smoke and replay.

V4 cold-backend repair. Require two unrelated built-in functions on
fresh connections, no eager extension metadata and subsequent evidence
of metadata initialization. Verify a same-name user function, registered
conflict, direct and nested DuckDB-only expressions, prepared execution
and revoked authority. Preserve the old result and rerun all four ABMNH
rotations on the same host. Include first report and both replay checks.
Do not warm the monitor before timing. Keep original cadence and thresholds.

V4 steady follow-up. After the fixed comparison passes, repeat the
protocol as a separate profile. In each cell append a 60-second steady
run to the 10000 transactions. Keep the same four PG clients, same
reader, held XID and cache. Check replay progression over the interval,
keep the actual completion logs and check continuity of source identity,
times and LSNs. Require complete 100/500 ms cadence, exact pending hits
and no refresh in both phases and a final resolved hit. Keep all original
fixed comparison gates. Gate steady throughput, WAL, ingest and P50/95/99
against each pure TP control and require lower steady report latency than
both native controls. Check directions and the 20 percent limit separately.
Retain any failed profile, including missing overlap and ring loss.

V4 deferred loading. Reject a linked engine, a mapped engine in the
postmaster or during monitoring, EXPLAIN and native fallback. Require
real mapping at first execution, SQL equivalence and measured Arrow
rows. Cover permission and mode changes, changed pages, generic plans,
cancellation and errors, registered or FDW conflict, an unavailable or
incompatible backend module and installation isolation. Run both
profiles on a clean prefix, including four full rotations after the
fixed gate passes. Preserve old controls and previous failures.

Review follow-up. Require privilege revocation before first FETCH and
between partial fetches, a valid column grant, a range check on the
startup slot and ring limits, rejection of unknown private settings and
invalid booleans. Keep the initial PG check. For the steady trial check
the [raw timestamps and overlap](../../../test_runner/performance/README.md#replica-only-steady-profile)
in addition to transaction counts and cadence. An earlier checker
accepted a 60-second log compressed to 0.156 seconds. Retain the
counterexample along with shifted and out-of-order timestamps.

## Online report results

Linux x86-64 ECS, PG17.5 release testing, four serial rotations with
fresh tenants under the [report protocol above](#pg17-arrow-and-duckdb-verification).
All 40 cells and exact ordered results passed. Values are medians
(minimum–maximum) over the four cells per arm. The repeat observation
within a cell is the median of three. A and B use the prior guard, O
the new binary in guard mode, J/P streaming C without/with reduction,
R/D the C full/selective cache and F/G/H the three DuckDB modes.

| Arm | First ms | Repeat ms | Changed ms |
| --- | ---: | ---: | ---: |
| A | 1,645.56 (1,625.53–1,655.15) | 1,635.96 (1,627.51–1,645.11) | 1,646.29 (1,630.84–1,669.61) |
| B | 1,633.77 (1,628.46–1,635.46) | 1,647.73 (1,645.19–1,653.64) | 1,638.58 (1,626.95–1,680.29) |
| O | 1,626.39 (1,619.53–1,637.65) | 1,627.05 (1,621.18–1,649.51) | 1,623.71 (1,615.41–1,654.14) |
| J | 264.50 (262.34–265.29) | 265.16 (262.82–267.53) | 264.98 (262.30–267.04) |
| P | 155.77 (155.14–158.83) | 153.65 (153.40–157.63) | 153.16 (152.56–156.87) |
| R | 190.20 (187.81–191.62) | 10.92 (10.91–10.93) | 178.67 (176.95–180.01) |
| D | 190.20 (189.80–193.34) | 10.93 (10.92–17.50) | 12.37 (12.36–19.00) |
| F | 849.75 (848.65–850.91) | 661.51 (656.16–665.50) | 831.04 (820.88–834.08) |
| G | 214.10 (212.48–214.89) | 25.63 (25.60–25.78) | 195.20 (193.98–196.31) |
| H | 215.32 (213.36–215.53) | 25.77 (25.61–25.82) | 28.63 (28.40–28.97) |

| Pair | First % | Repeat % | Changed % |
| --- | ---: | ---: | ---: |
| O/A | -1.17 | -0.54 | -1.37 |
| O/B | -0.45 | -1.25 | -0.91 |
| J/A | -83.93 | -83.79 | -83.90 |
| J/B | -83.81 | -83.91 | -83.83 |
| P/A | -90.53 | -90.61 | -90.70 |
| P/B | -90.47 | -90.68 | -90.65 |
| R/A | -88.44 | -99.33 | -89.15 |
| R/B | -88.36 | -99.34 | -89.10 |
| D/A | -88.44 | -99.33 | -99.25 |
| D/B | -88.36 | -99.34 | -99.24 |
| F/A | -48.36 | -59.56 | -49.52 |
| F/B | -47.99 | -59.85 | -49.28 |
| G/A | -86.99 | -98.43 | -88.14 |
| G/B | -86.90 | -98.44 | -88.09 |
| H/A | -86.91 | -98.42 | -98.26 |
| H/B | -86.82 | -98.44 | -98.25 |


Changes are relative to each named baseline. Negative percentages
indicate faster queries. F delivered 134217728 joined pairs. Reduction
in G cut the joined groups to 32 and reduced repeat latency 96.13%.
All three DuckDB modes delivered 4194304 facts in 197 batches and 1024
weights in one batch. Repeats touched zero fact blocks. H reread 256
of 25116 fact blocks and reduced changed latency 85.33% versus G.
Against D the H latencies were 13.21%, 135.90% and 131.39% higher.
This C specialization remains a useful control. H missed the provisional
25 ms repeat goal. A/B comparisons passed. All measurements include the
SQL executor, with the LFC primed. Commit and replay wait are separate.

## Instance reuse results

A separate 16-cell campaign with the same configuration and a shared
H/U build measured the incremental effect of instance reuse.

| Arm | First ms | Repeat ms | Changed ms |
| --- | ---: | ---: | ---: |
| A | 1,630.16 (1,627.87–1,644.97) | 1,636.21 (1,634.43–1,641.22) | 1,637.34 (1,628.74–1,656.30) |
| B | 1,634.56 (1,629.60–1,655.94) | 1,638.98 (1,629.04–1,652.79) | 1,644.25 (1,634.22–1,658.95) |
| H | 212.93 (212.54–213.46) | 25.36 (25.20–25.71) | 28.76 (28.46–28.97) |
| U | 214.24 (209.85–219.68) | 14.61 (14.41–14.82) | 16.14 (16.05–16.56) |

| Pair | First % | Repeat % | Changed % |
| --- | ---: | ---: | ---: |
| H/A | -86.94 | -98.45 | -98.24 |
| H/B | -86.97 | -98.45 | -98.25 |
| U/A | -86.86 | -99.11 | -99.01 |
| U/B | -86.89 | -99.11 | -99.02 |
| U/H | +0.62 | -42.39 | -43.87 |


U improved both repeat and changed reads with a small first-read cost.
The first initialization medians were 16.65 ms for H and 16.71 ms for
U. By the third repeat they were 8.75 ms and zero. At that point median
reader RSS was 135210 KiB and 147860 KiB respectively, with one and two
threads. Both reported zero retained DuckDB buffer manager bytes.
In an independent AArch64 30000-query diagnostic with a small fixture,
U RSS rose from 67032 to 117156 KiB, peaking at 124320 KiB. The last
four observations ranged from 116164 to 120732 KiB. FD count stayed at
11 and thread count at two. Buffer manager accounting cannot establish
an RSS bound. Leave reuse opt-in. Long-lived multi-user pressure needs
separate qualification.

### Integrated guard rerun

The final integrated source was installed into a new guard prefix on
the same ECS. After the 21 guard cases, one mixed smoke and both cache
smokes passed, the original controls were used in four ABHU blocks.
All 16 cells and the original directional and regression checks passed.
The measurements below are independent of the first 16 cells. U was
113.3 and 112.8 times as fast as the prior A and B guard on repeat.
These ratios apply to the bounded report with a primed LFC.

| Arm | First ms | Repeat ms | Changed ms |
| --- | ---: | ---: | ---: |
| A | 1,639.49 (1,628.77–1,666.97) | 1,646.58 (1,627.68–1,655.39) | 1,635.24 (1,631.25–1,639.27) |
| B | 1,643.73 (1,631.25–1,657.15) | 1,638.65 (1,633.20–1,669.52) | 1,645.86 (1,643.61–1,653.02) |
| H | 213.31 (212.62–215.28) | 25.69 (25.55–25.89) | 28.56 (28.45–28.78) |
| U | 211.53 (211.08–212.54) | 14.53 (14.42–14.99) | 16.44 (16.23–16.63) |

| Pair | First % | Repeat % | Changed % |
| --- | ---: | ---: | ---: |
| H/A | -86.99 | -98.44 | -98.25 |
| H/B | -87.02 | -98.43 | -98.26 |
| U/A | -87.10 | -99.12 | -98.99 |
| U/B | -87.13 | -99.11 | -99.00 |
| U/H | -0.83 | -43.44 | -42.44 |

## Initial replica-only comparison

All 20 cells completed, each with 10000 transactions. The first replay
barrier failed the end-to-end gate. Each table of medians and ranges
is followed by directional degradation percentages. Positive means
worse. TP controls A/B have no reader. Native readers M/N and H share
an unrelated pending write. The writer never preloads pg_duckdb.

| Metric | A | B | M | N | H |
| --- | ---: | ---: | ---: | ---: | ---: |
| `ingest_bytes_per_second` | 4,639,288.82 (4,606,679.06–4,800,665.31) | 4,652,979.53 (4,618,785.83–4,831,046.22) | 4,985,514.74 (4,920,506.04–5,037,622.08) | 4,988,270.70 (4,971,952.83–5,045,182.95) | 5,090,516.11 (5,022,318.84–5,114,794.35) |
| `p50_us` | 312.00 (296.00–314.00) | 308.50 (302.00–315.00) | 338.00 (334.00–342.00) | 336.50 (335.00–340.00) | 331.50 (330.00–335.00) |
| `p95_us` | 368.50 (354.00–370.00) | 364.00 (358.00–371.00) | 393.00 (390.00–398.00) | 391.00 (388.00–395.00) | 386.50 (383.00–392.00) |
| `p99_us` | 398.50 (385.00–402.00) | 392.00 (386.00–401.00) | 426.50 (421.00–441.00) | 422.50 (421.00–426.00) | 418.00 (416.00–420.00) |
| `tps` | 12,329.89 (12,230.44–12,755.28) | 12,363.02 (12,274.19–12,837.88) | 11,375.19 (11,228.76–11,491.85) | 11,381.12 (11,343.87–11,511.16) | 11,618.44 (11,464.25–11,676.55) |
| `wal_bytes_per_commit` | 382.85 (382.66–383.12) | 382.88 (382.72–383.08) | 445.37 (445.21–445.49) | 445.41 (445.29–445.50) | 445.32 (445.23–445.48) |
| `primary_ms` | 117.59 (117.37–118.03) | 117.42 (117.31–117.79) | 117.59 (117.36–118.04) | 117.81 (117.72–117.90) | 117.74 (117.63–117.97) |

| Metric | M/A | M/B | N/A | N/B | H/A | H/B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `ingest_bytes_per_second` | -7.46 | -7.15 | -7.52 | -7.21 | -9.73 | -9.40 |
| `p50_us` | +8.33 | +9.56 | +7.85 | +9.08 | +6.25 | +7.46 |
| `p95_us` | +6.65 | +7.97 | +6.11 | +7.42 | +4.88 | +6.18 |
| `p99_us` | +7.03 | +8.80 | +6.02 | +7.78 | +4.89 | +6.63 |
| `tps` | +7.74 | +7.99 | +7.69 | +7.94 | +5.77 | +6.02 |
| `wal_bytes_per_commit` | +16.33 | +16.32 | +16.34 | +16.33 | +16.32 | +16.31 |
| `primary_ms` | -0.01 | +0.14 | +0.18 | +0.33 | +0.12 | +0.27 |

| Metric | M | N | H |
| --- | ---: | ---: | ---: |
| `replica_ms` | 120.12 (119.60–120.29) | 119.82 (119.53–120.68) | 121.28 (120.96–122.47) |
| `replay_ms` | 1.02 (0.97–1.09) | 1.03 (1.00–1.04) | 17.00 (16.95–22.36) |
| `repeat_replay_ms` | 5.49 (5.47–5.51) | 5.52 (5.51–5.52) | 5.40 (5.36–5.43) |
| `first_ms` | 262.07 (258.32–264.73) | 265.34 (260.09–267.71) | 45.07 (44.25–45.72) |
| `repeat_ms` | 243.15 (242.60–247.79) | 244.88 (243.39–246.92) | 12.82 (12.78–13.04) |
| `pending_ms` | 247.41 (246.79–248.60) | 245.85 (243.31–252.50) | 13.04 (12.87–13.22) |
| `resolved_ms` | 245.64 (244.02–247.92) | 245.87 (243.38–247.04) | 15.90 (15.77–15.99) |
| `mixed_ms` | 285.17 (281.09–286.70) | 285.38 (279.01–287.84) | 19.73 (19.38–21.20) |

| Metric | H/M | H/N |
| --- | ---: | ---: |
| `replica_ms` | +0.96 | +1.21 |
| `replay_ms` | +1568.09 | +1556.26 |
| `repeat_replay_ms` | -1.67 | -2.11 |
| `first_ms` | -82.80 | -83.01 |
| `repeat_ms` | -94.73 | -94.77 |
| `pending_ms` | -94.73 | -94.70 |
| `resolved_ms` | -93.53 | -93.53 |
| `mixed_ms` | -93.08 | -93.09 |


H reduced mixed report latency to 19.73 ms. The extra WAL per commit
was also present with native readers. Its impact and the TP tail latency
stayed within 20% for these short runs. The first barrier cost persisted
with page tracking disabled. A ten-cell diagnostic alternated native,
empty preload linked to libduckdb, full preload without tracking, full
preload with tracking and deferred catalog lookup, then reversed order.
The empty preload alone produced 16.95 and 32.46 ms barriers against
1.03 and 1.14 ms native. The first SQL call itself was around 1 ms,
with subsequent polls waiting on actual replay. Deferred catalog lookup
took 16.87 and 16.88 ms. This justified testing delayed library loading.


The subsequent four-block Design 4 run measured H/M/N first barriers
of 22.20 (16.85–27.30), 1.03 (0.99–1.09) and 1.00 (0.98–1.03) ms.
It failed by 2064.05% and 2118.70%. The other gates passed. The
special handling of scalar plans was withdrawn. There was no demonstrated
benefit to justify the additional planner and executor policy paths.

The first steady smoke exposed maintenance of the newly seeded table.
A background vacuum modified the fact heap and the expected pending hits
were lost. For the separate steady profile only, finish loading both
tables with manual VACUUM (ANALYZE) in every arm, leave automatic vacuum
enabled and verify actual maintenance counts during the run. Retain
the original fixed profile. A loaded local run failed the timing check.
The isolated rerun passed 120 steady hits and the final resolved hit.

## Deferred loading results

The first deferred build passed all 20 fixed cells. H had a first
barrier of 1.02 ms and a first report of 72.62 ms including loading.
That version and a later build with a 1.10 ms first barrier and
72.18 ms first report preceded the full ACL fix. Both remain in the
raw evidence as historical measurements.

A first ACL regression issued a diagnostic on the same backend as the
cursor. Independent testing removed that diagnostic and exposed stale
permission checks on four direct FETCH variants. After processing
invalidation messages the same cases passed. Table or column revocation,
membership loss and a conflicting FDW each raised 42501 both before the
first fetch and after a partial fetch. Revoking an unreferenced column
still allowed the original data snapshot. The new statement saw the
committed change. The permanent policy test failed against the earlier
binary and passed on the fixed one. A second pre-fix test accepted five
slots. The fixed loader rejects an invalid range, alias, unknown private
variable or malformed boolean at startup. Independent review exercised
45 settings.

The two concurrency cases use different non-superuser backends and
verify advisory lock ownership. A saturated reader returned native
rows only. Closing an occupied portal released the slot before COMMIT.
An execution error and rollback also released it. With two slots the
two old cursors kept their results across DELETE. Each reader refreshed
one of three groups and then hit its own cache. All five provider cases
passed on both AArch64 and the ECS. This establishes admission and
snapshot behavior with concurrent portals. Concurrent engine throughput
and total resident memory still need separate tests.

### Fixed profile with the final provider

The same ABMNH definitions and directional percentages apply. No
extension was installed on the writer. The first query includes
loading the library in the reader. Its mappings appeared only there,
after planning. All 20 individual cells completed. The comparison
failed one gate.

| Metric | A | B | M | N | H |
| --- | ---: | ---: | ---: | ---: | ---: |
| `ingest_bytes_per_second` | 4,618,781.69 (4,575,588.69–4,771,634.96) | 4,616,851.90 (4,555,145.47–4,704,666.32) | 4,998,208.24 (4,974,103.06–5,015,699.80) | 4,994,251.47 (4,945,697.38–5,012,121.64) | 5,045,229.14 (5,037,393.54–5,062,581.27) |
| `p50_us` | 312.00 (301.00–317.00) | 313.50 (306.00–320.00) | 337.50 (337.00–338.00) | 338.50 (337.00–340.00) | 334.00 (333.00–337.00) |
| `p95_us` | 365.00 (357.00–368.00) | 364.00 (362.00–367.00) | 388.00 (388.00–390.00) | 389.00 (388.00–390.00) | 384.00 (381.00–386.00) |
| `p99_us` | 392.50 (386.00–397.00) | 391.00 (389.00–394.00) | 419.50 (419.00–421.00) | 417.00 (415.00–420.00) | 417.50 (413.00–420.00) |
| `tps` | 12,273.01 (12,153.31–12,690.81) | 12,270.03 (12,103.78–12,506.86) | 11,404.59 (11,348.63–11,443.13) | 11,400.20 (11,294.30–11,437.56) | 11,520.06 (11,514.42–11,558.30) |
| `wal_bytes_per_commit` | 382.87 (382.70–383.02) | 382.79 (382.74–382.98) | 445.50 (445.47–445.51) | 445.22 (444.95–445.52) | 445.23 (444.59–445.50) |
| `primary_ms` | 117.92 (117.72–118.04) | 117.71 (117.65–118.11) | 117.72 (117.61–117.77) | 118.02 (117.65–118.49) | 118.00 (117.69–118.14) |

| Metric | M/A | M/B | N/A | N/B | H/A | H/B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `ingest_bytes_per_second` | -8.21 | -8.26 | -8.13 | -8.17 | -9.23 | -9.28 |
| `p50_us` | +8.17 | +7.66 | +8.49 | +7.97 | +7.05 | +6.54 |
| `p95_us` | +6.30 | +6.59 | +6.58 | +6.87 | +5.21 | +5.49 |
| `p99_us` | +6.88 | +7.29 | +6.24 | +6.65 | +6.37 | +6.78 |
| `tps` | +7.08 | +7.05 | +7.11 | +7.09 | +6.14 | +6.11 |
| `wal_bytes_per_commit` | +16.36 | +16.38 | +16.29 | +16.31 | +16.29 | +16.31 |
| `primary_ms` | -0.17 | +0.00 | +0.09 | +0.26 | +0.07 | +0.24 |

| Metric | M | N | H |
| --- | ---: | ---: | ---: |
| `replica_ms` | 120.66 (119.74–120.98) | 120.50 (120.28–121.11) | 120.67 (120.26–121.20) |
| `replay_ms` | 1.07 (1.04–1.10) | 1.01 (0.98–1.06) | 1.08 (1.05–1.25) |
| `repeat_replay_ms` | 5.51 (5.49–5.59) | 2.80 (0.07–5.52) | 5.51 (0.07–5.54) |
| `first_ms` | 254.55 (252.56–257.83) | 253.44 (250.75–254.42) | 72.42 (71.00–73.44) |
| `repeat_ms` | 237.81 (235.66–239.53) | 237.06 (236.22–242.23) | 12.99 (12.93–13.21) |
| `pending_ms` | 238.93 (237.73–240.88) | 239.65 (237.53–243.56) | 13.04 (12.94–13.14) |
| `resolved_ms` | 236.70 (236.44–236.88) | 238.50 (236.63–241.77) | 16.13 (16.05–16.23) |
| `mixed_ms` | 283.21 (276.07–286.38) | 283.10 (274.93–287.92) | 20.66 (20.00–21.19) |

| Metric | H/M | H/N |
| --- | ---: | ---: |
| `replica_ms` | +0.01 | +0.14 |
| `replay_ms` | +1.14 | +7.02 |
| `repeat_replay_ms` | -0.04 | +97.05 |
| `first_ms` | -71.55 | -71.43 |
| `repeat_ms` | -94.54 | -94.52 |
| `pending_ms` | -94.54 | -94.56 |
| `resolved_ms` | -93.19 | -93.24 |
| `mixed_ms` | -92.70 | -92.70 |

The four repeat checks in ms were 5.591, 5.521, 5.504 and 5.490 for M,
0.070, 5.508, 0.085 and 5.516 for N and 5.505, 5.544, 5.515 and 0.065 for H.
The barrier logs show a first poll short of the target by 96 bytes in
all four M cells, N2 and N4, and H1 through H3. The first poll met the
target in N1, N3 and H4. A failed poll incurs logging and a 5 ms wait.
N's median falls between these two clusters. The measured client delay
in H exceeded N by 97.05%. It does not quantify a corresponding change
in physical replay speed. The marker also precedes its transaction's
COMMIT. Data visibility is checked by separate queries.

### Predeclared diagnostic after the failed repeat gate

Retain the failure. Run one additional four-block series on the same
ECS and identical provider binaries. Keep the original 5 ms retry interval,
20-second timeout, marker, timing boundaries and all comparison gates.
Observe the target, LSN and query timestamps in memory, persist them
after the stream and verify the first successful check. Report the two
series independently, then their pooled eight observations as a
diagnostic only. Run the separate four-block 60-second study to measure
longer interference. Neither additional study can override the fixed
gate. Reopen qualification on a timing failure or incomplete path.

### Additional client-side retry diagnostic

The original driver sleeps for 5 ms on its first miss. For a separate
diagnostic, preserve the initial SQL, marker and timing boundary. Allow
up to eight consecutive observations including the first, then wait at
least 5 ms between attempts. Honor one monotonic 20-second deadline
including the successful poll. Abort on SQL errors and invalid LSNs.
Record the client thread CPU, attempt counts, actual gaps and LSNs in
a distinct evidence version. No warmup and no extra source writes.
Use the final provider in all four core rotations with the same servers,
limits, report schedule and 20% gate. Measure the cost of additional
SQL explicitly. This control changes monitoring traffic. It measures
the client option separately and cannot supersede either original run.

### Four additional rotations

The versioned observations reproduce the failed gate. H/N repeat
degradation was 96.47%. The four measured first-poll hit counts on
repeat are identical to the first series. All twelve first barriers
succeeded on the initial poll. The retry gap is from the end of one
monitor query until the start of the next. It includes failure handling,
logging, sleep and scheduling. It is not a measure of physical replay
duration. Median and range follow in ms except for the query count.

| Series | Reader | Hits on first poll | Repeat ms | Queries per check | Total SQL ms | Gaps on retries ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Fixed | M | 0/4 | 5.513 (5.489–5.591) | — | — | — |
| Fixed | N | 2/4 | 2.796 (0.069–5.516) | — | — | — |
| Fixed | H | 1/4 | 5.510 (0.065–5.544) | — | — | — |
| Detailed | M | 0/4 | 5.493 (5.431–5.512) | 2.000 (2.000–2.000) | 0.119 (0.101–0.132) | 5.348 (5.309–5.358) |
| Detailed | N | 2/4 | 2.788 (0.067–5.536) | 1.500 (1.000–2.000) | 0.091 (0.049–0.139) | 5.366 (5.356–5.376) |
| Detailed | H | 1/4 | 5.478 (0.074–5.503) | 2.000 (1.000–2.000) | 0.099 (0.054–0.120) | 5.357 (5.352–5.369) |

Pooling eight repeat observations for diagnosis gives M 5.506
(5.431–5.591), N 2.791 (0.067–5.536) and H 5.498 (0.065–5.544).
H/M was −0.14% and H/N was +97.01%. Pooled first barriers were
M 1.054 (1.002–1.100), N 1.015 (0.949–1.061) and H 1.081
(0.987–1.246), with H/M +2.58% and H/N +6.55%. The other pooled
comparisons passed. Here are the four additional rotations alone.

| Metric | A | B | M | N | H |
| --- | ---: | ---: | ---: | ---: | ---: |
| `ingest_bytes_per_second` | 4,623,932.52 (4,490,613.78–4,640,311.11) | 4,563,920.25 (4,515,160.58–4,761,477.28) | 4,989,148.29 (4,957,563.26–5,003,917.21) | 4,979,546.36 (4,957,279.48–5,016,458.32) | 5,058,310.20 (4,989,077.54–5,074,481.55) |
| `p50_us` | 313.00 (310.00–320.00) | 317.50 (304.00–322.00) | 339.00 (336.00–339.00) | 337.50 (336.00–342.00) | 334.00 (332.00–334.00) |
| `p95_us` | 366.00 (362.00–372.00) | 368.00 (352.00–371.00) | 391.00 (388.00–392.00) | 387.00 (386.00–389.00) | 384.50 (381.00–387.00) |
| `p99_us` | 397.50 (389.00–399.00) | 392.50 (377.00–396.00) | 425.50 (421.00–430.00) | 419.00 (417.00–422.00) | 416.00 (414.00–424.00) |
| `tps` | 12,289.24 (11,933.77–12,335.49) | 12,116.61 (11,993.86–12,652.73) | 11,380.61 (11,312.17–11,416.66) | 11,360.96 (11,306.00–11,470.57) | 11,541.50 (11,402.17–11,582.92) |
| `wal_bytes_per_commit` | 382.74 (382.72–382.97) | 383.01 (382.76–383.15) | 445.47 (445.30–445.54) | 445.39 (444.50–445.50) | 445.47 (444.70–445.52) |
| `primary_ms` | 117.84 (117.65–118.42) | 117.67 (117.55–118.14) | 117.76 (117.61–118.10) | 117.79 (117.54–118.12) | 117.92 (117.85–118.26) |

| Metric | M/A | M/B | N/A | N/B | H/A | H/B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `ingest_bytes_per_second` | -7.90 | -9.32 | -7.69 | -9.11 | -9.39 | -10.83 |
| `p50_us` | +8.31 | +6.77 | +7.83 | +6.30 | +6.71 | +5.20 |
| `p95_us` | +6.83 | +6.25 | +5.74 | +5.16 | +5.05 | +4.48 |
| `p99_us` | +7.04 | +8.41 | +5.41 | +6.75 | +4.65 | +5.99 |
| `tps` | +7.39 | +6.07 | +7.55 | +6.24 | +6.08 | +4.75 |
| `wal_bytes_per_commit` | +16.39 | +16.31 | +16.37 | +16.29 | +16.39 | +16.31 |
| `primary_ms` | -0.06 | +0.08 | -0.04 | +0.11 | +0.08 | +0.22 |

| Metric | M | N | H |
| --- | ---: | ---: | ---: |
| `replica_ms` | 119.93 (119.81–120.22) | 120.44 (119.59–121.37) | 120.41 (119.74–120.92) |
| `replay_ms` | 1.03 (1.00–1.09) | 1.01 (0.95–1.04) | 1.07 (0.99–1.11) |
| `repeat_replay_ms` | 5.49 (5.43–5.51) | 2.79 (0.07–5.54) | 5.48 (0.07–5.50) |
| `first_ms` | 251.44 (250.42–267.04) | 252.17 (250.24–253.05) | 72.78 (70.84–73.73) |
| `repeat_ms` | 240.16 (238.02–243.95) | 240.14 (237.10–345.94) | 13.06 (12.94–13.13) |
| `pending_ms` | 240.61 (237.18–246.81) | 243.29 (236.97–245.29) | 13.14 (12.99–14.51) |
| `resolved_ms` | 240.74 (238.61–246.36) | 240.16 (235.51–245.89) | 16.02 (15.89–16.11) |
| `mixed_ms` | 282.45 (279.98–286.95) | 274.52 (272.10–282.61) | 19.78 (18.72–21.48) |

| Metric | H/M | H/N |
| --- | ---: | ---: |
| `replica_ms` | +0.40 | -0.03 |
| `replay_ms` | +3.42 | +5.07 |
| `repeat_replay_ms` | -0.26 | +96.47 |
| `first_ms` | -71.05 | -71.14 |
| `repeat_ms` | -94.56 | -94.56 |
| `pending_ms` | -94.54 | -94.60 |
| `resolved_ms` | -93.34 | -93.33 |
| `mixed_ms` | -93.00 | -92.79 |

The comparison retains both failures. For this fixture the observed
fixed retry is responsible for much of the measured duration. It is
not possible to infer when, within the gap, the replica reached the
target. More frequent queries have their own CPU and traffic cost.

### Long transaction diagnostic protocol

In the first steady block, A/B stayed near 12500 TPS while M, N and
H all dropped to about 4050 TPS. All three readers deliberately retain
the same open writer transaction throughout the measured stream.
Even an idle writer with an assigned transaction ID can prevent pruning.
Test this separately without changing the original synthetic stress case.

Run a distinct deferred steady series, four fresh ABMNH rotations on
the same host and installations. Preserve controls, marker checks,
the 10000-transaction section, its pending transaction and the original
5 ms poll. Only after that section, commit the pending transaction in
each mixed arm. Verify a new marker, its actual replay, both originally
inserted rows, the same writer PID and clearance of its assigned XID
before the longer workload. Use the same reader and image, with clean
or busy hits and no refreshed groups for the 120 scheduled queries.
Require a final independent catch-up and a resolved hit. Fail on false
release, missing samples and cross-profile evidence. Keep all latency,
TP and overlap checks, including the 20% comparisons. Use the two
original pure TP controls and native mixed reports for this profile.
Do not treat it as requalification of the held-XID case.

Record the first and last five seconds of completions from the raw log
and inspect activity, the transaction horizon, account heap size,
update and maintenance statistics outside the timed stream. Preserve
relation identity. Dead row statistics are estimates. Explicitly
distinguish the observed writer XID and backend xmin. These independent
series probe the mechanism. They do not isolate the cost of a particular
server component or change the lifetime of any user transaction.

### Prompt retry results

All 20 cells passed with the [separate retry policy](#additional-client-side-retry-diagnostic).
All initial barriers took one query. On repeat, 11 of 12 markers
needed one more SQL call, including three of four H markers. Every
second call reached its target. No observation used a third query.
H took 0.094 ms (0.064–0.108) on repeat against 0.098 (0.087–0.149)
for M and 0.114 (0.078–0.131) for N. This independently confirms that
the fixed sleep can dominate the client result. Neither the wait
policy nor the sample frequency establishes a visibility guarantee.
Keep the original 5 ms comparison and its failures. Use the bounded
retry as an explicit monitoring option.

The CPU column measures the calling thread only. Gaps include zero
for a single query here. Counts of extra queries are totals over
four blocks. All other cells show median (minimum–maximum).

| Marker | Arm | Extra queries | Thread CPU µs | Monitor SQL µs | Gaps µs |
| --- | --- | ---: | ---: | ---: | ---: |
| first | M | 0 | 65.77 (57.04–75.37) | 985.21 (965.60–1073.93) | 0.00 (0.00–0.00) |
| first | N | 0 | 50.50 (48.02–66.47) | 992.33 (943.20–1004.44) | 0.00 (0.00–0.00) |
| first | H | 0 | 59.92 (52.41–61.49) | 1003.94 (991.74–1127.51) | 0.00 (0.00–0.00) |
| repeat | M | 4 | 45.27 (39.18–78.26) | 82.77 (73.72–123.65) | 5.67 (4.61–12.67) |
| repeat | N | 4 | 70.22 (36.88–71.90) | 90.00 (66.09–106.79) | 11.27 (4.28–13.40) |
| repeat | H | 3 | 42.18 (27.10–55.44) | 76.86 (53.06–95.07) | 5.19 (0.00–7.97) |

| Metric | A | B | M | N | H |
| --- | ---: | ---: | ---: | ---: | ---: |
| `ingest_bytes_per_second` | 4,596,901.10 (4,564,651.05–4,643,400.96) | 4,593,095.58 (4,529,017.28–4,664,442.85) | 5,008,561.06 (4,956,603.90–5,037,901.80) | 5,001,212.47 (4,974,433.82–5,028,837.77) | 5,057,382.59 (5,029,352.16–5,111,039.86) |
| `p50_us` | 314.50 (313.00–317.00) | 314.50 (313.00–318.00) | 335.50 (335.00–338.00) | 336.00 (335.00–338.00) | 333.50 (329.00–334.00) |
| `p95_us` | 367.00 (366.00–371.00) | 369.00 (364.00–380.00) | 390.00 (388.00–391.00) | 389.50 (388.00–397.00) | 385.00 (382.00–386.00) |
| `p99_us` | 398.00 (396.00–400.00) | 396.50 (392.00–406.00) | 423.50 (422.00–426.00) | 422.50 (418.00–439.00) | 414.00 (409.00–415.00) |
| `tps` | 12,215.30 (12,124.24–12,346.09) | 12,203.31 (12,024.87–12,391.33) | 11,425.49 (11,306.56–11,493.94) | 11,416.36 (11,352.83–11,471.88) | 11,542.93 (11,475.75–11,672.40) |
| `wal_bytes_per_commit` | 382.86 (382.50–383.03) | 383.01 (382.74–383.05) | 445.49 (445.48–445.53) | 445.39 (444.86–445.51) | 445.35 (445.27–445.42) |
| `primary_ms` | 117.84 (117.47–118.00) | 117.91 (117.73–118.28) | 117.95 (117.66–118.37) | 117.77 (117.51–117.96) | 117.88 (117.62–118.23) |

| Metric | M/A | M/B | N/A | N/B | H/A | H/B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `ingest_bytes_per_second` | -8.96 | -9.05 | -8.80 | -8.89 | -10.02 | -10.11 |
| `p50_us` | +6.68 | +6.68 | +6.84 | +6.84 | +6.04 | +6.04 |
| `p95_us` | +6.27 | +5.69 | +6.13 | +5.56 | +4.90 | +4.34 |
| `p99_us` | +6.41 | +6.81 | +6.16 | +6.56 | +4.02 | +4.41 |
| `tps` | +6.47 | +6.37 | +6.54 | +6.45 | +5.50 | +5.41 |
| `wal_bytes_per_commit` | +16.36 | +16.31 | +16.33 | +16.29 | +16.32 | +16.28 |
| `primary_ms` | +0.09 | +0.03 | -0.06 | -0.12 | +0.03 | -0.03 |

| Metric | M | N | H |
| --- | ---: | ---: | ---: |
| `replica_ms` | 120.29 (119.88–120.39) | 120.17 (119.87–120.62) | 120.33 (120.19–120.39) |
| `replay_ms` | 1.02 (1.00–1.10) | 1.03 (0.97–1.03) | 1.04 (1.03–1.16) |
| `repeat_replay_ms` | 0.10 (0.09–0.15) | 0.11 (0.08–0.13) | 0.09 (0.06–0.11) |
| `first_ms` | 253.03 (250.55–256.42) | 251.27 (249.80–254.23) | 72.89 (71.67–75.36) |
| `repeat_ms` | 242.38 (238.17–247.06) | 240.17 (237.96–254.79) | 13.01 (13.01–13.21) |
| `pending_ms` | 239.06 (237.26–243.13) | 240.05 (238.13–241.23) | 13.06 (12.99–13.20) |
| `resolved_ms` | 238.22 (237.12–241.43) | 240.66 (236.55–254.77) | 16.15 (15.89–16.33) |
| `mixed_ms` | 291.63 (285.18–294.01) | 285.41 (278.08–296.58) | 20.07 (18.57–21.82) |

| Metric | H/M | H/N |
| --- | ---: | ---: |
| `replica_ms` | +0.04 | +0.14 |
| `replay_ms` | +1.57 | +1.10 |
| `repeat_replay_ms` | -4.52 | -17.86 |
| `first_ms` | -71.19 | -70.99 |
| `repeat_ms` | -94.63 | -94.58 |
| `pending_ms` | -94.54 | -94.56 |
| `resolved_ms` | -93.22 | -93.29 |
| `mixed_ms` | -93.12 | -92.97 |

### Excluded runs and retest scope

The first held-writer series stopped in cell 16, native stage reader
N4. The fourth of 120 scheduled starts lay two microseconds after the
previous completion and four microseconds before the next transaction
in the combined four-client log. Raw records showed 243609 completed
transactions. The fixture passed its individual assertions, but the
offline checker rejected the missing overlap. Preserve all 16 cells
and exclude the entire series from the comparison. Repeat all four
blocks with the same version 2 script, builds, timing and overlap
requirement. Do not splice partial blocks or substitute the release
diagnostic.

A separate AArch64 timing smoke was rejected when a monotonic report
duration of 12383208 ns exceeded the enclosing wall clock interval
of 12369000 ns plus the 1000 ns rounding allowance. Keep that failure and the unchanged clock checks.

### Holding a writer for 60 seconds

All 20 fresh cells passed the collection and execution checks. In H,
all 480 scheduled reports were pending hits. Latency was 20.13 ms
against 282.57 and 283.25 ms. Both replay checks were within 20%
in this run. The fixed-only repeat failures remain.

All three readers failed the sustained TP gates. H delivered 4067 TPS
against 12446 and 12523 for pure TP, a loss of 67.32% and 67.52%.
At 6580 µs its P99 was about 17 times the two pure controls. WAL per
commit grew 22.05% and 22.06%. Lower commit rates outweighed the
additional bytes per commit, reducing WAL ingest throughput by about
60%. M and N also fell to approximately 4050 TPS. The experiment
does not isolate an engine-specific regression.

| Metric | A | B | M | N | H |
| --- | ---: | ---: | ---: | ---: | ---: |
| `ingest_bytes_per_second` | 4,642,351.87 (4,502,727.88–4,712,464.56) | 4,619,002.28 (4,587,981.68–4,630,954.93) | 5,012,453.02 (4,996,998.45–5,022,114.52) | 5,019,056.37 (4,965,038.29–5,056,894.91) | 5,056,125.85 (5,041,762.42–5,100,175.99) |
| `p50_us` | 313.00 (308.00–319.00) | 316.00 (315.00–317.00) | 337.50 (337.00–338.00) | 335.50 (335.00–337.00) | 333.00 (331.00–334.00) |
| `p95_us` | 367.50 (364.00–370.00) | 368.00 (368.00–371.00) | 388.00 (385.00–388.00) | 387.00 (387.00–387.00) | 385.00 (384.00–387.00) |
| `p99_us` | 395.00 (389.00–398.00) | 399.00 (396.00–401.00) | 418.50 (416.00–425.00) | 421.50 (415.00–423.00) | 417.00 (415.00–419.00) |
| `tps` | 12,339.81 (11,963.67–12,520.96) | 12,275.52 (12,196.70–12,308.13) | 11,437.80 (11,402.50–11,460.00) | 11,451.11 (11,339.90–11,555.44) | 11,543.65 (11,504.37–11,640.60) |
| `wal_bytes_per_commit` | 382.92 (382.55–383.04) | 382.74 (382.70–382.80) | 445.47 (445.47–445.49) | 445.20 (444.80–445.47) | 445.41 (445.25–445.50) |
| `primary_ms` | 117.79 (117.44–117.90) | 117.90 (117.73–118.24) | 117.84 (117.80–118.30) | 117.83 (117.69–118.12) | 117.77 (117.65–117.94) |
| `steady.ingest_bytes_per_second` | 4,716,581.89 (4,703,119.16–4,755,179.46) | 4,745,095.41 (4,735,394.98–4,754,099.64) | 1,873,777.95 (1,873,044.69–1,875,209.74) | 1,874,743.58 (1,873,305.38–1,876,891.72) | 1,881,006.45 (1,880,116.20–1,881,933.82) |
| `steady.p50_us` | 314.00 (311.00–315.00) | 312.50 (311.00–313.00) | 361.50 (361.00–363.00) | 362.00 (361.00–362.00) | 358.00 (358.00–359.00) |
| `steady.p95_us` | 367.00 (367.00–367.00) | 365.50 (364.00–367.00) | 3,637.50 (3,631.00–3,648.00) | 3,646.00 (3,631.00–3,653.00) | 3,633.00 (3,628.00–3,647.00) |
| `steady.p99_us` | 393.00 (392.00–394.00) | 391.50 (390.00–395.00) | 6,636.50 (6,613.00–6,665.00) | 6,556.00 (6,548.00–6,579.00) | 6,580.00 (6,547.00–6,640.00) |
| `steady.tps` | 12,446.05 (12,410.78–12,548.86) | 12,522.75 (12,496.84–12,547.15) | 4,052.22 (4,051.63–4,055.43) | 4,054.71 (4,051.92–4,058.64) | 4,066.93 (4,065.25–4,068.37) |
| `steady.wal_bytes_per_commit` | 379.04 (379.02–379.08) | 379.01 (378.99–379.02) | 462.49 (462.41–462.56) | 462.49 (462.41–462.55) | 462.63 (462.58–462.69) |

| Metric | M/A | M/B | N/A | N/B | H/A | H/B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `ingest_bytes_per_second` | -7.97 | -8.52 | -8.11 | -8.66 | -8.91 | -9.46 |
| `p50_us` | +7.83 | +6.80 | +7.19 | +6.17 | +6.39 | +5.38 |
| `p95_us` | +5.58 | +5.43 | +5.31 | +5.16 | +4.76 | +4.62 |
| `p99_us` | +5.95 | +4.89 | +6.71 | +5.64 | +5.57 | +4.51 |
| `tps` | +7.31 | +6.82 | +7.20 | +6.72 | +6.45 | +5.96 |
| `wal_bytes_per_commit` | +16.34 | +16.39 | +16.27 | +16.32 | +16.32 | +16.37 |
| `primary_ms` | +0.04 | -0.05 | +0.03 | -0.06 | -0.02 | -0.11 |
| `steady.ingest_bytes_per_second` | +60.27 | +60.51 | +60.25 | +60.49 | +60.12 | +60.36 |
| `steady.p50_us` | +15.13 | +15.68 | +15.29 | +15.84 | +14.01 | +14.56 |
| `steady.p95_us` | +891.14 | +895.21 | +893.46 | +897.54 | +889.92 | +893.98 |
| `steady.p99_us` | +1588.68 | +1595.15 | +1568.19 | +1574.58 | +1574.30 | +1580.72 |
| `steady.tps` | +67.44 | +67.64 | +67.42 | +67.62 | +67.32 | +67.52 |
| `steady.wal_bytes_per_commit` | +22.02 | +22.03 | +22.02 | +22.02 | +22.05 | +22.06 |

| Metric | M | N | H |
| --- | ---: | ---: | ---: |
| `replica_ms` | 119.93 (119.67–120.78) | 119.70 (119.59–119.97) | 119.91 (119.75–120.12) |
| `replay_ms` | 0.97 (0.95–0.99) | 1.00 (0.99–1.02) | 0.99 (0.95–1.02) |
| `repeat_replay_ms` | 5.45 (5.44–5.47) | 5.45 (5.43–5.49) | 5.44 (0.07–5.48) |
| `first_ms` | 261.88 (260.84–267.21) | 261.22 (256.95–263.46) | 85.28 (83.81–87.14) |
| `repeat_ms` | 237.91 (236.71–240.49) | 239.37 (237.21–240.53) | 13.08 (12.97–13.10) |
| `pending_ms` | 241.14 (238.34–243.11) | 243.66 (239.97–246.69) | 13.12 (13.02–13.15) |
| `resolved_ms` | 240.01 (237.68–243.26) | 244.15 (243.16–260.57) | 17.40 (16.13–21.46) |
| `mixed_ms` | 281.77 (275.90–288.67) | 286.05 (275.65–289.20) | 20.55 (19.97–21.97) |
| `steady_ms` | 282.57 (281.65–284.08) | 283.25 (281.03–285.92) | 20.13 (19.93–20.19) |

| Metric | H/M | H/N |
| --- | ---: | ---: |
| `replica_ms` | -0.02 | +0.17 |
| `replay_ms` | +2.72 | -0.82 |
| `repeat_replay_ms` | -0.07 | -0.09 |
| `first_ms` | -67.44 | -67.35 |
| `repeat_ms` | -94.50 | -94.54 |
| `pending_ms` | -94.56 | -94.62 |
| `resolved_ms` | -92.75 | -92.87 |
| `mixed_ms` | -92.71 | -92.82 |
| `steady_ms` | -92.87 | -92.89 |

### Releasing the writer before the longer stream

The version 4 profile completed 20 of 20 cells. Every M, N and H cell
observed the same writer PID before and after the commit. The writer
was idle in transaction with backend XID 2791 and no backend xmin.
After the commit it was idle with neither value. In all twelve cases
the observer's snapshot xmin advanced from 2791 to 12795. Both new rows
were visible on the replica before the timed stream and after it.
Across 480 scheduled H reports, 240 used clean hits, 240 used pending
hits during replay, and none refreshed a group. Latency was 19.93 ms
versus 279.83 and 282.05 ms with native execution.

Steady H throughput was 11747 TPS, down 5.68% and 5.93% against A and
B. The P99 increases were 4.20% and 4.46%. Every 60-second comparison
passed. The original repeat barrier precedes the commit and still
failed H/N by 97.10%. The full profile therefore failed.

The update counters for the same accounts relation matched completed
transactions in all 20 cells. Each cell observed one more autovacuum
and one more autoanalyze and unchanged index size. HOT and cross-page
updates use deltas divided by the delta in updates. Heap growth is
the size difference in KiB. Dead tuple counts are estimates at the
two observations. Values are medians (minimum–maximum).

| Arm | HOT % | Cross-page % | Heap growth KiB | Dead before | Dead after |
| --- | ---: | ---: | ---: | ---: | ---: |
| A | 99.516 (99.498–99.521) | 0.484 (0.479–0.502) | 348 (328–352) | 3317.5 (3315–3324) | 3526 (3462–3620) |
| B | 99.519 (99.497–99.541) | 0.481 (0.459–0.503) | 332 (320–360) | 3318 (3311–3361) | 3486 (3292–3619) |
| M | 99.088 (99.058–99.106) | 0.912 (0.894–0.942) | 348 (320–384) | 10741 (10740–10741) | 9085.5 (8953–9426) |
| N | 99.078 (99.075–99.100) | 0.922 (0.900–0.925) | 356 (336–376) | 10741 (10740–10742) | 9163 (9005–9267) |
| H | 99.540 (99.520–99.607) | 0.460 (0.393–0.480) | 32 (32–40) | 10740.5 (10739–10741) | 8258 (7931–8472) |

| Metric | A | B | M | N | H |
| --- | ---: | ---: | ---: | ---: | ---: |
| `ingest_bytes_per_second` | 4,612,638.40 (4,560,836.80–4,670,700.47) | 4,656,564.25 (4,602,359.80–4,684,513.55) | 4,962,761.51 (4,931,598.06–4,991,006.49) | 4,974,525.09 (4,970,283.20–5,001,700.22) | 5,072,575.43 (5,034,929.31–5,179,541.00) |
| `p50_us` | 314.50 (311.00–317.00) | 312.50 (309.00–314.00) | 339.00 (337.00–341.00) | 337.50 (337.00–341.00) | 334.00 (325.00–337.00) |
| `p95_us` | 368.00 (360.00–373.00) | 362.00 (359.00–369.00) | 388.00 (387.00–392.00) | 388.50 (387.00–390.00) | 385.00 (378.00–388.00) |
| `p99_us` | 396.50 (382.00–402.00) | 389.50 (387.00–400.00) | 422.50 (419.00–431.00) | 420.50 (419.00–426.00) | 418.00 (412.00–420.00) |
| `tps` | 12,250.79 (12,123.48–12,427.15) | 12,381.97 (12,227.24–12,462.94) | 11,327.41 (11,251.81–11,392.19) | 11,350.71 (11,336.39–11,411.29) | 11,577.45 (11,487.18–11,821.34) |
| `wal_bytes_per_commit` | 382.87 (382.62–383.08) | 382.68 (382.46–382.91) | 445.29 (445.24–445.44) | 445.48 (445.24–445.49) | 445.45 (445.31–445.52) |
| `primary_ms` | 118.05 (117.69–118.95) | 117.78 (117.69–118.09) | 117.93 (117.72–118.07) | 117.85 (117.62–118.24) | 117.80 (117.61–117.88) |
| `steady.ingest_bytes_per_second` | 4,719,720.50 (4,713,957.98–4,753,810.75) | 4,732,069.42 (4,730,434.38–4,744,211.97) | 4,445,593.82 (4,431,635.54–4,457,775.70) | 4,444,725.96 (4,432,122.43–4,448,904.31) | 4,429,065.99 (4,413,191.73–4,550,233.26) |
| `steady.p50_us` | 314.00 (311.00–314.00) | 313.00 (313.00–313.00) | 331.50 (331.00–333.00) | 331.50 (331.00–333.00) | 332.50 (324.00–334.00) |
| `steady.p95_us` | 366.50 (366.00–367.00) | 365.50 (365.00–367.00) | 381.00 (380.00–385.00) | 381.00 (381.00–382.00) | 382.50 (373.00–383.00) |
| `steady.p99_us` | 393.00 (391.00–394.00) | 392.00 (390.00–393.00) | 408.00 (407.00–412.00) | 408.50 (408.00–409.00) | 409.50 (401.00–411.00) |
| `steady.tps` | 12,454.94 (12,438.57–12,544.39) | 12,488.31 (12,482.36–12,520.67) | 11,779.29 (11,742.66–11,811.29) | 11,777.20 (11,743.49–11,788.03) | 11,747.20 (11,704.08–12,071.44) |
| `steady.wal_bytes_per_commit` | 379.05 (379.03–379.07) | 379.01 (379.00–379.06) | 377.50 (377.48–377.52) | 377.50 (377.48–377.50) | 377.12 (377.03–377.15) |

| Metric | M/A | M/B | N/A | N/B | H/A | H/B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `ingest_bytes_per_second` | -7.59 | -6.58 | -7.85 | -6.83 | -9.97 | -8.93 |
| `p50_us` | +7.79 | +8.48 | +7.31 | +8.00 | +6.20 | +6.88 |
| `p95_us` | +5.43 | +7.18 | +5.57 | +7.32 | +4.62 | +6.35 |
| `p99_us` | +6.56 | +8.47 | +6.05 | +7.96 | +5.42 | +7.32 |
| `tps` | +7.54 | +8.52 | +7.35 | +8.33 | +5.50 | +6.50 |
| `wal_bytes_per_commit` | +16.30 | +16.36 | +16.35 | +16.41 | +16.35 | +16.40 |
| `primary_ms` | -0.11 | +0.13 | -0.17 | +0.06 | -0.21 | +0.02 |
| `steady.ingest_bytes_per_second` | +5.81 | +6.05 | +5.83 | +6.07 | +6.16 | +6.40 |
| `steady.p50_us` | +5.57 | +5.91 | +5.57 | +5.91 | +5.89 | +6.23 |
| `steady.p95_us` | +3.96 | +4.24 | +3.96 | +4.24 | +4.37 | +4.65 |
| `steady.p99_us` | +3.82 | +4.08 | +3.94 | +4.21 | +4.20 | +4.46 |
| `steady.tps` | +5.42 | +5.68 | +5.44 | +5.69 | +5.68 | +5.93 |
| `steady.wal_bytes_per_commit` | -0.41 | -0.40 | -0.41 | -0.40 | -0.51 | -0.50 |

| Metric | M | N | H |
| --- | ---: | ---: | ---: |
| `replica_ms` | 119.97 (119.76–120.02) | 119.73 (119.41–120.15) | 120.00 (119.89–120.59) |
| `replay_ms` | 0.97 (0.96–1.01) | 1.00 (0.96–1.05) | 1.01 (0.95–1.05) |
| `repeat_replay_ms` | 5.47 (5.46–5.51) | 2.78 (0.08–5.49) | 5.48 (5.46–5.51) |
| `first_ms` | 260.79 (260.48–268.86) | 262.11 (260.31–273.39) | 85.72 (84.78–87.07) |
| `repeat_ms` | 238.78 (236.53–239.76) | 240.24 (237.88–247.11) | 12.99 (12.94–13.02) |
| `pending_ms` | 240.06 (238.25–243.93) | 240.07 (239.05–241.32) | 13.01 (12.99–13.03) |
| `resolved_ms` | 237.50 (235.81–239.93) | 240.45 (239.20–249.64) | 15.93 (15.89–16.00) |
| `mixed_ms` | 281.03 (277.93–284.03) | 286.61 (279.05–296.71) | 19.24 (18.65–22.20) |
| `steady_ms` | 279.83 (279.39–281.65) | 282.05 (278.95–285.69) | 19.93 (19.70–20.47) |

| Metric | H/M | H/N |
| --- | ---: | ---: |
| `replica_ms` | +0.03 | +0.23 |
| `replay_ms` | +3.61 | +0.78 |
| `repeat_replay_ms` | +0.16 | +97.10 |
| `first_ms` | -67.13 | -67.29 |
| `repeat_ms` | -94.56 | -94.59 |
| `pending_ms` | -94.58 | -94.58 |
| `resolved_ms` | -93.29 | -93.38 |
| `mixed_ms` | -93.15 | -93.29 |
| `steady_ms` | -92.88 | -92.93 |

### Progress within the long streams

Each value below is the median over four blocks. Each block counts
completed transactions in its first and last five seconds divided
by five. The first window includes its start, the minimum over all
transactions of completion time minus latency.
The last window is right-closed at the latest completion.
These windows describe the shape of the decline. The 60-second
gates use pgbench TPS for the full run.

| Arm | Held first TPS | Held last TPS | Released first TPS | Released last TPS |
| --- | ---: | ---: | ---: | ---: |
| A | 12,512.1 | 12,217.3 | 12,436.0 | 12,292.2 |
| B | 12,560.5 | 12,321.6 | 12,539.5 | 12,280.1 |
| M | 11,456.6 | 1,349.6 | 11,809.7 | 11,565.2 |
| N | 11,481.5 | 1,346.3 | 11,835.3 | 11,587.1 |
| H | 11,584.4 | 1,361.2 | 11,794.7 | 11,551.0 |

In the pinned PG17 source, ComputeXidHorizons in
src/backend/storage/ipc/procarray.c includes each running XID
even when the backend has no xmin. A long writer can keep old
versions from being pruned. The release experiment changed the
transaction lifetime on the primary, verified replay and retained
the reader. Stable throughput after the release in all three
arms supports this explanation. The held run lacks the extra
accounts instrumentation. The data cannot quantify how much CPU
time went into pruning, HOT chain traversal, index updates or other
maintenance. The two profiles remain distinct for qualification.

### Role setup observations

The same two roles are created in all five arms after primary startup
and before schema creation. Their elapsed time is separate from all
report and transaction windows. Show medians (minimum–maximum) in ms
and relative changes for the candidate. The early loader builds are
historical controls from before the complete permission repair.

| Series | A | B | M | N | H | H/A % | H/B % |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Eager | 4.80 (4.78–4.90) | 4.77 (4.67–4.85) | 4.73 (4.71–4.92) | 4.85 (4.77–4.92) | 4.93 (4.83–5.25) | +2.67 | +3.34 |
| Catalog deferral | 4.77 (4.76–4.89) | 4.80 (4.79–4.86) | 4.82 (4.77–4.91) | 4.86 (4.82–5.04) | 4.76 (4.74–5.26) | -0.17 | -0.71 |
| Loader 1 | 4.94 (4.85–4.96) | 4.79 (4.70–4.92) | 4.87 (4.67–4.92) | 4.85 (4.72–4.88) | 4.84 (4.78–4.94) | -1.94 | +1.05 |
| Loader 3 | 4.78 (4.70–4.98) | 4.92 (4.87–5.13) | 4.82 (4.76–4.96) | 4.88 (4.78–4.96) | 4.88 (4.76–4.93) | +2.10 | -0.79 |
| Final loader | 4.80 (4.68–4.92) | 4.83 (4.76–4.95) | 4.93 (4.85–5.17) | 4.91 (4.80–4.97) | 4.89 (4.85–4.89) | +1.76 | +1.28 |
| Detailed | 4.88 (4.81–4.94) | 4.85 (4.68–4.96) | 4.81 (4.73–4.98) | 4.74 (4.65–4.88) | 4.79 (4.73–4.81) | -1.86 | -1.15 |
| Prompt retry | 4.83 (4.68–4.86) | 4.85 (4.74–4.89) | 4.90 (4.80–5.11) | 4.79 (4.76–4.79) | 4.80 (4.79–4.87) | -0.72 | -1.07 |
| Released | 4.79 (4.71–5.10) | 4.86 (4.84–5.00) | 4.87 (4.74–4.89) | 4.87 (4.71–5.13) | 4.85 (4.72–5.00) | +1.28 | -0.19 |
| Held | 4.80 (4.74–4.88) | 4.84 (4.78–4.91) | 4.82 (4.78–4.87) | 4.76 (4.73–4.93) | 4.86 (4.84–4.88) | +1.35 | +0.55 |

## Integrated checks and decision

The [PG17 test entry](../../../test_runner/README.md#ltap-phase-three)
runs in private installations. In the local Linux AArch64 release
testing environment the following selections passed.

| Selection | Passed |
| --- | ---: |
| PG17.5 core regression with make postgres-check-v17 | 222 |
| Existing baseline and prior prototype selections | 5 + 8 |
| Guard including the reuse cases, plus its mixed smoke | 21 + 1 |
| Deferred loader including independent sessions | 5 |
| Incremental publication including history, wrap, process restarts and byte boundary | 10 + 1 + 1 + 1 |

On the Linux x86-64 ECS the final guard build passed 21 cases plus
its mixed smoke. The dedicated loader, publication, wrap, restart and
boundary selections also passed all 18 cases there. The initial ten-arm and four-arm studies measured the respective
implementation steps. The [rerun](#integrated-guard-rerun) used the
final guard build.

The historical prototype adapter had failed its denial-message check
using an older locally installed plugin. A clean rebuild of the
matching source and prefix passed all eight prototype cases. The stale
installation is excluded from all ECS comparisons.

Keep V5 separate from the transactional cache. The
[publication results](../ltap-incremental-publish/VERIFICATION.md)
include real XID rollover, lease expiration, source rebinding, local
process loss and the two online streams. The boundary test used 10000
rows, 10 MiB and a 100 KiB update. It observed 13 out of 13 commits
on ECS with a maximum of 1.393 seconds. Comparing publication methods
under equal load, high availability and power-loss recovery remain open.

The integrated source passed Ruff formatting, Ruff checks, mypy, shell
syntax, link checks, clean patch replay and whitespace checks. The PG17
workflow has dedicated x64 release selection. Local checks exercised
the selection, missing and duplicate tests, negative JUnit outcomes,
replay corruption, clock checks and the client retry deadline. Hosted
CI and human review remain outstanding.

Keep the provider opt-in. The original repeat observation and held
transaction profile prevent performance acceptance. Track the client
polling cost separately from physical replay and budget long-running
transactions independently of the replica engine. Avoid changing
transaction lifetimes on behalf of applications. Broader routing,
cache sharing, aggregate resource limits and production approval
remain outside these results.

## P0 mixed workload requalification

These checks were fixed before the first new measurement.
Use the [combined policy](../../rfcs/2026-12-22-ltap-mixed-qualification.md).
Run on one isolated Linux x86-64 ECS with fresh tenants, shared PG17.5
release and standalone provider, testing services b3df668 and 0ffd47b,
prior driver tree 0713f7e0. Keep the original ABMNH, BMNHA, MNHAB and
NHABM rotations, 65536 facts, 1024 weights, 32 MiB shared buffers,
256 MiB LFC on replicas, four pgbench clients, seed 42, 10000 measured
transactions and, for steady trials, 60 seconds of writes. Retain
the 100 ms initial offset, 500 ms cadence, actual overlap, raw logs,
JUnit, deployment hashes and per-cell evidence. No concurrent tests.

| ID | Required and rejected evidence | State |
| --- | --- | --- |
| Q1 | Old runner refuses the combined profile. New runner and offline replay accept authentic v5 and retain v1–4. Require cold first and repeat plus all auxiliary traces. Reject missing, misordered or regressing LSNs, bad targets, wrong costs, retry boundary, deadline, SQL errors and version mixing | PASS |
| Q2 | Preserve pending visibility over the short stream. Require release at the same PID, idle writer, no remaining XID or xmin, advanced horizon, actual two rows, bracketed update counts, no pure TP contamination, correct hits and complete overlaps. Reject corruption of each property. Dedicated CI smoke, replay and negative controls | PASS |
| Q3 | Fresh four-block pre-change held stress and bounded polling core control. Keep the pure A/B gates and separately report H versus M/N under the same held load. Retain any prior failures | Held FAIL, prompt core PASS |
| Q4 | Four-block combined steady comparison, both original barriers and all stream metrics, v5 replay and costs. No substitution of a diagnostic for a failed comparison | PASS for the bounded fixture |
| Q5 | Final tree including new paths, static checks, workflow selection, historical replay, independent code and raw evidence review | Local and independent checks complete, hosted CI outstanding |

For Q3 run the original held workload from the previous tree before
the new steady qualification. Run the prompt core control separately
on the new source. Keep all comparisons serial. Use the original V4
direction and per-metric 20% maximum degradation against each applicable
baseline. For both streams gate TPS and WAL ingest rate (higher),
WAL per commit and P50/P95/P99 (lower) for M/N/H against A and B.
Gate primary startup against A and B. Compare H replica startup, first
and repeat barrier times and every report phase to M and N. Require
faster H reports in each phase. Report four-cell medians, ranges and
directional changes. Keep setup and monitoring costs separate. Preserve
an interrupted trial and repeat all four blocks if collection fails.
Investigate any limit breach. No retries to select favorable samples.

### Execution and interpretation

The runs on 2026-12-22 used one 16-vCPU AMD EPYC 9T24 ECS with
Linux x86-64. Each cell used its own tenant and timeline, local
loopback and tmpfs for the data. Builds used the PG17 gitlink
1e01fcea, Rust 1.88 release services with testing enabled and a
single replica provider installation across all arms. Git tree
41396fa6258275af9a2b098c9e9d425523f21f98 contains the deployed
qualification code. The original runner used tree 0713f7e0.
The [performance guide](../../../test_runner/performance/README.md)
gives commands and evidence requirements.

A and B run pure transactions on the project and stage builds.
M and N add a native replica on those respective builds. H uses the
stage build and Arrow with DuckDB on the replica. Tables give medians
and ranges across four cells. A positive percentage means degradation.
The steady prefix marks primary metrics for the 60-second interval.
Report times use each cell's median across overlapping reads for
the concurrent phases. Short and sustained streams have separate
gates. A successful pytest cell records an observation. Performance
acceptance requires the campaign comparison.

### Original writer held through the entire workload

The pre-change v2 run completed all 20 cells. **FAIL** on 30 of 96
comparisons. In each of M, N and H, both pure controls were faster
on sustained TPS, WAL ingestion, P95 and P99 and generated less WAL
per commit. Each difference exceeded 20%. The H replica sustained
480 pending hits with zero refreshes. H primary TPS exceeded M and N
by 0.35% and 0.41%, P99 was 0.51% and 0.28% lower and bytes per
commit were 0.04% and 0.06% higher. The three-way similarity points
to a common effect. These comparisons leave the A and B failures
in force. The repeat barrier passed this time, with one M observation
at 0.08 ms and the others near 5.5 ms. Earlier failures stand.

| Metric | A | B | M | N | H |
| --- | ---: | ---: | ---: | ---: | ---: |
| `ingest_bytes_per_second` | 4,702,984.32 (4,542,742.18–4,724,840.18) | 4,606,414.57 (4,555,402.48–4,646,256.57) | 5,044,193.73 (4,989,196.40–5,050,379.88) | 5,003,100.87 (4,987,178.54–5,036,337.95) | 5,105,201.53 (5,026,409.26–5,185,089.94) |
| `p50_us` | 309.50 (306.00–317.00) | 313.50 (312.00–315.00) | 335.00 (335.00–338.00) | 334.50 (334.00–338.00) | 330.50 (326.00–337.00) |
| `p95_us` | 366.00 (363.00–371.00) | 367.00 (364.00–370.00) | 386.50 (385.00–388.00) | 389.00 (386.00–390.00) | 381.50 (377.00–382.00) |
| `p99_us` | 394.50 (392.00–399.00) | 393.00 (387.00–395.00) | 419.00 (419.00–421.00) | 420.00 (419.00–427.00) | 411.50 (410.00–416.00) |
| `tps` | 12,511.55 (12,062.39–12,557.39) | 12,242.87 (12,102.19–12,346.52) | 11,512.60 (11,404.00–11,526.38) | 11,433.54 (11,376.37–11,494.28) | 11,663.86 (11,472.67–11,837.54) |
| `wal_bytes_per_commit` | 382.87 (382.49–383.07) | 382.96 (382.75–383.04) | 445.34 (444.63–445.44) | 445.19 (444.58–445.50) | 445.37 (445.09–445.50) |
| `primary_ms` | 118.00 (117.76–118.16) | 118.15 (117.99–118.62) | 118.08 (118.04–118.11) | 118.21 (118.02–118.45) | 118.12 (118.10–118.18) |
| `steady.ingest_bytes_per_second` | 4,760,040.65 (4,753,992.73–4,797,747.74) | 4,747,621.99 (4,737,530.65–4,755,046.02) | 1,878,294.40 (1,875,861.96–1,879,469.06) | 1,876,659.66 (1,874,722.43–1,879,486.07) | 1,885,638.10 (1,885,071.67–1,895,140.49) |
| `steady.p50_us` | 311.00 (309.00–312.00) | 312.00 (312.00–313.00) | 360.00 (360.00–361.00) | 360.50 (360.00–362.00) | 356.50 (353.00–357.00) |
| `steady.p95_us` | 364.00 (363.00–366.00) | 364.00 (363.00–365.00) | 3,631.50 (3,612.00–3,639.00) | 3,647.50 (3,633.00–3,654.00) | 3,626.50 (3,622.00–3,633.00) |
| `steady.p99_us` | 390.00 (390.00–394.00) | 390.00 (389.00–391.00) | 6,589.00 (6,554.00–6,610.00) | 6,574.00 (6,565.00–6,601.00) | 6,555.50 (6,538.00–6,577.00) |
| `steady.tps` | 12,562.60 (12,543.90–12,664.55) | 12,528.63 (12,501.30–12,548.80) | 4,061.28 (4,057.19–4,063.96) | 4,059.10 (4,054.21–4,063.96) | 4,075.62 (4,074.51–4,094.20) |
| `steady.wal_bytes_per_commit` | 379.00 (378.92–379.08) | 379.04 (379.01–379.06) | 462.57 (462.47–462.64) | 462.49 (462.43–462.59) | 462.78 (462.75–462.99) |

| Metric | M/A | M/B | N/A | N/B | H/A | H/B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `ingest_bytes_per_second` | -7.26 | -9.50 | -6.38 | -8.61 | -8.55 | -10.83 |
| `p50_us` | +8.24 | +6.86 | +8.08 | +6.70 | +6.79 | +5.42 |
| `p95_us` | +5.60 | +5.31 | +6.28 | +5.99 | +4.23 | +3.95 |
| `p99_us` | +6.21 | +6.62 | +6.46 | +6.87 | +4.31 | +4.71 |
| `tps` | +7.98 | +5.96 | +8.62 | +6.61 | +6.78 | +4.73 |
| `wal_bytes_per_commit` | +16.32 | +16.29 | +16.28 | +16.25 | +16.32 | +16.30 |
| `primary_ms` | +0.07 | -0.06 | +0.18 | +0.05 | +0.10 | -0.02 |
| `steady.ingest_bytes_per_second` | +60.54 | +60.44 | +60.57 | +60.47 | +60.39 | +60.28 |
| `steady.p50_us` | +15.76 | +15.38 | +15.92 | +15.54 | +14.63 | +14.26 |
| `steady.p95_us` | +897.66 | +897.66 | +902.06 | +902.06 | +896.29 | +896.29 |
| `steady.p99_us` | +1589.49 | +1589.49 | +1585.64 | +1585.64 | +1580.90 | +1580.90 |
| `steady.tps` | +67.67 | +67.58 | +67.69 | +67.60 | +67.56 | +67.47 |
| `steady.wal_bytes_per_commit` | +22.05 | +22.04 | +22.03 | +22.02 | +22.11 | +22.09 |

| Metric | M | N | H |
| --- | ---: | ---: | ---: |
| `replica_ms` | 120.28 (120.26–120.31) | 120.06 (119.72–120.37) | 120.12 (119.98–120.23) |
| `replay_ms` | 0.98 (0.95–0.99) | 0.99 (0.96–1.04) | 1.02 (0.97–1.03) |
| `repeat_replay_ms` | 5.46 (0.08–5.50) | 5.46 (5.43–5.50) | 5.45 (5.43–5.51) |
| `first_ms` | 259.27 (258.13–261.19) | 260.46 (258.18–263.44) | 85.39 (83.30–87.86) |
| `repeat_ms` | 234.47 (233.17–237.12) | 235.28 (234.26–235.43) | 13.03 (12.88–13.05) |
| `pending_ms` | 234.62 (232.12–235.81) | 236.23 (233.48–239.55) | 13.06 (13.04–13.07) |
| `resolved_ms` | 235.70 (234.74–275.38) | 236.57 (234.04–256.37) | 16.18 (15.84–16.77) |
| `mixed_ms` | 276.79 (275.11–278.81) | 280.57 (275.48–282.76) | 19.68 (18.81–21.25) |
| `steady_ms` | 277.76 (276.34–278.69) | 278.94 (276.49–280.36) | 19.99 (19.53–20.11) |

| Metric | H/M | H/N |
| --- | ---: | ---: |
| `replica_ms` | -0.13 | +0.05 |
| `replay_ms` | +3.86 | +3.02 |
| `repeat_replay_ms` | -0.18 | -0.14 |
| `first_ms` | -67.07 | -67.22 |
| `repeat_ms` | -94.44 | -94.46 |
| `pending_ms` | -94.43 | -94.47 |
| `resolved_ms` | -93.14 | -93.16 |
| `mixed_ms` | -92.89 | -92.99 |
| `steady_ms` | -92.80 | -92.83 |

### Short workload with prompt retries

The v3 four-block control passed all 58 directional comparisons and
the report speed requirements. The largest degradation was 16.41%
in H WAL bytes per commit versus A. H observed the repeat target in
0.102 ms at the median, 3.76% and 14.79% slower than M and N.
During one first wait in each of N and H the eight prompt queries
were exhausted and the next query followed a 5 ms sleep. This
accounts for the two first-wait maxima above 6 ms. These are client
observations. A change in the polling interval can move the measured
time without changing physical WAL replay.

| Metric | A | B | M | N | H |
| --- | ---: | ---: | ---: | ---: | ---: |
| `ingest_bytes_per_second` | 4,601,279.86 (4,568,734.82–4,688,078.10) | 4,604,618.02 (4,583,351.00–4,633,933.98) | 5,009,580.67 (4,993,568.33–5,049,834.66) | 4,980,143.36 (4,964,775.43–5,035,396.49) | 5,047,339.54 (4,973,144.01–5,071,913.55) |
| `p50_us` | 314.00 (309.00–315.00) | 317.00 (312.00–319.00) | 337.00 (334.00–340.00) | 337.00 (336.00–339.00) | 333.50 (333.00–334.00) |
| `p95_us` | 369.00 (360.00–373.00) | 364.50 (362.00–370.00) | 384.50 (384.00–386.00) | 388.50 (387.00–390.00) | 384.00 (382.00–387.00) |
| `p99_us` | 394.50 (389.00–401.00) | 395.50 (388.00–399.00) | 418.00 (414.00–424.00) | 420.00 (419.00–422.00) | 413.50 (411.00–417.00) |
| `tps` | 12,239.84 (12,147.64–12,457.12) | 12,234.86 (12,173.88–12,312.07) | 11,434.39 (11,395.58–11,531.88) | 11,375.66 (11,337.84–11,493.34) | 11,516.96 (11,352.52–11,576.35) |
| `wal_bytes_per_commit` | 382.68 (382.31–383.03) | 383.02 (382.78–383.08) | 445.34 (445.14–445.44) | 445.16 (444.70–445.43) | 445.49 (445.24–445.54) |
| `primary_ms` | 118.24 (118.21–118.34) | 118.08 (118.02–118.20) | 118.01 (117.93–118.08) | 118.16 (117.96–118.51) | 118.33 (118.00–118.41) |

| Metric | M/A | M/B | N/A | N/B | H/A | H/B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `ingest_bytes_per_second` | -8.87 | -8.79 | -8.23 | -8.16 | -9.69 | -9.61 |
| `p50_us` | +7.32 | +6.31 | +7.32 | +6.31 | +6.21 | +5.21 |
| `p95_us` | +4.20 | +5.49 | +5.28 | +6.58 | +4.07 | +5.35 |
| `p99_us` | +5.96 | +5.69 | +6.46 | +6.19 | +4.82 | +4.55 |
| `tps` | +6.58 | +6.54 | +7.06 | +7.02 | +5.91 | +5.87 |
| `wal_bytes_per_commit` | +16.37 | +16.27 | +16.32 | +16.22 | +16.41 | +16.31 |
| `primary_ms` | -0.20 | -0.06 | -0.07 | +0.07 | +0.07 | +0.21 |

| Metric | M | N | H |
| --- | ---: | ---: | ---: |
| `replica_ms` | 120.50 (120.37–120.70) | 120.26 (120.20–120.57) | 120.25 (119.99–120.56) |
| `replay_ms` | 1.03 (0.98–1.04) | 1.04 (0.97–6.46) | 1.01 (0.99–6.42) |
| `repeat_replay_ms` | 0.10 (0.09–0.12) | 0.09 (0.08–0.11) | 0.10 (0.09–0.11) |
| `first_ms` | 250.36 (249.22–256.62) | 250.70 (247.22–264.69) | 72.10 (72.00–72.70) |
| `repeat_ms` | 234.56 (233.86–235.47) | 235.95 (234.17–237.77) | 12.95 (12.92–12.98) |
| `pending_ms` | 235.76 (234.86–238.27) | 237.58 (235.23–243.74) | 13.02 (12.99–13.05) |
| `resolved_ms` | 235.73 (233.78–237.84) | 236.28 (233.75–244.41) | 16.02 (15.98–16.09) |
| `mixed_ms` | 274.44 (272.48–283.00) | 282.55 (275.59–292.40) | 19.92 (19.40–20.47) |

| Metric | H/M | H/N |
| --- | ---: | ---: |
| `replica_ms` | -0.21 | -0.01 |
| `replay_ms` | -1.36 | -2.68 |
| `repeat_replay_ms` | +3.76 | +14.79 |
| `first_ms` | -71.20 | -71.24 |
| `repeat_ms` | -94.48 | -94.51 |
| `pending_ms` | -94.48 | -94.52 |
| `resolved_ms` | -93.20 | -93.22 |
| `mixed_ms` | -92.74 | -92.95 |

Extra queries are totals beyond the first query per wait across four
cells. Times are medians (minimum–maximum) in microseconds. CPU is
client thread CPU. SQL includes round trips. Gaps include requested
sleeps and other client time between polls.

| Phase | Arm | Extra queries | CPU µs | SQL µs | Gaps µs |
| --- | --- | ---: | ---: | ---: | ---: |
| first | M | 0 | 46.56 (44.11–63.45) | 998.50 (953.78–1009.72) | 0.00 (0.00–0.00) |
| first | N | 8 | 50.27 (43.65–217.15) | 1013.05 (943.96–1334.05) | 0.00 (0.00–5104.58) |
| first | H | 8 | 46.99 (44.62–255.47) | 984.79 (957.80–1267.46) | 0.00 (0.00–5119.89) |
| repeat | M | 4 | 40.45 (35.91–50.81) | 83.31 (72.00–103.13) | 4.59 (4.14–6.88) |
| repeat | N | 4 | 44.11 (32.29–57.20) | 72.48 (61.80–95.45) | 5.26 (0.00–8.85) |
| repeat | H | 5 | 47.91 (44.14–51.40) | 85.70 (73.00–97.16) | 6.08 (5.48–7.70) |

### Combined steady workload

**PASS for the bounded fixture.** All 96 directional comparisons and
all six report phases against both native builds passed. The largest
degradation was 16.46% in short-stream WAL per commit for H relative
to B while the low XID was still held. The same cost was present in
M and N. With that writer released, H sustained 11,796 TPS, down
5.86% and 6.14% from pure A and B. P99 rose from 391 to 407 µs.
Steady reports took 20.00 ms on H versus 279.10 and 277.98 ms
on M and N, or 13.95× and 13.90× faster. Relative to M and N under
the same load, H sustained 0.16% more and 0.35% fewer transactions
per second. Its P99 was 0.12% lower and 0.37% higher respectively.

All twelve mixed cells preserved the original pending visibility and
10,000-transaction phase. Each held XID 2791, then released it on the
same connection. An observer saw an idle writer with no XID or xmin
and snapshot xmin 12795. A separate replica monitor saw both committed
rows before and after sustained writes. All 1,440 scheduled reports
overlapped the measured workload. H returned 248 hits and 232 pending
hits with no refreshed groups. A pending hit can occur with other
concurrent transactions on replay. It does not identify the original
writer. Every final H read was a resolved hit.

The 84 monitored waits used 118 replay queries with at most four per
wait. H first and repeat medians were 0.947 and 0.086 ms. None of
these waits needed a sleep. The short control above exercised both
sides of the retry limit. This comparison changes writer lifetime and
wait policy together. The [earlier writer experiment](#releasing-the-writer-before-the-longer-stream)
and the separate short study inform their individual effects.

| Metric | A | B | M | N | H |
| --- | ---: | ---: | ---: | ---: | ---: |
| `ingest_bytes_per_second` | 4,658,319.42 (4,585,464.15–4,662,797.93) | 4,665,423.39 (4,636,557.24–4,690,361.10) | 5,008,841.70 (5,000,982.84–5,035,142.10) | 5,008,795.24 (4,978,455.25–5,078,656.03) | 5,052,984.78 (5,009,650.88–5,091,805.40) |
| `p50_us` | 310.00 (308.00–320.00) | 312.50 (310.00–314.00) | 336.50 (336.00–337.00) | 336.50 (333.00–337.00) | 334.00 (330.00–335.00) |
| `p95_us` | 363.00 (361.00–366.00) | 365.00 (362.00–367.00) | 385.00 (383.00–387.00) | 386.00 (382.00–387.00) | 382.50 (380.00–385.00) |
| `p99_us` | 392.00 (390.00–394.00) | 393.50 (388.00–397.00) | 420.00 (419.00–423.00) | 419.00 (414.00–422.00) | 414.00 (410.00–415.00) |
| `tps` | 12,380.59 (12,182.52–12,395.26) | 12,411.97 (12,343.15–12,468.66) | 11,433.24 (11,415.28–11,490.29) | 11,437.88 (11,355.62–11,588.63) | 11,536.03 (11,430.79–11,624.50) |
| `wal_bytes_per_commit` | 382.86 (382.76–383.07) | 382.50 (382.28–382.93) | 445.37 (445.24–445.46) | 445.36 (444.91–445.57) | 445.44 (445.26–445.48) |
| `primary_ms` | 118.03 (117.97–118.31) | 118.18 (117.82–118.42) | 118.31 (117.91–118.63) | 118.26 (117.88–118.63) | 118.07 (117.93–118.39) |
| `steady.ingest_bytes_per_second` | 4,748,427.62 (4,726,373.04–4,754,258.72) | 4,761,996.15 (4,755,018.40–4,775,169.82) | 4,444,702.75 (4,437,622.62–4,457,547.02) | 4,467,644.07 (4,441,153.75–4,526,716.18) | 4,447,444.53 (4,436,281.73–4,528,791.50) |
| `steady.p50_us` | 312.50 (312.00–313.00) | 311.50 (310.00–312.00) | 331.50 (331.00–332.00) | 330.00 (326.00–332.00) | 331.50 (325.00–332.00) |
| `steady.p95_us` | 365.00 (364.00–366.00) | 364.00 (362.00–365.00) | 381.00 (380.00–382.00) | 379.50 (375.00–382.00) | 380.00 (375.00–381.00) |
| `steady.p99_us` | 391.00 (390.00–392.00) | 391.00 (388.00–391.00) | 407.50 (406.00–410.00) | 405.50 (402.00–408.00) | 407.00 (402.00–408.00) |
| `steady.tps` | 12,529.78 (12,471.41–12,547.08) | 12,568.09 (12,548.67–12,600.98) | 11,777.06 (11,757.85–11,811.08) | 11,837.93 (11,767.54–11,992.13) | 11,796.01 (11,765.71–12,013.27) |
| `steady.wal_bytes_per_commit` | 379.06 (379.01–379.08) | 379.01 (378.98–379.04) | 377.50 (377.47–377.52) | 377.50 (377.49–377.57) | 377.12 (377.07–377.14) |

| Metric | M/A | M/B | N/A | N/B | H/A | H/B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `ingest_bytes_per_second` | -7.52 | -7.36 | -7.52 | -7.36 | -8.47 | -8.31 |
| `p50_us` | +8.55 | +7.68 | +8.55 | +7.68 | +7.74 | +6.88 |
| `p95_us` | +6.06 | +5.48 | +6.34 | +5.75 | +5.37 | +4.79 |
| `p99_us` | +7.14 | +6.73 | +6.89 | +6.48 | +5.61 | +5.21 |
| `tps` | +7.65 | +7.89 | +7.61 | +7.85 | +6.82 | +7.06 |
| `wal_bytes_per_commit` | +16.33 | +16.44 | +16.33 | +16.44 | +16.35 | +16.46 |
| `primary_ms` | +0.23 | +0.10 | +0.20 | +0.07 | +0.03 | -0.09 |
| `steady.ingest_bytes_per_second` | +6.40 | +6.66 | +5.91 | +6.18 | +6.34 | +6.61 |
| `steady.p50_us` | +6.08 | +6.42 | +5.60 | +5.94 | +6.08 | +6.42 |
| `steady.p95_us` | +4.38 | +4.67 | +3.97 | +4.26 | +4.11 | +4.40 |
| `steady.p99_us` | +4.22 | +4.22 | +3.71 | +3.71 | +4.09 | +4.09 |
| `steady.tps` | +6.01 | +6.29 | +5.52 | +5.81 | +5.86 | +6.14 |
| `steady.wal_bytes_per_commit` | -0.41 | -0.40 | -0.41 | -0.40 | -0.51 | -0.50 |

| Metric | M | N | H |
| --- | ---: | ---: | ---: |
| `replica_ms` | 120.05 (119.94–120.96) | 120.35 (119.98–120.70) | 120.36 (119.94–120.67) |
| `replay_ms` | 0.97 (0.95–1.01) | 1.00 (0.97–1.06) | 0.95 (0.92–0.98) |
| `repeat_replay_ms` | 0.09 (0.09–0.13) | 0.10 (0.06–0.12) | 0.09 (0.08–0.10) |
| `first_ms` | 259.43 (258.57–260.28) | 259.25 (257.90–260.00) | 84.91 (81.80–85.79) |
| `repeat_ms` | 236.78 (234.68–238.35) | 235.27 (233.93–236.36) | 13.02 (12.87–13.19) |
| `pending_ms` | 235.68 (234.16–237.09) | 235.06 (234.37–236.86) | 12.95 (12.92–13.22) |
| `resolved_ms` | 237.30 (234.62–237.61) | 235.48 (233.96–236.35) | 16.36 (15.90–16.50) |
| `mixed_ms` | 277.98 (275.06–285.40) | 279.57 (275.07–285.72) | 20.01 (19.12–20.29) |
| `steady_ms` | 279.10 (276.95–280.00) | 277.98 (276.44–278.80) | 20.00 (19.79–20.56) |

| Metric | H/M | H/N |
| --- | ---: | ---: |
| `replica_ms` | +0.26 | +0.01 |
| `replay_ms` | -2.11 | -4.85 |
| `repeat_replay_ms` | -1.12 | -11.90 |
| `first_ms` | -67.27 | -67.25 |
| `repeat_ms` | -94.50 | -94.47 |
| `pending_ms` | -94.51 | -94.49 |
| `resolved_ms` | -93.10 | -93.05 |
| `mixed_ms` | -92.80 | -92.84 |
| `steady_ms` | -92.83 | -92.80 |

Extra queries are totals beyond the first query per wait across four
cells. Times are medians (minimum–maximum) in microseconds. CPU is
client thread CPU. SQL includes round trips. Gaps include requested
sleeps and other client time between polls.

| Phase | Arm | Extra queries | CPU µs | SQL µs | Gaps µs |
| --- | --- | ---: | ---: | ---: | ---: |
| first | M | 0 | 48.85 (41.85–56.60) | 941.77 (925.35–982.52) | 0.00 (0.00–0.00) |
| first | N | 0 | 60.65 (45.39–69.02) | 965.52 (939.83–1032.37) | 0.00 (0.00–0.00) |
| first | H | 0 | 50.11 (44.51–52.25) | 919.54 (889.76–942.96) | 0.00 (0.00–0.00) |
| repeat | M | 4 | 42.23 (40.31–80.96) | 72.55 (69.00–102.72) | 4.37 (3.99–13.65) |
| repeat | N | 3 | 48.51 (32.22–72.30) | 79.61 (49.58–91.82) | 6.09 (0.00–13.20) |
| repeat | H | 3 | 44.98 (36.11–57.16) | 68.34 (59.68–80.78) | 4.28 (0.00–5.91) |
| warmup | M | 0 | 34.46 (33.30–57.44) | 84.40 (79.18–98.32) | 0.00 (0.00–0.00) |
| warmup | N | 0 | 37.51 (34.24–50.96) | 84.00 (71.84–85.44) | 0.00 (0.00–0.00) |
| warmup | H | 1 | 36.73 (34.44–52.04) | 91.40 (83.10–121.77) | 0.00 (0.00–7.24) |
| image | M | 0 | 42.25 (37.91–51.19) | 107.04 (101.10–122.54) | 0.00 (0.00–0.00) |
| image | N | 0 | 45.48 (39.62–54.47) | 107.58 (95.88–134.06) | 0.00 (0.00–0.00) |
| image | H | 0 | 55.93 (44.67–63.57) | 113.28 (106.01–120.44) | 0.00 (0.00–0.00) |
| pending | M | 1 | 40.38 (36.11–53.64) | 90.06 (81.27–124.78) | 0.00 (0.00–5.77) |
| pending | N | 0 | 42.86 (35.68–55.55) | 87.41 (83.03–93.18) | 0.00 (0.00–0.00) |
| pending | H | 0 | 48.19 (32.17–60.42) | 92.66 (86.06–106.49) | 0.00 (0.00–0.00) |
| release | M | 0 | 33.82 (27.60–47.10) | 106.36 (95.20–109.70) | 0.00 (0.00–0.00) |
| release | N | 0 | 31.19 (28.23–48.45) | 107.79 (98.24–111.17) | 0.00 (0.00–0.00) |
| release | H | 0 | 33.69 (29.31–42.00) | 101.18 (93.55–112.43) | 0.00 (0.00–0.00) |
| final | M | 7 | 87.50 (81.41–101.09) | 160.06 (139.09–167.25) | 12.66 (8.15–14.78) |
| final | N | 7 | 72.91 (47.01–94.46) | 132.78 (113.58–173.79) | 12.20 (5.30–17.66) |
| final | H | 8 | 81.75 (48.86–89.64) | 128.76 (104.86–149.81) | 12.79 (6.09–18.36) |

### Transaction progress and setup costs

The first and last five seconds use the same raw transaction window
[definition](#progress-within-the-long-streams) as the earlier study.
A and B are pure controls in both series.

| Arm | Held first TPS | Held last TPS | Released first TPS | Released last TPS |
| --- | ---: | ---: | ---: | ---: |
| A | 12,540.0 | 12,375.7 | 12,596.6 | 12,376.7 |
| B | 12,472.2 | 12,323.4 | 12,513.2 | 12,424.1 |
| M | 11,529.4 | 1,346.8 | 11,848.2 | 11,591.8 |
| N | 11,508.1 | 1,339.5 | 11,878.1 | 11,614.9 |
| H | 11,643.1 | 1,352.3 | 11,828.4 | 11,636.5 |

The H arm lost most of its throughput by the last window when
holding the writer. After release, the last window stayed within 2%
of the first. Both native arms show the same pattern. This agrees
with the [PG17 horizon analysis](#progress-within-the-long-streams).

In the combined run the account update delta in every cell equaled
the raw transaction count. Together the 20 cells completed 14,536,038
steady transactions. The table gives total updates and the median
and range of per-cell HOT and new-page update shares. The pre-change
held run lacks matching account counters. The figures describe the
released profile and cannot apportion costs within the held run.

| Arm | Total account updates | HOT % | New page % |
| --- | ---: | ---: | ---: |
| A | 3,004,360 | 99.52 (99.48–99.54) | 0.48 (0.46–0.52) |
| B | 3,016,825 | 99.54 (99.54–99.55) | 0.46 (0.45–0.46) |
| M | 2,827,072 | 99.08 (99.06–99.10) | 0.92 (0.90–0.94) |
| N | 2,845,825 | 99.06 (99.04–99.08) | 0.94 (0.92–0.96) |
| H | 2,841,956 | 99.53 (99.52–99.60) | 0.47 (0.40–0.48) |

Role setup is separate from provisioning and transaction timing.
The rows show the held, prompt core and combined studies in execution
order, with durations in ms.

| Series | A | B | M | N | H | H/A % | H/B % |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Held | 4.93 (4.76–4.99) | 4.84 (4.69–4.92) | 4.79 (4.72–4.90) | 4.90 (4.86–4.94) | 4.85 (4.77–4.88) | -1.63 | +0.16 |
| Prompt core | 4.93 (4.88–4.97) | 4.82 (4.81–5.05) | 4.83 (4.77–4.95) | 4.86 (4.75–4.95) | 4.86 (4.73–5.10) | -1.50 | +0.81 |
| Combined | 4.94 (4.89–5.04) | 4.80 (4.79–4.81) | 4.92 (4.82–5.01) | 4.86 (4.71–4.92) | 4.83 (4.75–4.86) | -2.38 | +0.54 |

### Execution checks and scope

The previous runner rejected the combination of both policies. The
original H smoke passed. The v5 H smoke and ECS negative suite passed.
The latter rejected 18 invalid replay traces, seven invalid steady
timing or log mutations, 16 forbidden fields on each pure arm and
154 invalid mixed runs. Local synthetic counterexamples first showed
nine false acceptances in a development version of the validator.
The final validator rejected all nine and accepted the unchanged
controls. The two repairs bind pure controls to their exact fields
and require monotonic waits and wall time to agree across the two
streams.

The three comparisons used 60 distinct tenants. Both smoke runs
and all measured cells had exactly the required PG17 release JUnit
case with no skips. Offline replay reproduced the summaries, including
all 30 held-writer failures. The checks also reproduced twelve
historical results and the historical incomplete N4 rejection.
The first ECS setup attempt lacked PG17 Git metadata. The working
build used a full PG17 checkout and matched the pinned revision.
PG14–16 sources used for header generation were archives without
Git metadata. No other PG version was used for the server tests.

The clean candidate passed Ruff formatting and lint, mypy, six guard
driver tests, workflow path and shell checks, negative collection
and JUnit checks, link checks, patch round trips and whitespace checks.
The dedicated x64 release workflow includes combined smoke and
negative tests. Hosted CI was not run. The earlier PG core, other
LTAP suites and publication measurements were not rerun for this
test-driver change.

Independent review checked deployment and binary hashes, test
selection, timings, the actual service build in each cell, the
567 downloaded evidence files and the report tables. A separate
calculation from raw logs confirmed the 250 directional comparisons
and report overlaps. Including the short streams, the three runs
completed 9,153,849, 200,000 and 14,736,038 transactions respectively.

The joint profile qualifies the tested reporting query and workload
when the test's own transaction ends after the short stream. The
original long transaction pressure remains outside that envelope
and failed again. Applications retain control of their transactions.
Avoid leaving a diagnostic write open after the visibility check.
For persistent pressure, inspect transaction age, backend XIDs and
snapshot horizons together with WAL per commit and tail latency.
Neither test establishes a maximum safe application transaction age.
Keep the provider opt-in. The polling deadline detects late completion
but cannot preempt blocked network I/O. Long application transactions,
other query shapes, publication availability and production rollout
remain open.
