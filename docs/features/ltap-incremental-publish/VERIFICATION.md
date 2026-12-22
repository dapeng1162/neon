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
| B1 | Native REST configuration, actual snapshot, repeated reads and self-join across publication, refreshed cache, type/default and position/equality delete probes | PASS |
| B2 | Unique marker under bounded SHARE NOWAIT, exact committed prefix, quorum, page/segment boundary and pending at bootstrap | PASS |
| B3 | Long and overlapping transactions, commit only, abort, prepared and subtransactions, crash with pending pages | PASS |
| B4 | Cross-page key update, HOT, XID wrap, freeze, MultiXact and TOAST | PASS |
| B5 | Truncate/regrow, rewrite and fast add column isolate before unsafe publication | PASS |
| B6 | Sparse update across several groups, actual Tid Range Scan, unchanged object identities, byte counts and independent same-cut full scans | PASS |
| B7 | Empty and unchanged rows still commit state, corrupt state and stale writer rejected, kill before/after upload and commit, lost response, reload ancestry and exact live files | PASS |
| B8 | Lease loss, WAL hole and generation change stop progress, verified rebuild to new UUID | PASS |
| B9 | Online envelope, no source progress writes, sustained and single commit then 60 seconds idle, actual external version and complete rows within 30 seconds per acknowledgement | PASS for both measured streams |
| B10 | New reader after publisher and source stop, durability with three syncing Safekeepers and persistent services | PASS for local process loss |
| P | Physical single-update TP interference, four-method selection | PASS for one publication, selection open |
| G | Dedicated PG17 selection and raw gate | PASS locally, hosted unverified |
| I | Integration and independent review | BLOCKED |

## Measurement protocol

Use the [same TP comparisons](../ltap-query-acceleration/VERIFICATION.md#measurement-protocol).
Compare whole table, groups of 8/32/128 pages, two-cut differences and
logical decoding on identical data for append, sparse and hot updates.
Preserve every sample, pending commit and outage, nearest rank P50/95/99,
maximum and breaches. Include recovery and cache refresh. Check deadlines
against one monotonic clock. The verification full scan cannot supply
incremental input or be timed as part of the production path. Compare
actual storage, WAL and network bytes and query scan costs. Client-pinned
or simulated results alone cannot qualify native readers or durability.

## Earlier execution record

The [closed gate](../../../scripts/ltap_phase3.py) runs the three
[destination cases](../../../test_runner/regress/test_ltap_iceberg.py),
four [source cases](../../../test_runner/regress/test_ltap_incremental.py)
and the [cost comparison](../../../test_runner/performance/test_ltap_publish.py).
Use the [build and run instructions](../../../test_runner/README.md#ltap-phase-three).
Run as an unprivileged user on an isolated host with loopback networking,
fresh data directories and no cloud credentials. The source helper is
specific to standard PG17.5, 8 KiB pages and 16 MiB WAL segments.

* B1 and B7 use DuckDB 1.4.4 and PyIceberg 0.12.0. Verify the actual
  manifest-list ID against LoadTable responses. A cache hit may repeat
  only the previous verified ID. The [compatibility probe](../../../test_runner/regress/ltap-iceberg.md)
  documents the equality-ID encoding issue. The publisher writes only
  replacement data files. Catalog tests include a race on the same
  parent, process exit at three stages, a lost reply, corruption and
  an obsolete token used after the writer handoff.
* B2 through B6 test NOWAIT registration with a conflicting writer,
  marker identity, a WAL record larger than a segment, two outstanding
  XIDs on block zero, resolution with no new heap modifications, prepared
  commit and abort, subtransactions, shared tuple locks, freeze, external
  TOAST, and a single cross-group key change on a full page. The
  same-page and cross-page fixtures use different fillfactors. Compare
  both modified blocks, unchanged file names and real Parquet sizes.
  The initial epoch boundary case was a Rust unit test. The
  [later run](#design-3-follow-up) used a live PG17 cluster.
* B8 covers a start inside a record, a simulated lost lease during
  upload, term change on primary restart and a fresh UUID after
  truncate and regrowth. The stream unit test also rejects an omitted
  whole page. These controls do not establish recovery across a real
  retention gap or a sharded migration.
* B9 uses 1,500 rows, 12 serial transactions one second apart and a
  final isolated commit followed by 60 seconds without further client
  writes. Every transaction updates 100 rows, including overwritten
  versions. Count the staged interruption in elapsed time. A second
  reader retains its initial snapshot. Reopen the measured cuts after
  timing on different Static Computes. Verify a new reader after all
  Neon processes stop. The deadline applies to each individual sample.
  These workload points do not exhaust the 10,000-row and 10 MiB envelope.
* B10 uses three syncing Safekeepers, Compute fsync and synchronous
  commit. The REST fixture can reopen the SQLite head after disposing
  the original server and engine. The local S3 mock remains in memory.
  Storage-service crash durability, production permissions, long-term
  retention and GC are unverified.

On the x86-64 ECS host the online case observed all 13 acknowledgements,
P50 1.956209076 s and P95, P99 and maximum 2.614683195 s. No sample was
pending or over 30 seconds. The independently run source cases passed.
This earlier run preceded stricter cut rechecks, extended WAL and rewrite
coverage. SSH connectivity was lost during the later combined gate. No
completion is inferred for that run.

## Rust verification

Use the [baseline prerequisites](../../../test_runner/README.md#ltap-baseline)
and run these checks at the repository root.

```sh
cargo fmt -p safekeeper --check
cargo clippy --locked -p safekeeper --features testing --bin ltap_wal --no-deps -- -D warnings
cargo nextest run --locked -p safekeeper --features testing
```

On Linux AArch64 with Rust 1.88.0 these checks passed, with 38 nextest
cases and zero skipped. The local walproposer test build linked the
PG17 PIC variants of pgcommon and pgport after the static archives failed
PIE relocation. The workspace checks `cargo fmt --all -- --check` and
`./run_clippy.sh` fail in unchanged `libs/remote_storage`. The former
reports differences and trailing whitespace in `gcs_bucket.rs`. The
latter reports 41 errors including unused imports. No lint policy has
been relaxed.

## Final local PG17 run

AArch64 Linux release testing build. All eight incremental cases ran with
zero skips or reruns. The catalog restart, VACUUM FULL rejection and
end-to-end recovery controls were included. The visibility log contains
13 commits, 13 observed, 0 pending, 0 breaches and
0 unavailable intervals. The publisher measured 13 batches after bootstrap.
Nearest-rank visibility in seconds follows.

| P50 | P95 | P99 | Maximum |
| ---: | ---: | ---: | ---: |
| 0.599143 | 0.960175 | 0.960175 | 0.960175 |

Each cell reports actual Parquet bytes written and elapsed milliseconds
from the commit acknowledgement through the new external query. The
[control setup](../../../test_runner/performance/README.md#ltap-phase-three)
describes slot feedback, the comparison stream and excluded costs.

| Method | Append | Sparse | Clustered |
| --- | ---: | ---: | ---: |
| full | 97,634 / 566.3 | 98,684 / 609.5 | 98,681 / 602.0 |
| pages8 | 6,091 / 510.7 | 140,662 / 869.8 | 6,157 / 553.2 |
| pages32 | 9,919 / 504.0 | 105,470 / 730.6 | 23,224 / 565.2 |
| pages128 | 9,919 / 515.9 | 99,788 / 649.6 | 56,178 / 603.7 |
| diff | 6,137 / 955.9 | 104,983 / 1092.3 | 8,227 / 1014.2 |
| logical | 6,137 / 136.7 | 104,983 / 227.4 | 8,227 / 154.7 |

Eight-page groups reread 6,440 of 6,500 live rows for sparse updates and wrote
42.54 percent more Parquet bytes than full replacement. The same width
saved bytes on inserts and clustered updates. This is a workload-specific
tradeoff. Keep all four approaches experimental. The alternatives still
need repeated blocks, TP interference, recovery and complete storage and
network accounting before production selection.

## Concurrent publication

In the [four-block comparison](../../../test_runner/performance/README.md#concurrent-incremental-publication)
each of 16 workloads completed 10,000 transactions. The four I workloads
overlapped a complete incremental publication and an independent query
with pgbench. A and B represent the project and stage references. C is
the current build without publication. In I the measured advance replaces
one group after a single confirmed update. The services in B, C and I
have identical Pageserver and Safekeeper binary hashes. Only the testing
helper and publisher need to run for I. The Linux AArch64 release
`ltap_wal` SHA-256 was
`206bf17b8f7b48983bedbe17fd2bab5c2be795d8b517c57a4cb1c0e7505b0bf6`.

Median and range over four rotating serial blocks follow. Rates are
per second. The publication interval starts after the first logged
transaction, and visibility starts at the source acknowledgement.

| Metric | A | B | C | I |
| --- | ---: | ---: | ---: | ---: |
| `ingest_bytes_per_second` | 1,893,233 (1,743,078–1,991,720) | 1,962,388 (1,847,157–1,984,801) | 1,960,376 (1,946,461–1,981,017) | 1,981,400 (1,968,999–1,992,969) |
| `p50_us` | 752.00 (740.00–799.00) | 748.00 (739.00–771.00) | 747.50 (738.00–748.00) | 737.00 (735.00–739.00) |
| `p95_us` | 997.00 (925.00–1,293.00) | 942.00 (929.00–1,117.00) | 945.50 (928.00–968.00) | 955.50 (939.00–976.00) |
| `p99_us` | 1,287.50 (1,019.00–1,875.00) | 1,047.00 (1,033.00–1,439.00) | 1,055.50 (1,037.00–1,216.00) | 1,103.00 (1,066.00–1,208.00) |
| `tps` | 4,965.93 (4,575.75–5,219.32) | 5,143.92 (4,844.20–5,203.76) | 5,140.35 (5,103.56–5,194.83) | 5,190.76 (5,159.64–5,224.22) |
| `wal_bytes_per_commit` | 382.81 (382.74–382.85) | 382.97 (382.69–383.05) | 382.75 (382.69–382.79) | 383.04 (382.99–383.08) |
| `primary_start_ms` | 114.01 (112.62–116.64) | 121.10 (110.43–143.40) | 111.90 (110.23–112.14) | 111.58 (111.40–112.92) |
| `publication_ms` | — | — | — | 514.64 (513.54–517.13) |
| `visibility_ms` | — | — | — | 546.34 (543.96–549.63) |
| `rewritten_bytes` | — | — | — | 3,198.00 (3,198.00–3,198.00) |
| `decoded_wal_bytes` | — | — | — | 98,532 (98,008–102,544) |

Directional degradation in percent. Negative values indicate improvement.

| Metric | C/A | C/B | I/A | I/B |
| --- | ---: | ---: | ---: | ---: |
| `ingest_bytes_per_second` | -3.546 | +0.103 | -4.657 | -0.969 |
| `p50_us` | -0.598 | -0.067 | -1.995 | -1.471 |
| `p95_us` | -5.165 | +0.372 | -4.162 | +1.433 |
| `p99_us` | -18.019 | +0.812 | -14.330 | +5.349 |
| `tps` | -3.512 | +0.069 | -4.527 | -0.911 |
| `wal_bytes_per_commit` | -0.017 | -0.059 | +0.060 | +0.018 |
| `primary_start_ms` | -1.854 | -7.598 | -2.132 | -7.859 |

All 28 directional comparisons passed. The largest degradation was
5.349 percent in P99 against B. A varied between 1,019 and 1,875
microseconds, so the lower median in I relative to A cannot establish
an improvement from publication. The update occurs just before pgbench,
and only the advance and reader run inside the TP window. This comparison
uses the baseline single unsynced Safekeeper and Compute `fsync=off`.
Use B9 for the three-member online test. The separate CI smoke path ran
one batch in 512.745 ms with visibility in 547.796 ms.

Independent review checked all 16 raw transaction logs and JUnit reports,
the 28 comparisons, all 13 online observations and the 18 cost records.
Each timed advance and external read overlapped 2,726 to 2,809 completed
transactions. The measured stream and interference case passed. B4,
B8 and B10 were incomplete at that point. The first experiment
kept the object store running.
For remaining qualification work see the [plan](PLAN.md#disposition).

### Design 3 additional gates

B4 must observe a real pre-wrap and post-wrap xid8 and static anchor with
pending and resolved rows. B8 requires an actual cutoff beyond the staged
LSN, rejected old readpoint, actual new branch, unchanged old UUID/head
and independent full comparison on rebuild. B10 requires distinct object
and catalog service processes with independent restart, verified snapshot
identity and rows after each and with the source off. Preserve failures.
All three require closed PG17 collection and JUnit verification and CI
selection. No new acceptance claim for the separate 30-second workload.


### Design 3 follow-up

The integrated Linux AArch64 PG17 run passed all ten incremental cases
plus one wrap and one restart case. The [wrap test](../../../test_runner/regress/ltap-wrap.md)
held XID 4294959108 open across 4294975489. The static anchors advanced
from 4294960128 to 4294976512. The last interval contained a 48-byte
COMMIT with no modified pages and candidate page 0. A separate run
included an additional WAL record and reached the same state. The
[history tests](../../../test_runner/regress/ltap-history.md) rejected
both an applied GC cutoff beyond the stored parent and a switched branch.
The earlier implementation accepted a switched branch, failing the
expected error assertion. Fresh registration rebuilt to a different UUID.
The [restart test](../../../test_runner/regress/ltap-restart.md) recovered
the REST catalog and the local object service independently. A stale
writer was rejected, pending pages resolved and an external DuckDB reader
reproduced the complete snapshot with the source stopped. An independent
reviewer reran all four cases. Power loss and HA remain untested.

The integrated B9 rerun observed all 13 acknowledgements, with median
662.24 ms, maximum 965.16 ms and zero 30-second breaches. This stream
includes idle time. Broader workloads and selection among publication
methods remain open.

### B9 boundary protocol

Use the same 12 serial commits spaced at least one second apart and
one isolated commit followed by 60 seconds without writes. Verify the
10 MiB and 10000-row peak against PostgreSQL and independent expected
rows. Measure UTF-8 and int4 sizes, update old and new images and the
100-row and 100 KiB maxima. Verify distinct complete versions, retry
without gaps, a pinned long read, an intermediate published prefix,
independent snapshot identity and full results at all observed cuts,
plus a fresh read after source stop. Require 13 observed commits, no
breach or pending sample, and retain timing and failure evidence.

### Online boundary results

The [boundary fixture](../../../test_runner/regress/ltap-boundary.md)
and the original stream used the same PG17.5 and three syncing
Safekeepers. Each row below represents one functional run. Bootstrap
includes the initial external read and is separate from commit age.
Nearest-rank P95 and P99 both select the maximum of thirteen samples.
All four runs observed every acknowledgement. Pending, unavailable and
over-limit counts were zero. Each isolated final commit was followed by
at least 60 seconds of source inactivity.

| Platform | Initial rows | Bootstrap ms | P50 ms | P95, P99 and maximum ms |
| --- | ---: | ---: | ---: | ---: |
| Linux AArch64 | 1500 | 1174.41 | 772.97 | 1373.95 |
| Linux AArch64 | 10000 | 2980.52 | 906.83 | 1264.85 |
| Linux x86-64 ECS | 1500 | 1083.75 | 801.69 | 1149.88 |
| Linux x86-64 ECS | 10000 | 3571.54 | 970.38 | 1392.75 |

The online check credits the first completed external query covering
each version. The full table had to identify exactly one version. Each
run detected the initial failure after staging, retried from the same
parent, verified the pinned reader, checked WAL continuity and compared
every cut with the independent static read. The full twelve-commit
sequence and the last isolated transaction all counted. A separate
repeat published the same source version twice. The second observation
did not overwrite the first. An early AArch64 run during concurrent
compilation took up to 24756 ms. The ECS boundary overlapped the
separate wrap test. These are deadline checks on the stated fixtures.
No throughput comparison across platforms is implied.

ECS also passed the ten incremental cases, the wrap case and the
persistent service restart case. XIDs 4294959108 and 4294975489 spanned
the epoch boundary. The final 48 bytes of WAL contained one record,
no modified pages and a retained candidate page 0. These cases leave
the repeated multi-method comparison, power loss and HA open.
