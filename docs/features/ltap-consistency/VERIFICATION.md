# Consistency verification

Use PG17.5 release with testing, ltap_wal and LTAP Python requirements,
no LFC. Run `./scripts/ltap_phase4.py --suite physical`, then
`./scripts/ltap_phase3.py --suite wrap` in a disposable installation
and `./scripts/ltap_phase3.py --suite incremental` in the original
installation. Require exact collection and JUnit
membership including existing cases on both workflow paths.

| ID | Inputs | Required observation |
| --- | --- | --- |
| C1 | Synchronous writer with WAL receiver paused, then released, including asymmetric two-shard lag | Observe acknowledged flush ahead of ingestion, timeout or reject, retry reads complete data only after every shard reaches X |
| C2 | Broken history, expired grant and changed identity | Abort without result, validate original deadline, branch, placement and relation, clean up endpoints |
| F1 | Different M, transfer written before materialization on balances of 1000 each, committed after, both scan orders | Stale control 1000/1000, pending-only repair to 900/1100. Second transfer and publication between scans, including only one head advancing, preserve first result and see second on new query |
| F2 | Abort, cross-page update, delete to empty, partial group, keyless duplicates | Whole-group replacement and retained Parquet both exercised, real range plans, exact multisets against PG at X and expected data |
| V1 | Active, released and aborted subtransactions, 2PC before and after both outcomes, lock and updater MultiXact, HOT, frozen, TOAST, DDL after X | Raw status and tuple witnesses, physical CTIDs equal native at X and business rows match manual oracle. Verify old and new catalog identities and reject missing status |
| V2 | Real xid_wraparound with overlapping epochs | Compare independent and native selection before wrap, across wrap and after earlier commit |
| I | Dedicated suites, negative selection control, Python checks, diff and docs | No missing, extra, skipped or failed cases, independent review of full delta and evidence |

## Design and implementation review

The independent design reviewer cleared v1 before implementation, requiring
asymmetric lag, original lease expiry, real range and file reads, raw tuple
inspection before the PG control, and real XID wrap. Use release-pg17
(with the -std-fs suffix for that engine), no reruns. The original physical set was
test_ltap_candidate_recovery, test_ltap_cut, test_ltap_fusion_ab,
test_ltap_fusion_ba, test_ltap_fusion_changes, test_ltap_fusion_lag, test_ltap_fusion_failures
and test_ltap_mvcc. Wrap requires test_ltap_wrap. The current driver
also requires seven [storage cases](../ltap-storage/VERIFICATION.md).

During integration we added test_ltap_fusion_lag to require the same lag
failure through the live reader itself and to exercise both heads advancing.
The lag witness must precede the commit record on the paused shard.

## Evidence on 2026-12-30

Test tree based on de8b218 plus the eight Python files in this change.
The SHA-256 of the sorted path list piped through `xargs sha256sum | sha256sum`
is `eb78634781cd445e518eb74e7bd9a01e39f505e4e28c581bd5f7fb55cdaa0f3a`.
The isolated test copy matched all eight files. The local ARM64 release
binaries identify d5154438 with testing. PG, service and build sources
are unchanged between that revision and de8b218. The tests used Python
3.11, PG17.5 1e01fce, std-fs and separate standard and wrap prefixes.
Use the [phase four setup](../../../test_runner/README.md#ltap-phase-four)
and [wrap instructions](../../../test_runner/regress/ltap-wrap.md).
Each run retains collection.txt, results.xml and its log under the run ID.

| Run | Command | Collected / passed | Result |
| --- | --- | --- | --- |
| physical3 / ltap-mawx08lk | `./scripts/ltap_phase4.py --suite physical` | 8 / 8 | PASS, exit 0, C1 C2 F1 F2 V1 |
| wrap1 / ltap-9a7hu9nq | `./scripts/ltap_phase3.py --suite wrap` | 1 / 1 | PASS, exit 0, V2 |
| incremental1 / ltap-13906qrk | `./scripts/ltap_phase3.py --suite incremental` | 10 / 10 | PASS, exit 0, existing publication coverage |

No reruns, skips or deselections. An earlier physical1 collection failed
because a copied fixture lacked read permission. After correcting access,
physical2 passed seven cases. It was superseded by physical3 after adding
the single-shard timeout and tightening the shard and original cut checks.

* C1. With Safekeeper sync enabled the two shard ends were 0/15218E0
  and 0/1514A60. The latter preceded the precommit 0/15218B0.
  The barrier rejected the read. Both caught up to 0/15218E0 and
  Static returned 900 and 1100. On the fusion path the receiver stopped
  at 0/15D2D90 and the primary acknowledged 0/15D2DC0. The cut wait
  timed out after ten seconds. Retrying after release read both changed
  groups at X 22884016, even as both published heads advanced.
* C2. A same-name replacement, expiry of the original five-second grant
  despite renewal and an actual GC cutoff past M each rejected the read.
  The source publications remained unchanged.
* F1. In A then B order, M was 22883616 and 22883728 at X 22883896.
  In B then A order, M was 22875344 and 22875456 at X 22875624.
  Each stale pair was 1000 and 1000. Both WAL deltas had no modified
  blocks and candidate block 0. Each scan replaced group 0 and read
  unchanged Parquet groups. Moving only the second head between scans
  preserved 900 and 1100. New queries returned 850 and 1150. The
  separate timeout case repeated this with both heads moving.
* F2. At X 22905952 the first heap changed blocks 0, 8 through 15 and
  38. Group 1 became empty. Unchanged neighbors and four duplicates
  survived. The aborted writer on the other heap caused a pending-only
  visit. Executed Tid Range Scan plans and retained file paths are logged.
* V1. Four cuts yielded 4, 6, 6 and 1 visible rows. Prepared XIDs 750
  and 751 went from 0 and 0 to 1 and 2. The parent and released child
  became committed while the discarded child remained aborted. All
  required flags were observed. The pinned catalog survived the primary
  rename and replacement. A fresh cut resolved the new relation.
* V2. At 0/20246C8, 0/20247E0 and 0/2024810 the old XID 4294959109
  had statuses 0, 0 and 1. Low word 8193 was committed in the new
  epoch. All three physical selections matched 1500 native rows.

## Initial integration limits

The designated x86_64 host ran a fresh build from the pinned PG source.
`make -s -j10 check` in the PG build directory passed all 222 tests
(exit 0, pg.log). A supplemental native streaming replication control
first failed replay because resource manager 134 was absent. With
`shared_preload_libraries='neon_rmgr'` from public Neon fa504217, both
orders passed (exit 0, control.log). Pause standby replay before committing
a transfer, observe stale balances, resume through the acknowledged flush
and open a read-only RR transaction. Commit a second transfer between
table reads and let the standby replay it. The transaction kept 900 and
1100, and the next read saw 850 and 1150. The flush pairs were 0/30001A0
and 0/3000268, then 0/30003F8 and 0/30004C0. Both servers stopped.

At this stage remote Neon integration awaited authorization to transfer the
private source. These native PG controls do not exercise Pageserver,
Safekeeper or Iceberg. No production deployment or general claim that
CLOG can replace live snapshots follows from these tests.

The existing PR and main-push matrix selects x64 release v17 without LFC.
With sanitizers disabled and no test selection, the guarded SQL and
qualification steps run the wrap and physical drivers respectively.
No Rust or PG path filter gates this matrix for fixture, test or driver
changes. This is a static workflow check. Hosted CI was not run.

`poetry run ruff format --check .` and `poetry run ruff check .` passed.
In the shared checkout `poetry run mypy .` stopped at duplicate
csn_horizon modules in ignored artifacts. In the isolated checkout an
initial annotation error on the Parquet accumulator was fixed and the
same command passed all 351 sources. No test or type-check exclusions
were added.

## Local independent review

C1, C2, F1, F2, V1 and V2 passed local review. The reviewer checked the
full delta, hashes and original reports, including the tightened precommit
witness and GC check against the pinned X. The reviewer independently
ran collection and JUnit checks for all 19 nodes. Removing a collected
case, removing a reported case, duplicating a case and marking it skipped,
errored or failed were each rejected for every node (114 controls).
All 5120 CLOG decoder checks across byte values, bit offsets and segment
or epoch edges passed. The reviewer inspected remote PG logs and the
control script. The tests themselves were run by the lead. The integrated
remote Neon criterion I was still open at this review. Local checks also covered all
25 added links, new-file whitespace and staged and unstaged diff checks.

## Remote suite preflight on 2026-12-30

Criterion I now requires the [physical](../../../scripts/ltap_phase4.py)
suite including the storage cases (15), plus [wrap and incremental](../../../scripts/ltap_phase3.py)
(1 and 10). Require three successful driver exits, exact collection and
JUnit membership without skips, duplicates, errors or retries. The
independent reviewer compared all 26 nodes to the test modules and
ran 156 negative collection and JUnit checks. The sorted std-fs node IDs
including a newline per node have the following SHA-256 digests.

| Suite | Expected collection |
| --- | --- |
| physical | `418a6cb0459abad4150d595fd6d80c871585cf218e19c8548aa67e18a3982e86` |
| wrap | `eb73354afc5ec63164af2b319b06707a32145f64f4a80e9a094212be35c5e4ef` |
| incremental | `360967e5627a8c9af14f8eac6c49aabad2041a3eea2f838f7f83770a9542ade8` |

The remote x86-64 public checkout at fa504217 has the pinned gitlink,
matching PG17.5 binaries, pageinspect, test_decoding and neon_rmgr.
Both server binaries advertise testing. The public CLI and pytest
environment passed all five tests in test_runner/regress/test_combocid.py
with release-pg17-std-fs, no reruns, exit 0. A disposable PGXS installation
of the pinned xid_wraparound module consumed XIDs through 10000 and the
next allocated XID was 10001. The standard prefix remained separate.
DuckDB 1.4.4 loaded httpfs, avro and iceberg and passed an Arrow
aggregation smoke test. PyIceberg 0.12.0 and PyArrow 26.0.1 imported
in the same environment.
These controls count for zero of the 26 required nodes.

The remote26 evidence bundle contains the public binary digests,
smoke/collection.txt, smoke/results.xml, smoke/run.log, duckdb.log,
wrap-control/xid.sql.log and wrap-control/proof.log under results.
The local 38-file LTAP overlay manifest has SHA-256
`c62b446ab4ee65fb8b873b36df77615487b127be2836649b4b8d49bcd2582b66`.
After authorization, the on-host SHA-256 manifest matched all 38 paths.

## On-host integration on 2026-12-30

The designated x86-64 host used the public checkout and testing
binaries above, plus the verified overlay from the de8b218 worktree.
The service sources match de8b218. The Safekeeper manifest change
selects the default binary and adds the separate WAL helper.
The helper was built with `cargo build --offline --locked --release
-p safekeeper --features testing --bin ltap_wal` and passed to the
drivers via `LTAP_WAL`. The release builds used opt-level 1 and no
debug info. The helper SHA-256 was
`cb0e990330158fd3f6d4039f936afb7f86948000948e5dfaa5c6bff410edf789`.
See build.log, wal.sha256 and wrap.sha256 for the build and module
checks. The drivers used Python 3.11.18, PG17.5, std-fs, no LFC, no
pytest workers and no reruns. Only wrap selected the disposable prefix
built with [ltap_wrap.sh](../../../scripts/ltap_wrap.sh).

Each suite directory under results contains the driver log and exit
code. Each run directory below it contains collection.txt and results.xml.
The times below come from the JUnit testsuite element.

| Suite | Run | Collected / passed | Seconds | Exit |
| --- | --- | --- | --- | --- |
| physical | ltap-k20w795h | 15 / 15 | 133.959 | 0 |
| wrap | ltap-5umm4q2d | 1 / 1 | 46.755 | 0 |
| incremental | ltap-ekhdn8gz | 10 / 10 | 183.371 | 0 |

* Physical. The slow shard stopped at 0/152A388 before the precommit
  position 0/152D048. The fast shard and durable WAL reached 0/152D078.
  The barrier rejected the early read and both shards then reached the
  target. Both fusion orders replaced group 0 from pending alone at
  X 22914352. The four MVCC probes produced 4, 6, 6 and 1 visible
  rows, including prepared XIDs 750 and 751 transitioning from 0 and 0
  to 1 and 2. The two-shard direct reader fetched 24 pages with four
  workers and later refreshed two pending pages with zero modified pages.
* Wrap. The overlapping full XIDs were 4294959109 and 4294975489.
  At 0/1E8FB68, 0/1E8FC48 and 0/1E8FC78 the earlier writer had statuses
  0, 0 and 1. Each physical selection matched all 1500 native rows.
  The last 48 WAL bytes yielded no modified blocks and candidate 0.
  The three publications had distinct Iceberg snapshots.
* Incremental. The six modes each covered append, sparse and hot
  changes. Maximum visibility time across 18 samples was 1.674038488 s.
  The online probe observed all 13 commits, including the final isolated
  change, with maximum latency 1.230759033 s, zero pending commits and
  zero breaches of 30 s. The idle period lasted 60.000364564 s.
  The reader reopened the last snapshot after Neon stopped.

All three collection digests match the preflight table. The driver
exits and JUnit reports account for all 26 nodes without skips, failures,
errors, duplicates or retries. The 21 entries in runs.sha256 cover the
build evidence, selected incremental driver environment, suite logs,
exit codes, collections, JUnit reports and three JSON measurements.
The downloaded files matched the on-host checksums. The SHA-256 of
runs.sha256 is
`9d00b10308f0f7566f43a7d291cf9e3b26c2e071ae7a34f8e3b1d49d87d3e542`.

Criterion I passed independent review. The lead ran the suites on the
host. The reviewer checked the downloaded evidence against the current
drivers, all 38 source hashes and all 21 evidence hashes. Independent
recalculation confirmed the 18 samples, 13 commits, continuous publication
WAL intervals, 14 distinct snapshots including bootstrap and the injected
failure before retry.

These are functional checks on one host with mock S3. They do not
measure production durability or throughput.
