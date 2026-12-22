# ltap-incremental-publish

Phase three implementation, standard Neon PG17.5 at `1e01fce`. Fixed
baseline `b3df668`, stage baseline `ltap2@0ffd47b`. The [reproduction steps](../../../test_runner/README.md#ltap-phase-three)
use isolated release builds and ephemeral data.
[Design revision 2](../../rfcs/2026-12-21-ltap-incremental-publish.md) passed independent
design review for controlled experiments. Reopen on failed assumptions.
Keep both paths opt-in, with no default dependencies or production claim.
See [verification](VERIFICATION.md) for gates and evidence.

| Slice | State | Owner, dependency and deliverables |
| --- | --- | --- |
| Design | DONE | Lead and independent verifier, revision 2 |
| B1 | DONE | Publication worker, independent REST reader, synthetic data and regression |
| B2, B3, B5 | DONE | Lead after design, WAL and static cut, transactions and isolation |
| B4 | DONE | Live PG17 epoch transition, delayed resolution and external read |
| B6, B7 | DONE | Publication worker and lead, group scans, atomic state and writer recovery |
| B8 | DONE | Actual history expiry, source movement and new registration |
| B9 | DONE for both fixtures | Publication worker and lead. The original stream and the row and byte boundary each require 13 complete observations |
| B10 | DONE for local process loss | Independent catalog and object service restarts |
| P | REOPENED | Lead. Single publication interference passed. Compare the other methods under the same load and include sparse-update write amplification |
| G | VERIFYING | Dedicated PG17 job and local closed selection. Hosted runner result outstanding |
| I | BLOCKED | Lead and independent verifier. Require engine comparisons and integration verification |

## Disposition

Keep single-cut publication as the recovery reference. Do not select a
production engine or default group size. Compare all four methods under
repeated sparse and clustered updates with the same external reader,
including retention, recovery and actual file and network costs. Keep
the per-commit 30-second deadline. None of the measured starts require
a persistent historical reader for the current stream.

## Phase three follow-up, design 3

Resume the outstanding fault gates independently of the
[Arrow consumer](../ltap-arrow-duckdb/PLAN.md). USER LOCKED, P0 recoverability
and real tests. Use the same source revision, publication format and fail-closed
policy as design 2. ARCHITECTURE ACCEPTED for the following test additions.
No production services, shared data or persistent credentials.

* B4. Use the pinned PG17.5 xid_wraparound test module in a disposable
  prefix and tenant. Advance in short batches with freezing and observe
  live PG xids around 2^32. Register close to the transition, allow for
  Neon's next-XID rounding, keep a low XID transaction pending across a
  visible higher transaction in the next epoch, resolve by commit alone.
  Require the real publisher, anchor, pending pages and external rows at
  each cut. Never change WAL or skip a failed crossing.
* B8. Bind source checks to an explicit branch and timeline when testing
  actual source movement, default main unchanged. Require the primary,
  cut, static compute, WAL reader and lease to match that binding. Check
  before any no-op and before publishing, preserve marker and full identity.
  An independent branch needs fresh registration and new destination UUID.
  With a short-lived real lease, advance an unbranched timeline after
  upload, wait for expiry, checkpoint and GC beyond the cut, require actual
  lease rejection. Keep the old external snapshot and rebuild on new UUID.
* B10. Run the existing REST catalog in a distinct child with SQLite on
  local disk, plus a pinned loopback SeaweedFS S3 service with a private
  directory. Keep access local and use test-only settings. Kill and restart
  each independently after acknowledged writes. Test actual PG publication
  with three syncing Safekeepers, reload state, check stale writer and
  pending commit resolution. Stop Compute and publisher and verify the
  manifest and complete rows with a fresh DuckDB client. This measures
  process restarts on local storage only. Power-loss durability, HA and
  remote service outages remain separate. Use an isolated PG17 CI entry
  with pinned tools and fail on unavailable dependencies.

### B9 boundary follow-up

Preserve the previous online point. Add a second dedicated run with the
[proposed limits](../../rfcs/2026-12-18-ltap-baseline.md) and the same
durability, Iceberg reader, staged failure, retry, pinned reader and
idle interval. Reuse the tested workload harness. Seed 10000 rows
totalling 10 MiB in the declared byte metric. Retain 100 hot rows at
512 bytes each including id. Change all 100 in one transaction for a
100 KiB old-plus-new update. Include delete and insert phases as well.
Vary ordinary business values and keys, with a unique complete table
per commit. Match the full result independently and check counts and
actual byte limits, without source progress writes. Keep the per-commit
30-second deadline. Report bootstrap separately. Require exact JUnit
selection in the dedicated PG17 job. This is a boundary fixture, not
a proof covering all workloads of equal size.
