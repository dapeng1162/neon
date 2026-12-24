# Replica faults under local READ COMMITTED

Use the [release testing build](../README.md#ltap-baseline) and a fresh
[standalone replica installation](ltap-guard.md#deferred-duckdb-loading).
Keep the standard PG installation selected while building. Run as an
unprivileged user in an isolated Linux environment.

```sh
work=$(mktemp -d)
./scripts/ltap_pg_duckdb.sh "$work/replica" --replica
POSTGRES_DISTRIB_DIR="$work/replica" poetry run python scripts/ltap_phase4.py --suite replica
```

The [three mandatory cases](test_ltap_replica_faults.py) use a separate
tenant each. The [shared Arrow fixture](ltap-shared.md) uses eight groups,
two execution slots and the deferred provider's `duck_delta` mode. Each
successful accelerated report must match both independently derived
ordered rows and the native reference on its execution snapshot. Inspect
the DuckDB scan counts, shared generation and refresh count. The test
switches and extra reference execution make these timings unsuitable
for performance comparisons.

* **Limits.** Hold two executed reports after the scans. Verify both
  owners in `pg_locks`, the third reader's native fallback, explicit
  cancellation and immediate slot reuse. A 1 MiB DuckDB memory setting
  must fail the report. A statement timeout must interrupt a submitted
  query. DuckDB spill is disabled. Separately force a native PG sort
  with 64 KiB work memory, refuse temporary files at zero and require
  actual disk use under an 8 MiB allowance. Check the shared reservation
  before and after the faults. These settings do not cap total RSS.
* **DDL.** A column rename must interrupt a blocked report with SQLSTATE
  40001 and increment `pg_stat_database_conflicts.confl_lock`. The old
  column name must fail until reversal replays. Rebuilding after reversal
  must evict the pre-DDL image. In operation, recheck schema and permissions
  before resubmitting the entire failed statement.
* **Transitions.** Pause WAL replay across an acknowledged update. Require
  the old local result and then the new result after replay in the same
  RC transaction. Immediately stop and restart the replica. Require a new
  postmaster and generation zero on first build. Stop the primary and
  drain its Safekeeper connection before starting a distinct writer on
  the same timeline. Check acknowledged updates on both sides of the
  transition from one surviving replica session. Hold an unrelated
  transaction on the new writer until the reader proves pending-page
  refresh. Roll it back and force a checkpoint on this private fixture
  to replay the current running transactions. Require a clean horizon,
  a refresh with no further fact WAL and a subsequent hit. An ordinary
  commit alone may leave a gap in the known XIDs after replacement.

The suite provides no current-primary freshness, concurrent writer,
cross-history or production durability guarantee. Drain the disposable
Computes and restore the standard installation to roll back. No cache
state needs migration.
