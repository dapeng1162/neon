# Shared Arrow groups on the PG17 standby

This opt-in variant of the [deferred provider](ltap-guard.md#deferred-duckdb-loading)
shares two unfiltered int32 columns of the guarded fact heap within one
replica. The [design](../../docs/rfcs/2026-12-22-ltap-shared-arrow.md) covers
ownership, memory accounting and snapshot fences.

## Installation and regression

Follow the [phase three setup](../README.md#ltap-phase-three) on Linux
with PG17.5 and testing release services. Run from the repository root.
Keep `POSTGRES_DISTRIB_DIR` pointed at the standard installation during
both builds. Use fresh independent destinations.

```sh
work=$(mktemp -d)
./scripts/ltap_pg_duckdb.sh "$work/guard" --guard
./scripts/ltap_pg_duckdb.sh "$work/replica" --replica
POSTGRES_DISTRIB_DIR="$work/replica" ./scripts/ltap_phase3.py --suite deferred
POSTGRES_DISTRIB_DIR="$work/replica" ./scripts/ltap_phase3.py --suite shared --guard-prefix "$work/guard"
```

The [dedicated suite](test_ltap_shared.py) runs seven serial cases, including
an incompatible startup probe in the guard prefix. The
[driver](../../scripts/ltap_phase3.py) requires the exact collected nodes
and successful JUnit outcomes. The x64 release PG17 CI job runs both suites.
Keep the [timing comparison](../performance/ltap-shared.md) separate.
The functional cases compare with native execution on the same PG snapshot.
Timing disables this extra execution.

## Configuration and limits

Keep the deferred provider's grants, tenant, timeline, preload order and
resource settings. Add the following to the replica startup configuration
for the [eight-group fixture](../fixtures/ltap_shared.py).

```ini
ltap.replica_reports = on
ltap.track_pages = on
ltap.shared_groups = 8
ltap.slots = 2
ltap.page_slots = 65536
neon.running_xacts_overflow_policy = wait
```

Use `ltap.shared_groups` from 1 through 256. The default zero preserves
backend-local caching. A positive value requires `--replica`, page tracking
and replica reports. The guard adapter accepts only zero. Session changes
are rejected. Uncertain recovery horizons, missing history or oversized
input can force a private uncached scan. The replay policy above is
required for hits. Use the [report SQL](ltap-guard.md#replica-report-modes)
in `duck_delta` mode. With sharing enabled even `duck_reuse` starts a
fresh engine and retains no idle DuckDB instance.

Each group covers 128 heap blocks. Its two fixed-width columns reserve
297984 bytes together. Eight groups cover up to 8 MiB of heap and reserve
2383872 bytes of payload plus one fixed header. Inspect the allocation as
a privileged user.

```sql
SELECT name, size, allocated_size
FROM pg_shmem_allocations
WHERE name = 'LTAP shared Arrow';
```

This reservation stays constant across sessions and evictions. It
excludes the page ring, lock, PG and DuckDB workspaces and results.
Each active reader uses at most another configured set of group buffers,
plus private descriptors. Larger input bypasses this allocation before
delivery and uses the existing bounded DuckDB input path, capped at
4194304 fact rows and 524288 weight rows. Admission limits concurrently
executing reports. Idle portals may still own PG result rows. No idle
session owns an Arrow image in shared mode.

## Reading the trace

Enable `duckdb.log_pg_explain` for the ordinary report counters and
a shared notice. `generation` identifies the metadata read before the
replay prefix. Zero denotes an empty slot. `saved=1` means this scan
installed the next generation, which may advance only the replay
cursor and pending set. `evicted=1` records replacement of a different
owner, catalog version or physical relation. A hit reads weights under
the statement snapshot and refreshes zero fact groups. Alternating roles
can repeatedly replace the one slot.

A generation mismatch before copying yields `action=race` and a private
heap scan into the already allocated buffers. A mismatch at publication
keeps the newer slot and returns the old statement's own result with
`saved=0`. The regression uses superuser-only `ltap.pause_before_copy`
and `ltap.pause_before_publish` to force both interleavings, using advisory
keys 331103 and 331104 outside shared locks. Leave those switches off.
Pending dirty groups must be rescanned through commit or rollback, even
when the final interval contains no new fact-page WAL. Revoked permissions
stop a subsequent FETCH before exposing results.

To revert, drain readers and restart the replica with
`ltap.shared_groups=0`. Every restart discards the slot. No on-disk
state, WAL format or primary configuration changes are needed.
