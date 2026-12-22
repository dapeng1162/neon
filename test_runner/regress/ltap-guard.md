# Guarded reports on a Neon read replica

This disposable experiment implements the [guarded SQL design](../../docs/rfcs/2026-12-21-ltap-query-acceleration.md)
for one report family. It requires a Linux testing host, the pinned Neon
PG17.5 release build and a dedicated installation. Use trusted
roles and a clean instance with no external data sources or credentials.
Keep the [phase-two installation](ltap-rc.md) separate.

## Build and test

Follow the [prototype prerequisites](../README.md#ltap-prototypes) for the
standard testing binaries, Python environment and PGXS build dependencies.
From the repository root, select a new path for the private installation.

```sh
guard="$PWD/pg_install_guard"
./scripts/ltap_pg_duckdb.sh "$guard" --guard
poetry run python scripts/ltap_phase3.py --suite guard --guard-prefix "$guard"
poetry run python scripts/test_ltap_guard_mix.py
```

The installer copies the source PG17 distribution selected by
`POSTGRES_DISTRIB_DIR` (default `pg_install`). It verifies the same pinned
sources and shared library as phase two, applies the
[additional patch](../../scripts/ltap_guard.patch) and compiles the
[adapter](../../scripts/ltap_guard.c) into the private extension.
`LTAP_ARCHIVES` selects an offline archive directory. `LTAP_JOBS` sets
parallel build jobs. Installing without either flag retains the phase-two
planner and execution policy.

The guard suite runs the [original cases](test_ltap_guard.py),
[replica report cases](test_ltap_cache.py) and one
[mixed workload](../performance/test_ltap_guard_mix.py) in fresh tenants
with LFC. Run the [comparison](../../scripts/ltap_guard_mix.py) separately
on an idle host following the [measurement protocol](../../docs/features/ltap-query-acceleration/VERIFICATION.md#measurement-protocol).
A single mixed run establishes path coverage only.

## Admission and execution

The [fixture](../fixtures/ltap_guard.py) defines the schema, report and
endpoint settings. Preload Neon and pg_duckdb on both Computes and register
the extension on the primary for the registered adapter. The
[replica-only installation](#replica-only-installation) below has a separate
admission policy. In both cases, enable routing on the replica by
setting both `ltap.tenant_id` and `ltap.timeline_id` at startup. Missing
both disables acceleration. A candidate with an incomplete or mismatched
identity, a static endpoint, promotion or a writable transaction raises an
error. The endpoint must be in recovery with `neon.compute_mode=replica`.
Grant `ltap_analytics` and the required SELECT privileges separately.

```sql
SET statement_timeout = '30s';
SET duckdb.log_pg_explain = on;
SELECT fact.bucket, sum(amount * weight)
FROM public.fact JOIN public.weights ON fact.bucket = weights.bucket
GROUP BY fact.bucket ORDER BY fact.bucket;
```

Only the validated non-null integer schema, the specified key and check
constraints and this rewritten expression shape qualify. An optional
`WHERE fact.bucket >= $1` accepts a bound int4 parameter or integer
constant. The fact primary key bounds the input. The composite weights
key limits join fanout. These bounds prove each integer multiplication
and the final bigint conversion safe. A different operator, a filtered
aggregate, views, row security, unvalidated bounds or an unrecognized
expression keeps native PG execution. DuckDB-specific statements and
direct engine calls are denied. `duckdb.force_execution` has no authority
to override the guard.

The planner wraps the native root with the original rewritten candidate
and preserves PG's range table, permission checks and dependencies. Each
executor start chooses a private copy. InitPlan checks privileges before
the engine binds. Disabled roles, unsupported isolation or cursor flags,
nested execution and exhausted slots select native execution before
binding. Admission uses transaction-owned nonblocking advisory locks,
one per `ltap.slots` entry across the Compute. Normal completion or closing
a cursor releases the slot. Transaction cleanup handles errors and
backend exit. Rechecking the role, endpoint, timeout and active snapshot
at scan time also covers delayed FETCH. Errors after initialization
propagate to the client. Never retry a partially consumed report.

Use READ COMMITTED with a nonzero statement timeout of at most 60 seconds.
The experiment permits up to four slots, four DuckDB threads per backend
and 512 MiB of DuckDB-managed memory per backend. These limits do not cap
process RSS. Disable async I/O threads, external access, directory
exceptions, extension installation and loading, and PG scan workers.
The configured temporary storage limit is 64 MB. Local file access stays
disabled, so a query that requires a disk spill can fail. Do not enable
external access to make such a query succeed.

### Replica-only installation

To run the Arrow and DuckDB modes on a fresh deployment, keep the
writer's standard preload list and omit `CREATE EXTENSION pg_duckdb`
everywhere. Create the group on the writer and grant it to the authorized
reader, along with the table or column privileges required by the SQL.

```sql
CREATE ROLE ltap_analytics NOLOGIN;
GRANT ltap_analytics TO analyst;
GRANT SELECT (bucket, amount) ON public.fact TO analyst;
GRANT SELECT ON public.weights TO analyst;
```

Use the private guard installation on the replica. Apply the endpoint
identity and resource settings in
[`replica_settings`](../fixtures/ltap_guard.py) at startup, including
`shared_preload_libraries='neon,pg_duckdb'` and
`duckdb.postgres_role='ltap_analytics'`. Add
`ltap.replica_reports=on` (default off). Enable page tracking as described
below for local reuse. Set `ltap.report_mode` to `duck_join`,
`duck_preagg`, `duck_delta` or `duck_reuse` in the reporting session.

This configuration permits only those four modes. The default `guard`
and the C controls execute in native PostgreSQL. The replica checks the
group's existence, NOLOGIN attribute and effective membership. A missing
group prevents acceleration even for superusers. Either an installed
`pg_duckdb` SQL extension or a `duckdb` foreign data wrapper conflicts
with this installation. A conflicting configuration selects native PG
before binding. An admitted cursor retains its original mode, caller and
authorization source, and errors if that authority no longer holds on
FETCH. See the [dedicated regression](test_ltap_replica_engine.py).
To disable this path, drain sessions, set `ltap.replica_reports=off`
and restart the replica. The writer requires no extension cleanup.

### Deferred DuckDB loading

Use a separate prefix for the [standby provider](../../scripts/ltap_replica.c)
that loads DuckDB only in the reporting backend. The dedicated suite
also needs Linux `/proc`, `readelf` and a C compiler for its installation
and ABI failure tests.

```sh
replica="$PWD/pg_install_replica"
./scripts/ltap_pg_duckdb.sh "$replica" --replica
POSTGRES_DISTRIB_DIR="$replica" poetry run python scripts/ltap_phase3.py --suite deferred
```

Keep the same writer, grant and replica settings above. Change the replica
preload to `shared_preload_libraries='neon,ltap_replica'`. Enable
`ltap.replica_reports=on` and use `ltap.track_pages=on` for page tracking.
The provider reserves the `duckdb` and `ltap` prefixes. Set the resource
limits with `duckdb.threads` and `duckdb.max_memory`. The `worker_threads`
and `memory_limit` aliases are unsupported. Only superusers can change
resource settings by default. Startup rejects out-of-range limits,
invalid boolean values and unrecognized names under either prefix.
Use 1 to 4 admission slots and 16 to 65536 page slots.
The provider exposes no DuckDB SQL API.
The installer removes inherited pg_duckdb extension files from the new
copy. Mixing the two preload modules is unsupported and fails startup.

Before each execution of a bound report, including every FETCH, the
provider processes queued catalog invalidations and repeats PostgreSQL's
table and column permission checks. A replayed revocation of a required
privilege stops the next FETCH before it can return more rows, even when
DuckDB has already computed them. Privileges on the referenced columns
suffice. An authorized cursor keeps its original data snapshot.

To verify revocation, wait for replay and inspect the analyst's privileges
on a separate monitoring connection. Issue FETCH directly on the cursor
connection. An intervening query there can refresh the catalog cache and
hide a missed invalidation.

The [admission tests](test_ltap_deferred.py) configure one or two
`ltap.slots` and use distinct analyst sessions. Inspect `pg_locks` on
the replica for granted advisory locks with database 0, class ID
`0x4c544150`, object sub-ID 3 and the zero-based slot as object ID.
An admitted cursor holds its slot from DECLARE until CLOSE or transaction
cleanup. A competing backend that finds all slots occupied executes the
native plan and emits a single `LTAP native fallback: no available slot`
notice. With two open cursors, each backend retains its own cache and
processes replayed changes independently. These tests cover overlapping
portal lifetimes. They do not measure simultaneous DuckDB execution
or aggregate memory usage.

Monitoring, planning, EXPLAIN and native fallback leave DuckDB unmapped.
The first authorized execution opens `libduckdb.so` and
`ltap_engine_v1.so` from the server's own `pkglibdir`, checks the DuckDB
version and the private ABI, and retains the code until backend exit.
This first execution pays for the load even in modes that create a fresh
database per query. Failed loading stops the report before output. After
restoring the matching files and rolling back any failed transaction, the
same session can retry. The [deferred regressions](test_ltap_deferred.py)
check this in a disposable copy. For upgrades or rollback, drain sessions
and restart the reader with a complete matching prefix and preload settings.
Never replace a mapped library in place.

## Replica report modes

The [report executor](../../scripts/ltap_report.c) accepts the same SQL,
parameters, schema and permissions as the default guard. Select a mode on
the admitted connection. The setting cannot override PG permissions,
the role gate, supported query shape or endpoint restrictions.

| ltap.report_mode | Execution |
| --- | --- |
| guard (default) | Existing DuckDBScan |
| join | Diagnostic control evaluating every matching product in LTAPReport |
| preagg | Stream PG rows and multiply sums once per matched key |
| arrow | Same reduction over backend-local Arrow batches, rebuild all on fact changes |
| delta | Same batches with changed page groups replaced independently |
| duck_join | DuckDB joins the Arrow inputs before aggregation, with full cache refresh |
| duck_preagg | DuckDB aggregates both Arrow inputs before joining, with full cache refresh |
| duck_delta | Same DuckDB preaggregation with selective page group refresh |
| duck_reuse | Same selective refresh and query with [backend-local instance reuse](#backend-local-instance-reuse) |

For the cached modes add these settings **at replica startup**, keeping
the preload order from the [fixture](../fixtures/ltap_rc.py) and matching
primary and standby PG capacity settings.

```ini
ltap.track_pages = on
ltap.page_slots = 65536
neon.running_xacts_overflow_policy = wait
```

```sql
SET statement_timeout = '30s';
SET duckdb.log_pg_explain = on;
SET ltap.report_mode = 'duck_delta';
SELECT fact.bucket, sum(amount * weight)
FROM public.fact JOIN public.weights ON fact.bucket = weights.bucket
GROUP BY fact.bucket ORDER BY fact.bucket;
```

Check for LTAPReport in EXPLAIN and the LTAP report notice on execution.
The notice records the action, total and refreshed groups, batches, maximum
batch length, matching page events, facts consumed and multiplications.
A hit reads weights and all cached fact columns. The cache stores no
aggregates. A refresh rescans selected physical ranges under the statement
snapshot. A rebuild reads the entire fact heap. Overflow indicates a gap
in the page ring and forces a full scan. A build can also follow a change
in identity or relation metadata.

The [cache](../../scripts/ltap_cache.c) observes main-fork page references
during replica recovery. It uses one shared ring of 16 to 65536 entries
(about 1 MiB by default). The ring contains no tuple values. Clean recovery
snapshots with no pending XIDs at the observed transaction frontier can
publish or reuse an image. A replay LSN alone cannot establish this.
Tracking is off by default. Missing history at startup, other CLOG overflow
policies, snapshots outside that frontier and fact heaps above 32768
blocks can bypass the cache. C modes then use streaming preaggregation.
DuckDB bypasses build private columns for the statement. The
[concurrent replay path](#concurrent-replay) permits `duck_delta` to reuse
unchanged groups on a busy replica with a previously verified image.

Each backend owns at most one image. The [Arrow C Data buffers](../../scripts/ltap_batch.cpp)
hold signed int32 buckets and amounts in groups of 128 heap blocks.
The two value buffers together reserve at most 72.75 MiB per backend,
plus descriptors and allocator overhead. They can remain allocated between
statements even if the report mode changes. Slots cap simultaneous scans,
not the number of idle backends holding images. Each C report supports
524288 distinct weight buckets, with a separate hash table and sorted
output in the portal. A larger weight set raises SQLSTATE 54000.
These allocations are independent of DuckDB's memory settings.
Closing the connection frees its image. Drain all sessions and restart
without tracking to reclaim the ring. Rollback requires no data migration.

### DuckDB over Arrow

The [private engine](../../scripts/ltap_engine.cpp) opens a fresh connection
for each statement. Only `duck_reuse` retains the in-memory DuckDB
instance across statements. Both temporary views use
`arrow_scan_dumb` so DuckDB applies the predicate and projection itself.
The backend passes the signed threshold as an integer parameter, including
a typed NULL where appropriate. Each scan borrows the two column buffers
until DuckDB has finished and released every stream. Only the PG backend
reads heap tuples or touches PG APIs. Cancellation interrupts the engine
before PG processes the pending interrupt. Memory exhaustion fails the
statement. No DuckDB spill directory, persistent views or external
access are enabled.

With `duckdb.log_pg_explain` enabled, require an additional `LTAP DuckDB`
notice for the selected mode. It reports the fact and weight rows and
nonempty batches delivered to the actual DuckDB scans. These can be zero
when DuckDB eliminates a scan, for example with a NULL lower bound.
`join_rows` counts original matching pairs via SQL `count(*)` in
`duck_join` and the matching keys emitted by the preaggregated join in
the reduced modes. The LTAP report notice records the fact rows
prepared in PG, including any input later pruned by DuckDB. Its
`products` field records the same count as `join_rows` in DuckDB modes.

These modes admit up to 4194304 fact rows and 524288 **weight rows**.
An oversized weight input raises SQLSTATE 54000. Private heap scans pack
32768 rows per batch, reserving up to 32 MiB for a bypassed fact scan
and 4 MiB for the always fresh weights. The backend releases those
temporary inputs after each execution. A cursor retains up to 524288
ordered result rows (8 MiB on the supported 64-bit builds). These PG
allocations, cache memory and descriptor overhead are separate from
the DuckDB memory limit. Disable the new execution modes by setting
`ltap.report_mode` back to `guard` before starting the next report.

## Evidence and cleanup

In guard mode check the `DuckDBScan` provider in a separate EXPLAIN, the binding notice
and both `PGDuckDB/PostgresTableReader` notices on the executed report.
An empty result may allow the engine to omit scans. The regression checks
the bind for those cases. The test harness exercises both PG plan cache
modes, DDL, column privileges, RLS, a historical endpoint and failure
after partial output.

Superuser test controls are off by default. `ltap.verify` runs an
independent native plan through a test receiver using the original
QueryDesc snapshot. The harness compares the resulting notices and
accelerated rows against independently expected rows.
`ltap.pause_before_choice` and `ltap.pause_after_scan` synchronize replay
and cancellation through advisory keys 331101 and 331102.
`ltap.fail_after_row` injects a failure after one delivered row.
In LTAPReport the after-scan barrier waits on the same key after materialization.
The superuser-only ltap.fail_refresh setting injects an error during a
group load. The next cacheable report must rebuild from scratch.
Keep these controls disabled while measuring throughput.

Results describe the replica's statement snapshot and provide no
primary freshness guarantee. To remove the experiment, drain sessions,
stop the disposable Computes and restore the original installation and
preload settings. Discard the test tenant, extension and private prefix
together. The adapter adds no WAL records or persistent data formats.

## Concurrent replay

`duck_delta` and `duck_reuse` can reuse an image while transactions remain unresolved
or replay moves ahead of a cursor. This requires a previously published
clean image and a complete ring interval. Identity, snapshot and XID
checks are described in the [design](../../docs/rfcs/2026-12-21-ltap-arrow-duckdb.md#reads-during-replay).
A cold reader, an older snapshot than the baseline or lost history during
a busy interval uses a query-private scan. The next clean read can
rebuild. Existing C and full replacement modes still bypass busy reads.

With `duckdb.log_pg_explain=on`, `pending_hit` reuses every group.
`pending_refresh` reads possibly changed groups under the statement
snapshot into temporary Arrow buffers. This costs up to another 72.75 MiB
of value buffers per active reader. The buffers are released after the
DuckDB connection closes, before returning the first row. Keep counting refreshed groups
even with zero new page events. COMMIT and ROLLBACK can resolve a change
without touching its heap page again. Each successful pending read advances
the ring cursor with all accumulated dirty groups. Only a clean publication
in any cached mode can retire these groups. With prolonged write traffic
this can eventually require a full scan on every statement.

The [busy replay regressions](test_ltap_busy.py) exercise pending and
committed changes, mode switches, unrelated writes, growth, delayed first
fetch, error recovery and loss of ring history in the guard suite.

## Backend-local instance reuse

Set `ltap.report_mode=duck_reuse` to reuse the database created by a
previous successful report in the same backend. The caller, authorization
source, thread limit and memory limit must still match. Each statement
binds its own temporary views and parameters. Every Arrow factory, stream
and delivered batch shares a lifetime token. A surviving reference after
the result and connection close causes instance destruction and an error.

The backend can retain one idle database and up to `duckdb.threads - 1`
workers. Retention requires DuckDB buffer manager usage at most 8 MiB
and at most one eighth of the configured memory limit. The process can
use additional memory for worker stacks, allocator arenas, PG buffers
and the Arrow cache. Each idle backend has its own budget. Switching
to another report mode for the next candidate, aborting a transaction
or subtransaction, or disconnecting releases the instance.

With `duckdb.log_pg_explain=on`, the `LTAP instance` notice reports
whether this execution reused a database, whether it kept one, measured
initialization time in nanoseconds (zero on reuse) and retained DuckDB
buffer bytes (zero on eviction). The [reuse regressions](test_ltap_reuse.py)
also exercise `ltap.pause_after_submit`. This superuser-only test setting
waits for a real interrupt after submitting the DuckDB query, with a
ten-second failure deadline. Leave it off during normal operation.
