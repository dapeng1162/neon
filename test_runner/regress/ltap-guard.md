# Guarded reports on a Neon read replica

This disposable experiment implements the [guarded SQL design](../../docs/rfcs/2026-12-21-ltap-query-acceleration.md)
for one report family. It requires a Linux testing host, the pinned Neon
PG17.5 release build and a dedicated pg_duckdb installation. Use trusted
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
parallel build jobs. Installing without `--guard` retains the phase-two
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
the extension on the primary. Only register the replica for guarded SQL by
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

For the two cached modes add these settings **at replica startup**, keeping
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
SET ltap.report_mode = 'delta';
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
blocks use streaming preaggregation (bypass). Expect bypasses on busy
replicas and after startup until the transaction horizon catches up.

Each backend owns at most one image. The [Arrow C Data buffers](../../scripts/ltap_batch.cpp)
hold signed int32 buckets and amounts in groups of 128 heap blocks.
The two value buffers together reserve at most 72.75 MiB per backend,
plus descriptors and allocator overhead. They can remain allocated between
statements even if the report mode changes. Slots cap simultaneous scans,
not the number of idle backends holding images. Each report supports
524288 distinct weight buckets, with a separate hash table and sorted
output in the portal. A larger weight set raises SQLSTATE 54000.
These allocations are independent of DuckDB's memory settings.
Closing the connection frees its image. Drain all sessions and restart
without tracking to reclaim the ring. Rollback requires no data migration.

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
