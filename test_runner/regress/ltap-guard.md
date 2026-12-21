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

The guard suite runs [three regressions](test_ltap_guard.py) and one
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

## Evidence and cleanup

Check the `DuckDBScan` provider in a separate EXPLAIN, the binding notice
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
Keep these controls disabled while measuring throughput.

Results describe the replica's statement snapshot and provide no
primary freshness guarantee. To remove the experiment, drain sessions,
stop the disposable Computes and restore the original installation and
preload settings. Discard the test tenant, extension and private prefix
together. The adapter adds no WAL records or persistent data formats.
