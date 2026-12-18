# Two independent LTAP prototypes on standard Neon

Created on 2026-12-18. Revision 1 for design review.

## Summary

Build two opt-in, reproducible experiments. Use a PG17 replica with an
external extension for interactive SQL. Use Python to replace a complete
Iceberg V2 table from a PG snapshot and DuckDB to query it over REST and
S3. Each works with the other disabled.

## Motivation

The [baseline](2026-12-18-ltap-baseline.md) measures standard Neon.
Its paired native scans cannot establish which engine ran a query.
Its PG visibility probe cannot measure catalog and external reader delays.
Before selecting an engine or building increments we need observable
executions, an independent reader and failure controls.

## Scope and alternatives

Keep the standard PG build and Neon services unchanged. Do not modify
XIDs, heap, WAL, ABI or the Compute image. Use disposable, single-shard
timelines and synthetic data. A separate DuckDB client issuing a second
PG query could change snapshots. A patched executor would add upgrade
and recovery obligations before demonstrating a need. Test the existing
pg_duckdb plugin against the actual PG build first.

A local file list lacks atomic table history. Choose Iceberg V2 for
interoperability with the selected clients. V3 features and row deletes
are unnecessary for whole-file replacement. Python exposes the PG cursor,
Arrow writer and Apache Iceberg client in the existing test environment.
Use a standard REST client with an HTTP test server backed by PyIceberg's
SQL catalog and SQLite, plus a separate S3 service. Limit the test adapter
to the standard requests needed by the clients and make the publication
path independent of the server implementation. This tests the protocol
and data path. Real cloud storage, catalog HA, authentication and other
catalog vendors require separate qualification.

## Interactive SQL

Install a checksummed PG17 pg_duckdb v1.2.3 release in a private prefix.
Register the extension on the source and let the DDL replay. Preload where
required, retain Neon libraries, disable external access and use synthetic
roles. Use dedicated read-only connections. Check endpoint, history,
recovery and read-only status. Select native PG, PG with LFC and PG with
LFC plus forced DuckDB in separate replica configurations. Check actual
cache settings and use plan evidence for the executed query. The planner
can silently choose PG. Require DuckDBScan for acceleration, count native
fallback separately, and propagate execution and cancellation errors.

Keep replica-local RC. Compare to native PG in the same backend under a
held read-only snapshot as a differential control. Separately exercise
ordinary RC statements and a cursor opened *before* a commit and first
read after confirmed replay. Check old and new rows independently and a
subsequent RC statement in the same transaction. No standby snapshot
transfer. Verify access denial, allowed reads, cancellation and continued
usability. Measure replay catch-up separately from query latency.
Do not offer a general router or arbitrary extensions to untrusted users.

## Full table publication

Use the [online envelope](2026-12-18-ltap-baseline.md#external-reads).
Require one registered table generation and a serial writer updating a
contiguous progress row in every business transaction. No DDL, other
writers, branches, catalog rollback, maintenance or GC. Bind source identity,
table generation and schema to the destination. Fail on mismatch.
Load the destination head **before** taking the source read-only repeatable
read snapshot. Read progress, schema and data together. Stream bounded
cursor batches into immutable, uniquely named Parquet in S3, preserving
Iceberg field IDs and business columns only. Publish one overwrite with
old files removed, new data and source identity and progress in its summary.
Do not expose a delete-only intermediate version. Validate UUID and base
snapshot at commit, including an empty base. Disable automatic rebasing.
Never rely on a later WAL sample or an in-memory success flag.

On conflict or unknown outcome reload the head and repeat from a fresh
source snapshot. Matching progress is idempotent. Refuse regressing or
unknown history. Preserve old and abandoned objects. Rebuild to a new
table when continuity cannot be established. A reader loads one REST
metadata location per transaction, pins that immutable version across
self-joins and repeated queries and scans Iceberg on S3 in standalone
DuckDB. Each new transaction reloads. Measure through query completion,
track outstanding and late samples even on failure, and separate bootstrap
and outages. During outage allow only explicit stale reads. No production
freshness service, durable scheduler, capacity or recovery SLO is implied.

## Deployment, rollback and completion

Use isolated test dependencies and local endpoints. Stop the clients and
discard the disposable environment to roll back. Never delete retained
objects under active readers. Enabling either prototype must be deliberate.
See the [SQL](../features/ltap-rc-prototype/VERIFICATION.md) and
[publication](../features/ltap-open-table-prototype/VERIFICATION.md)
matrices for mandatory failures, measurements, CI and review. Revisit
the design on extension incompatibility, snapshot drift, unsafe retries,
protocol mismatch or a missed service bound.

## Revision 2 — build the extension against the pinned PG17 headers

The upstream v1.2.3 PG17 Linux binary could not start this PG17.5 Compute.
It imports palloc0_mul and ExecCheckOneRelPerms. The former is absent
and the latter is static in this version of execMain.c. A PG major version
match alone is insufficient. Do not interpose missing server symbols,
modify PG, or downgrade to an unreviewed extension.

Build the same plugin with the private installation's PGXS and its pinned
DuckDB v2.0.1 headers and library. Use checked upstream artifacts. If
the release library lacks necessary C++ exports build it from the same
source. Adapt the two view and foreign-table permission checks in the
extension to call ExecCheckPermissions with the complete query range
table and permission list and report the denial. This calls the existing
per-relation checks and any installed permission hook. Additional refusals
are preferable to weakening the checks. Keep arbitrary views and foreign
tables outside the prototype. Test denial on a view in addition to the
ordinary table. Drop the adaptation once the pinned server exposes the
required API. Require a fresh plugin build and all A and P checks.
