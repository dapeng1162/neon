# Qualifying LTAP under load and during recovery

Created on 2026-12-23

## Summary

Revision 2 proposes a qualification suite for standard Neon PG17.5 and two
opt-in analytical paths. Keep local READ COMMITTED on the deferred replica.
Test the selected physical publisher (Y) in the joint stream. Use separate,
cooperatively managed full copies for sources outside Y's contract.
No default setting, ABI, SQL visibility rule or WAL format changes.

## Motivation

The [physical protocol](../features/ltap-incremental-publish/PLAN.md)
requires a stable unsharded heap, verified WAL intervals, an unbroken
snapshot ancestry and durable pending page state. A partition root has
no heap. CTIDs can collide across leaves and a single Pageserver position
does not describe a sharded read. Expiring ancestors would remove evidence
needed to reject an old writer. The [previous joint stream](../../test_runner/performance/ltap-coexist.md)
used eight pages and 128 rows, while the selected candidate uses 32 and
1024. Neither the earlier timings nor the C1 low-XID failure qualify a
new workload.

## Proposed implementation

### Read replica

Exercise the standalone provider and its volatile shared image on a
dedicated replica. Count actual slots, inspect the executed path and
compare authorized reports against native PG within the statement.
Saturation permits only the existing native fallback. After execution
starts propagate resource errors, cancellation and recovery conflicts.
Verify slot release and a subsequent healthy report. Separate the fixed
shared reservation and per-engine working memory (no spill) from a PG
temporary file limit on a native plan. Neither bounds process RSS.

Freeze replay before a writer commit, require the old local result,
resume and wait for an explicit later record before expecting new rows.
Force an access-exclusive DDL conflict with a blocked reader. After a
replica restart require a new, cold image. Stop the sole primary, wait
for the WAL receiver to leave and start a distinct writer on the same
timeline. Prove replay of acknowledged rows either side of replacement.
Never authorize a second concurrent writer or infer freshness across
histories. Test Y's stop and rebuild on changed history separately.

### Expanded tables

Use a distinct registration and REST catalog per table generation in a
disposable tenant. A controlled writer updates a per-table counter in the
same transaction as every data or schema change. No direct writes outside
this contract. One publisher reads the head before export, then reads the
counter and all rows under one read-only PG repeatable-read snapshot.
Pin the source tenant, timeline, database, relation and progress identity,
schema, permanent heap leaves, bounds and placement. Take a cooperative session lock before starting the snapshot on every
registration, export and tree DDL path. Verify shard generations before
and after export. ACCESS SHARE alone permits partition attachment. Check the actual two-shard topology and
activity, reject unsupported identities, RLS, layouts and types. Never
derive progress from a later flush LSN. Stream bounded batches to uniquely
named, business-only Parquet. Cap each image at 120,000 rows and 64 MiB of integer and UTF-8 values.
Reject over-budget input before publication.

Start with non-null integer id and text value, including identical rows
and nonunique ids, and a two-leaf range root. Support adding a non-null
integer with a constant default by rebuilding to a fresh registered UUID
and explicit Iceberg field IDs. Verify old and newly inserted rows.
Reject unrecognized changes and keep the old head for stale reads. Switch
managed readers only after independent verification. Use one Iceberg V2
overwrite with UUID and parent requirements, no rebase, with identity,
schema and progress bound to the replacement. On ambiguous response reload
the catalog. Identify an exact success by UUID, parent, unique attempt,
version and live file set, even for compaction. An old head following a
timeout does not rule out a delayed commit. Block retry and collection
unless the outcome is definitive.
Verify ordered bags and bounded self-joins in a separate DuckDB process
using REST and S3. Keep another table readable and advancing through an
actual catalog failure. Time each acknowledged transaction through a fresh
verified query, including queueing, outage, retry and rebuild. Keep missing
samples, outage intervals, percentiles and every breach. Time initial
load separately before admitting writes.

### Maintenance

Limit destructive maintenance to fresh, exclusively owned test tables.
One non-adoptable local owner per UUID admits every read before catalog resolution
through reader exit, and serializes writers from head load through CAS
resolution. Long reads coexist with writes. Compact by a complete atomic
rewrite at unchanged progress with full bag checks. No independent
maintenance client. Refuse expiry or collection while readers, writers,
unresolved commits or maintenance are present. Hold exclusive admission
through deletion. Fail closed on lost ownership, process loss or uncertain
inventory. Do not infer a reader's exit from elapsed time.

Validate the UUID, current snapshot, references and ownership. Expire
only noncurrent snapshots via the catalog. Reload before collecting.
Walk retained manifests including zero-row files. Delete only positively
owned, staged or superseded data files outside the live set, never
metadata, foreign objects, unknown files, another UUID or Y's history.
Exercise retry after interruption and require both retained reads and
actual removal after drain. On ambiguity preserve files. No autonomous
background GC. On rollback drain, stop admitting new work, keep the last
verified generation and discard only the isolated test deployment.

### Joint measurements

Extend the C4 replay protocol with a separately selected campaign and
revision checks. Keep existing profiles intact. Use independent pure TP
arms at project and stage revisions, replica only, Y only and both.
Inspect actual Parquet row group boundaries and page groups, all
external snapshots, replica counters and three-way overlap. Use fresh
tenants, serial rotated blocks and the [predeclared gates](../features/ltap-qualification/VERIFICATION.md).
Verify benefit versus native independently. Failed, missing or smoke
runs cannot confer production qualification.

## Alternatives and impact

Extending WAL tracking across partitions and shards avoids full reads
but would require proving coverage across changing relations and shard
generations. Full copies trade throughput and primary read load for PG's
existing snapshot semantics. Revisit when measured size or interference
exceeds the budget. Distributed pins and a persisted maintenance lease
would allow other engines, online GC and owner failover. The local owner
can prove exclusion only for cooperating fixture processes. Unmanaged
access requires retaining all files. A static retention delay cannot
protect a stalled reader. Revisit before multi-writer, remote storage
or production deployment. Keep the existing history checks on Y.

## Definition of done

Require the [verification matrix](../features/ltap-qualification/VERIFICATION.md)
and independent integrated review. Report failures and unsupported
combinations by engine, topology, size, durability and recovery mode.
Loopback services, fsync-off timings, the known sustained low-XID failure
and a controlled writer transition cannot establish production safety.
