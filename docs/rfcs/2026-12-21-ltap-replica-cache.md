# Reducing guarded joins and reusing replica pages

Created on 2026-12-21. Design 2 for the private PG17.5 guard.

## Summary and motivation

The [scan study](../features/ltap-scan-ablation/VERIFICATION.md) found
a 32-fold join expansion and repeated scans of a 177 MiB heap. Execute the
same [bounded report](../../test_runner/regress/ltap-guard.md) under its
actual PostgreSQL statement snapshot. Measure algebra, Arrow reuse and
page replacement independently. Keep the original guard as the default.
This experiment supplies no primary freshness or general SQL contract.

## Components and execution

Keep the private pg_duckdb hooks and the existing admission, native root,
ACL, replica identity, RC, timeout and slot checks. A new CustomScan is
selected only for the existing validated integer shape. The executor checks
the role and snapshot at each fetch. EXPLAIN without execution reads no
rows. The first fetch computes a portal-owned sorted result from both
tables under es_snapshot. No live portal keeps pointers into a cache.
Errors propagate, including cancellation, budget failures and partial
output failures. No retry via another statement.

Use an opt-in session mode with a paired join control, preaggregation,
preaggregation with whole-image Arrow replacement and preaggregation with
page replacement. Scan weights every time. Index each weight bucket once,
keeping its positive weight sum and a mask of the distinct weights. For the
control add the matching products one by one. For preaggregation accumulate
matching facts per bucket and multiply by the weight sum once per output.
Track matches separately from amounts. The validated keys and bounds imply
at most 4194304 * 96 * 528 per result. Handle signed keys, NULL thresholds
and zero totals exactly. Cap group memory and fail explicitly on exhaustion.

Only cache the two referenced non-null fact columns. Use Arrow C Data
Interface int32 arrays in physical groups of 128 heap blocks. Scan the
column buffers in batches, independent of filters and parameters. Use
PostgreSQL heap scans with explicit limits or TID ranges and no synchronized
start on partial reads. Bound the number of groups and bytes. On oversized
heaps bypass the cache and use the streaming preaggregate. Use a single
backend-owned image keyed by database, user, relation OID and physical
locator. The registered tenant and timeline are immutable here. Recheck
the shape and permissions on each admission. Invalidate on relcache or
identity changes, shrink, missing history and uncertain visibility. Include
growth and the old partial tail. Invalidate before mutation, publish only
complete groups after successful processing, reset unfinished allocations
on error or next use. No cache survives backend exit.

## Page provenance and visibility

Enable tracking only by explicit replica startup configuration. Chain PG17's
redo_read_buffer_filter ahead of Neon's filter and preserve its return
value. PG17 heap insert, multi-insert, delete and both sides of update,
including initialization of new heap pages, call XLogReadBufferForRedoExtended
before Neon's buffer shortcut. Record main-fork locator and block for each
replayed page in a bounded shared ring. No new primary hooks, WAL, durable
metadata or change to redo decisions. Use short synchronized copies,
detect overrun and avoid holding any ring lock while reading PG pages or
transaction state. Neon installs its own filter at smgr initialization, calling the preloaded
LTAP filter first. The dedicated preload order is neon,pg_duckdb.
Require matching standby capacity settings and
neon.running_xacts_overflow_policy=wait. Other policies can omit outstanding
transactions during CLOG reconstruction. Stream without caching under
those policies or if page tracking is off.
Fail closed if tracking is unavailable. Re-evaluate on hook or PG changes.

A page reference can precede commit by many statements. To retire a prefix
capture its head H **before** reading ReadNextFullTransactionId. PG17
ApplyWalRecord advances nextXid past the record XID before redo. Only
publish a reusable generation when the registered recovery MVCC snapshot
has xmin = xmax = that next XID, with no overflow or outstanding XIDs.
Every change before H has then resolved for that statement. Later changes
are still covered from H. Also use a full-XID fence to prevent wrap or an
older cursor from reusing a newer image. Only consume or publish a cache under this same clean condition.
Stream on uncertainty without retiring events. Do not use LSN equality, a caller's key list, or snapshot text as
proof of visibility. On a clean snapshot drain events from the previous H
through the captured head. Overrun forces a full rebuild. Even a false
positive rereads the complete affected group with PG visibility. Occupied
snapshots can reduce the hit rate in exchange for a simple correctness
boundary.

## Alternatives, operations and completion

A writer-side trigger can track old and new CTIDs but adds primary writes
and trigger lifecycle dependencies. The existing physical publisher needs
a static cut and retained WAL. Heap page LSN alone misses commit-only
visibility changes. Reusing the driver's Arrow image would lose the
statement snapshot. Keep these alternatives out of the replica path.
Rolling back requires disabling the modes, draining sessions and restoring
the old private prefix and preload settings. No migration is needed.
Require the [matrix](../features/ltap-replica-cache/VERIFICATION.md)
including controls and independent review before claiming scoped success.
