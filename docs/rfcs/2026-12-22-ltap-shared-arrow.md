# A bounded cross-session Arrow cache on the read replica

Created on 2026-12-22

## Summary

Share one immutable baseline of the two supported int32 fact columns
in a fixed postmaster allocation. Preserve PG17 MVCC, authorization,
page provenance and all default behavior of the
[DuckDB provider](2026-12-21-ltap-arrow-duckdb.md).
No durable metadata, new WAL, result cache or kernel patch.

## Motivation

A per-backend cache stays resident after a statement. A limit on
concurrently executing reports cannot bound all those idle images.
A tenant-wide cache needs an owner independent of any client and
proof that a different session can reuse the data.

## Proposed implementation

Expose a startup-only group limit on the private replica provider.
Zero selects today's implementation. Reject invalid limits and
incompatible startup settings. A group covers 128 heap blocks and
stores at most 128 times MaxHeapTuplesPerPage pairs. At 8192 bytes
per page the payload limit is 297984 bytes per group. Store initialized
lengths and bytes, never process-local addresses, callbacks, portals
or DuckDB objects. Expose the reserved size through PG shared memory
accounting and report build, hit, replacement and bypass evidence.
Use the existing execution slots to bound active readers. Retain no
backend-private image or idle DuckDB instance in this mode. Active
copies, DuckDB work memory and PG result buffers are separate costs.
Limit scratch by the group budget per executing slot. Oversized input
must bypass cache allocation and use the existing bounded uncached
path or native execution. Apply the checks before handing off data.

One slot has one owner key at a time. Bind it to the verified replica,
database, effective user, role, fact relation, physical locator and
schema generation. Recheck schema, endpoint and permissions on every
admission and fetch. Use exact PG catalog identity or reject reuse on
uncertainty. A reader's local invalidation callback cannot prove another
session saw every earlier invalidation. Re-read weights under the
statement snapshot. A different eligible key evicts by replacing the
whole slot. No retained data from a mismatched key may be consumed.

Use a named LWLock and a monotonic generation. Capture metadata and
generation, then the replay ring head and next full XID in that order.
Use the [existing fence](2026-12-21-ltap-replica-cache.md#page-provenance-and-visibility).
Never revive a newer image under an older portal. Check the full XID
epoch, block bounds, shrink, growth and complete ring interval.
Read fixed-width payloads into preallocated execution-owned buffers
only under the matching generation. A conflict before consuming input
can bypass. Release the lock before heap I/O, PG allocation, interrupt
checks, engine calls or waiting for replay. Keep input valid until
synchronous teardown. Never hold the ring lock with the image lock.

Only a clean frontier may publish a fully initialized replacement.
Prepare data off-lock, then install under exclusive lock if generation
is unchanged. Do not throw errors or allocate in the critical copy.
A lost race discards publication. On uncertainty, overflow or an older
portal rescan under PG visibility or bypass. With outstanding XIDs,
the immutable clean baseline can supply only proven unchanged groups.
Rescan the complete dirty set privately including prior pending groups.
Advancing the shared cursor without changing the clean payload requires
retaining every such group atomically, even when the next WAL interval
is empty. A simpler implementation can decline to advance it. No
pending snapshot may replace a clean payload. Invalidation or generation
exhaustion must not allow ABA reuse. Recreate empty at restart.

## Alternatives and rollback

Uncoordinated private caches scale with idle connections. A larger
multi-key LRU needs per-entry victim selection and lifetime control.
Sharing raw pointers would pin resources across cancellation and
disconnect. A one-entry replacement policy makes conflicts measurable
and bounds retained memory. It can thrash with alternating roles.
Rollback by draining readers and restarting with the limit zero.

## Definition of done

Use the [C3 matrix](../features/ltap-arrow-duckdb/VERIFICATION.md#c3-replica-cache).
Do not equate a fixed cache reservation with a process RSS ceiling.
