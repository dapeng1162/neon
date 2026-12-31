# A resident physical publisher and explicit replica SQL

Created on 2026-12-30

## Summary and motivation

Extend the [physical experiment](2026-12-30-ltap-storage.md). Four independent
WAL scans duplicate IO and decoding. SQLite pins are local, native PG clones
never exercise Neon import and the Python adapter has no replica statement.
Keep the normal PG, Pageserver and Safekeeper protocols unchanged.

## Proposed implementation

* Accept a bounded batch in the testing scanner alongside the legacy single
  request. Check common identity, anchors, interval and marker, distinct
  filenodes and separate pending maps. Stream and decode once. Dispatch
  borrowed records to all registered leaves. Reject the entire batch on any
  error. Keep the legacy reader as a differential control.
* A supervised, resident storage worker owns a Direct registration and
  writer epoch and serializes incremental publication on demand or on a timer.
  Fence every operation on a network PG catalog separate from TP. Persist
  one registration per namespace, epoch, head, manifests and server-clock
  reader leases. Use a locked singleton row for all transitions. Upload to
  private persistent S3 under never reused UUID keys before committing the
  manifest, checking lengths and SHA-256 on reads. Reuse unchanged live
  objects. On error leave the old head authoritative and reload it before
  retry. Require explicit epoch acquisition on takeover. Serialize GC with
  writers, commit removal of unpinned old manifests before deleting unreferenced
  objects, including orphans from failed uploads. Retry partial sweeps.
  Check pins again after IO and before delivery. Require stable catalog time.
* For native Neon import use a single owner and the same PG17 physical
  groups. Retain a fullbackup at X with the four registered heap main files
  removed, a trusted inventory with digests, and all native dependencies.
  Reconstruct exclusively from Parquet, reject missing, duplicate or
  mismatched data before importing into a fresh tenant and timeline.
  Keep source and native recovery intact.
* Use an explicit SECURITY INVOKER SQL function on an isolated streaming
  replica. Under recursive primary SHARE NOWAIT locks fence a fresh image,
  wait for replay past X, bind the real role and a new read-only RR snapshot
  and lock both relations on the replica. Release primary locks once the
  snapshot is established. Fail on unsupported roles, RLS, identity, lag,
  or privilege change. An authenticated local one-shot rendezvous binds
  the backend and statement to a pinned image. Run the fixed grouped report
  on Arrow and DuckDB. AP-2 reads that same pin independently. Check the
  live primary ACL and pin before delivery. Bound input, Arrow, result and
  IPC bytes before materialization or transmission, cap DuckDB and child
  address space, abort on cancellation or timeout and reap workers.
  No arbitrary SQL or transparent planner substitution.

## Reliability, security and alternatives

Restrict service, credentials, binary installation and raw pages to isolated
trusted processes. Use loopback and private tunnels between hosts. Re-register
and rebuild on unsupported DDL, timeline change, lease or history loss.
Use a fresh namespace for a different format or generation. Roll back by
stopping the service and reverting to native reads. A second local catalog
cannot fence remote writers. Listing S3 alone cannot atomically change head
and leases. Replay position alone cannot identify the statement snapshot.
The lock barrier can delay writes and must be included in cold measurements.
A PG patch or an invasive Pageserver storage migration would expand the
recovery and upgrade surface without addressing these gaps.

## Definition of done

See the [verification matrix](../features/ltap-storage/VERIFICATION.md#resident-service).
