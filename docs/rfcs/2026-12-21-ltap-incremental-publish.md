# Recoverable single-cut Iceberg publication

Created on 2026-12-21. Phase three, design revision 2 for controlled experiments.

## Summary and motivation

The [whole-table experiment](2026-12-18-ltap-prototypes.md#full-table-publication)
requires cooperative writers. Test physical changes without a source
progress row. Retain standard Neon PG17, a single shard, one controlled
publisher for a fixed permanent heap with integer primary key and non-null
text, Iceberg V2 and the [online envelope and outage rules](2026-12-18-ltap-baseline.md#external-reads).
Qualify the native REST reader separately from the client-pinned control.

## Source history and handoff

A privileged, isolated Rust reader consumes the normal committed physical
stream from Safekeeper without a term or Pageserver feedback. Verify source
system, tenant, timeline, membership, term history and shard generation.
Require same-history quorum persistence, continuous bytes, valid record
boundaries and CRC through T. Respect segment switches and page headers.
Check last_record_lsn on every relevant shard, acquire and renew the point
lease and verify the exact normalized redo on a fresh Static Compute.
Neither the HTTP commit position nor disk_consistent_lsn alone proves
durability or interval coverage. Lease protection does not retain WAL.

Static recovery assumes shutdown for ordinary transactions. Its snapshot
cannot reconstruct the writer's pending transactions. Before the initial
cut, start at a trusted earlier WAL boundary. Take a short primary SHARE
NOWAIT lock, verify the table and emit a unique nontransactional WAL
message M bound to the registration. Release before waiting for replication
or scanning. Use bounded retries on contention. Require the exact marker
in the committed stream. Build pending state from (M,T0] and export at T0.
An ordinary full scan followed by sampling a WAL position can miss commits.

## Transition and publication

For each contiguous (previous,T] read all changed main-fork blocks and all
previous pending blocks. Include both sides of updates and Neon records.
Track multiple XIDs per block and multiple blocks per XID. Use a trusted
full-XID anchor and prove bounded epoch assignments. Resolve only terminal
commit or abort including subtransactions and actual prepared XIDs. Keep
PREPARE pending. Revisit a resolving page even on a commit-only interval.
Stop on ambiguity, missing WAL, unsupported records, truncate, rewrite,
changed source generation, schema, defaults or identity. Never reconnect
across an unproved history.

Read complete affected page groups by CTID ranges in one read-only RR
snapshot at T. PostgreSQL supplies MVCC, catalogs and TOAST. Write only
business fields with field IDs. Persist immutable state version 1 with
registration, identity, schema, T, pending, page-group files, writer epoch,
parent snapshot, batch ID and integrity checks. Upload first. Reference the
state and digest from a single overwrite snapshot with table UUID and
expected main ref requirements, no automatic rebase. Force a new snapshot
even for pending-only progress by rewriting a group or a zero-row file.
Verify the parent chain and exact live manifest mapping before accepting
progress. The catalog head owns recovery. Reload after unknown outcome,
recognize a committed batch and discard stale candidates.

One controlled commit service fences old writers. Drain or resolve in-flight
CAS before epoch changes. Reject stale authorization even on a refreshed
head. Stop on unverifiable identity or continuity and rebuild to a new
destination UUID. Old readers and abandoned objects remain protected.
No maintenance, expiration or GC. Roll back by stopping the publisher
and retaining the last complete version for explicitly stale reads.

## Alternatives and definition of done

Compare full replacement, this approach, two-cut key diffs and logical
decoding with exported slot snapshot, consistent point and feedback only
after publication. Measure actual WAL, reads, rewrites, TP interference,
recovery and completed external queries before selecting an engine.
Reconsider a persistent historical reader only if startup is limiting.
Require the [matrix](../features/ltap-incremental-publish/VERIFICATION.md).
