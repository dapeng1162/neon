# Single-shard physical publication

Follow the [phase three setup](../README.md#ltap-phase-three). Use the
PG17 release build with `testing`, one isolated tenant and synthetic data.
The normal build does not include the [ltap_wal tool](../../safekeeper/src/bin/ltap_wal.rs).
It reads one JSON request from stdin and writes one result on success.
The [coordinator](../fixtures/ltap_incremental.py) starts a fresh process
from `NEON_BIN` for each nonempty interval when `LTAP_WAL` is unset
or empty. To test another build, set `LTAP_WAL` to a path (including
`./ltap_wal`) or an executable name on `PATH`. An unavailable override
fails the scan. Never give the tool a production
replication connection. It assumes an unauthenticated loopback test cluster.

## Registration and advancement

Use one primary on branch `main` and a five-minute Pageserver LSN lease
in the test tenant. The fixed source is a permanent, unpartitioned PG17.5
heap in the default tablespace of a UTF-8 database.

```sql
CREATE TABLE public.items (id integer PRIMARY KEY, value text NOT NULL);
```

1. Call `register` with the group width in heap pages (8, 32 or 128).
   An earlier writer makes the short SHARE NOWAIT acquisition fail.
   Retry registration after that transaction finishes. Preserve the returned
   registration, the destination UUID and a private writer token. A nonce
   identifies a nontransactional marker emitted under the lock. After
   release a second message flushes that marker. Neither message is a
   business row. Subsequent publication needs no primary queries or writes.
2. Bind the serialized registration to the [publisher](ltap-iceberg.md).
   Call `advance` repeatedly. An unchanged cut returns `None`. Resolve
   an interrupted call against the catalog head before starting a new
   batch. A new publisher with the same credentials can recover the
   pending pages and committed files from that head.
3. The candidate cut is the attached Pageserver's complete record position.
   Require stable membership, term history, generation and committed and
   flushed positions at or beyond the cut on **every** configured
   Safekeeper. The online test uses three syncing members. The other
   controls use the normal single-member fixture. Read the lease expiry
   from the attached Pageserver and revalidate before the catalog CAS.
4. Check the exact recovery point on a fresh Static Compute, including
   normalized page and segment headers. Within one read-only repeatable
   read transaction, verify the source identity and scan complete groups
   with half-open CTID ranges. The initial publication reads the whole heap.
   Verification can run additional executed plans and a full comparison
   scan. The online test reopens every measured cut independently after
   timing the ordinary path.

## Failure and recovery boundary

The reader caps each interval at 256 MiB and fails on a timeout, discontinuity,
CRC error, ambiguous transaction epoch, unsupported heap operation, wrong
marker or incomplete end. A Pageserver lease does not retain Safekeeper WAL.
A term change, even on a clean primary restart, requires new registration.
Stop on loss of continuity, changed table identity, schema, lease or source
history. Keep the last verified table available for explicitly stale reads.
Rebuild into a new table UUID and switch only after verifying its contents.
Retain all files, state and metadata while old readers can use them.

This experiment assumes trusted registration, one writer service and a
fixed table. Concurrent external DDL, split or migration, access control
outside the local test catalog, online maintenance and file collection
are unsupported. Bound the full-XID window to less than half the low-word
range and rebuild before it closes. Ordinary readers use PG for visibility
and TOAST. The WAL reader never reconstructs tuple contents.

See the [verification matrix](../../docs/features/ltap-incremental-publish/VERIFICATION.md)
for timing semantics and scope. Stop the test driver and discard only its
private test directory and bucket to remove this experiment.
