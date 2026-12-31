# Direct PG17 page reads and reversible column groups

Created on 2026-12-30. Proposal v1 for isolated integration tests.

## Summary and motivation

Test whether a storage worker can incrementally maintain a common physical
and analytical image without launching a new compute for each refresh.
The existing visible-only export loses dead tuples and line pointers.
A Static PG reader remains an independent differential oracle.
The normal PG, Neon and Iceberg paths stay authoritative and unchanged.

## Components and proposed implementation

* Use the existing test-only two-PS topology, stripe one, PG17.5 little
  endian, trust on loopback only. Discover the two known range-partitioned
  roots items and peer (int4, UTF8 text, both mandatory) and leaf identities
  from a trusted primary. Lock the trees against DDL during registration
  and refresh under the cooperating DDL convention. Reject unsupported
  shape, RLS, missing partitions, changed OIDs, filenodes or source.
  Register all leaves under SHARE and a common WAL marker. Fence through a
  later synchronous flush, wait for all shards, take the minimum complete
  record X covered by all SK members, check placement, term and GC horizon,
  lease X and parent on every shard and check original expiry at delivery.
  Use a later allocated full XID as exclusive upper bound for fresh heaps.
* Run ltap_wal for each leaf, reading a contiguous interval. Revisit old
  pending even for a commit-only interval. Refuse truncation, removal,
  history loss, ambiguous XIDs and cuts older than the parent. Fetch
  Nblocks and CLOG from shard zero, pipeline GetPage by owner on
  pagestream v3 at (X,X), validate replies and length, and replace whole
  changed blocks including empties. Decode fresh heap line pointers and
  visibility in a bounded worker pool. Reject unsupported tuple layouts,
  external or compressed values and MultiXact updates on the fast path.
  Preserve duplicates and merge unchanged groups with selected versions.
  No SQL heap extraction or Static launch in this path.
* Store immutable Parquet groups and a complete manifest (source, format,
  cut, inventory, pending) under a local transactional catalog. SQLite
  transactions can include the object bytes for atomicity. Fence writers
  by epoch and parent, validate source before commit, allow exact retries,
  use durable reader pins with expiry and collect only unreachable groups
  after expiring snapshots. Keep generation boundaries on branch, PITR,
  DDL and lost history. Require new registration and rebuild. Preserve
  previous snapshots for already authorized, leased readers.
* Split PG pages into page and line metadata, headers, physical attributes
  and residual bytes, without another copy of the heap payload. Keep
  overflow as opaque bytes including TOAST references. Bind v1 to the
  original cluster, file, block order, layout and digest. Exercise the
  same codec separately on a cleanly stopped PG17 database. Omit the
  selected main fork from offline clones and reconstruct it before startup.
  Retain native TOAST, indexes, other forks, control, transaction files
  and WAL. Verify every byte before SQL and named point replay, even if
  full page images could later mask errors. No live file replacement,
  cross-version migration or switch of the production recovery source.
* Both an explicit slow-report adapter and independent analysis consume
  the same pinned image through Arrow and DuckDB. Use fixed SQL only,
  gate both on actual PG SELECT permission as the requesting role and
  recheck permissions and identity before returning buffered results.
  Unsupported queries use native PG under that role before execution.
  Fail closed on cancellation, access loss, expired pins or engine errors.
  Keep the existing replica hook untouched since a different snapshot
  cannot safely replace its local statement snapshot.

## Alternatives, reliability and cost

PG WAL summaries cover block references and file limits by interval but
lack pending XIDs. Layer ranges and per-page reconstruction history can
overselect or lose older records after image creation. Compare them with
the contiguous WAL scanner and measure repeated bytes. Native full copies
avoid decoding but read the whole heap. Per-leaf WAL scans deliberately
trade redundant reads for reuse of tested pending and error handling.
A local transactional store bounds crash testing to a single host. It
does not model a distributed catalog, object store or uncontrolled DDL.
Preserve ordinary reads and recovery on rollback, discard private images
only after draining readers. Reject unknown versions and rebuild.

## Definition of done

See the [acceptance matrix](../features/ltap-storage/VERIFICATION.md).
Separate experiments from server deployment and any performance claim.
