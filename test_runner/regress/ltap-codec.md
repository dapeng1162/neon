# PG17 physical column groups

Run [phase four](../README.md#ltap-phase-four) with the standard PG17
testing build and the isolated PyArrow dependencies. The physical suite
runs both controls in [test_ltap_codec.py](test_ltap_codec.py) as a
non-root user. They create disposable vanilla clusters preloading the
matching `neon_rmgr`. No server patch or recovery configuration survives
in the normal installation.

## Representation and limits

[The codec](../fixtures/ltap_codec.py) is restricted to little-endian
PG17.5 heaps with 8 KiB blocks, two mandatory attributes in order
(`int4`, UTF8 `text`) and the standard 24-byte heap tuple header. The
caller supplies the validated relation identity. One v1 Parquet object
holds one block. Metadata contains the format, source, block number and
page SHA-256. A trusted outer manifest supplies the complete ordered
inventory and integrity checks. Do not read untrusted objects.

Each normal line pointer yields a row ordered by physical byte offset.
The slot number identifies the physical version, even when its tuple
header points to a HOT successor. The tuple header, signed ID and raw
varlena bytes are separate columns. Bytes preceding each tuple include
the page header, line pointers, free space or alignment padding. Slot
zero stores the trailing bytes, or all bytes for a page without tuples.
No second image of the live tuple payload is stored. The decoder checks
address, schema, digest and a canonical split of the resulting block.
The analytical projection accepts inline short and ordinary uncompressed
varlena only. Compressed bytes and external TOAST references remain
opaque for reconstruction. Visibility is evaluated separately at X.

## Recovery control

Keep the original PGDATA authoritative. After clean shutdown, record the
single-segment main fork identity, size and digest and write the physical
objects. Each offline clone omits that main fork. Reconstruct it from
disk, check every byte before startup and retain the original indexes,
TOAST relations, auxiliary forks, transaction state, control files and
WAL. One clone checks an executed index scan, an update and restart.
Another uses native WAL from the source and stops at a named restore
point between two writes. This exercises PostgreSQL recovery from an
offline base. It does not switch Neon PITR to a different storage format.

Reject missing or reordered blocks, mismatched format, identity or
digest, and unsupported layouts. Discard failed clones and rebuild a new
generation from native storage. Never combine objects across incompatible
versions or replace files in a running server.

## Summary control

Enable PG17 WAL summarization on a separate cluster. Checkpoints before
the insert, during its open transaction and after commit produce adjacent
summary intervals. Require the first summary to contain every inserted
main-fork block observed through RETURNING. The next must contain none,
even though the visible row count changes from zero to 100. Log both
summary file sizes and WAL interval lengths. This establishes the need
to track pending transactions when deriving refresh candidates.
