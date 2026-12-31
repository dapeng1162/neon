# Local storage publication and two readers

Run the [phase four physical suite](../README.md#ltap-phase-four).
The [catalog regressions](test_ltap_catalog.py) use a disposable directory
per test, two Pageservers and one PG17 writer. Keep database files,
including SQLite side files, private to the trusted test processes.
Physical groups contain dead versions and unfiltered data.

## Publication and cleanup

A [Direct registration](ltap-direct.md) owns one format-1
[SQLite catalog](../fixtures/ltap_catalog.py). The worker discovers
the current leaves of two fixed roots from PG. An initial refresh
includes even one-block leaves. Each publication includes both roots,
the pending sets, a complete keyed inventory and the original leases.
Groups are addressed by SHA-256 of their bytes. Identical Arrow batches
can share an object across different tables. Physical Parquet metadata
includes the address and generation.

A writer claims a new epoch. Inside BEGIN IMMEDIATE it checks the epoch
and parent, inserts any new objects, replaces the head and revalidates
the source before commit. WAL mode with FULL synchronization covers
all these writes. An interrupted transaction rolls back. After losing
a response, retry the exact image against the same head and epoch.
Reject a different digest at that cut, a stale epoch or a stale parent.
Readers load a complete manifest and check its digest and every object.
The catalog reads the full inventory on each load. Only page fetch,
conversion and new object writes are incremental.

Record a pin transactionally before reading. The default pin lasts
30 seconds on one host with a stable clock. Expired pins cannot deliver
a result. Collection first expires pins, then deletes unpinned non-head
snapshots and finally objects without surviving references. This includes
objects from a crashed writer only if they committed and are no longer
reachable. SQLite can retain free space. The experiment assumes one
trusted host and filesystem, with no concurrent file replacement.

Stop the writer on missing history, expired source leases, incompatible
format, changed identities or corruption. Keep the old database intact
while readers drain. For a restored timeline, new schema, new process
without the registration, or unrecognized generation, register again,
use a different catalog file and verify a complete refresh. A current
writer cannot attach a parent image to a new branch. No in-place upgrade,
cross-host clock protocol, automatic failover or remote object GC is tested.

## Query contract

The [adapter](../fixtures/ltap_consumers.py) accepts a fixed request for
a grouped join and a duplicate-preserving left join. Both queries request
binary text ordering and use qualified public tables. The PG login role
must be supplied by a trusted caller. A fresh connection executes a
zero-row SELECT under that role and checks both root OIDs. It rejects
superusers and BYPASSRLS. The worker rejects RLS and unsupported layouts.
Each request fences and refreshes before reading. The report runs DuckDB
on Arrow, and a separate spawned interpreter independently opens the
same pinned image for the detail query. Buffer both results until the
source, table identities, role OID, privileges, pin and lease pass a
second check under tree locks. Revocation before that permission check
rejects the entire request.

A system-column query goes to PG as the original role before acceleration.
An interrupt during the report or a DuckDB memory error propagates without
a fallback. Both connections disable spilling and normally use a 32 MiB
DuckDB memory limit. This excludes Arrow, Python allocations, IPC and the
result buffer. The forced interrupt and 1 KiB failure exercise the report.
This explicit adapter does not replace the replica SQL hook or evaluate
arbitrary SQL. The tests measure path hits and equivalence only.
