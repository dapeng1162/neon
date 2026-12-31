# Reading and refreshing physical groups

Use the [phase four](../README.md#ltap-phase-four) prerequisites and
`./scripts/ltap_phase4.py --suite physical` on an isolated host. The
[direct tests](test_ltap_direct.py) require PG17.5, a testing build with
`ltap_wal`, the optional Python dependencies and loopback trust. The
[worker](../fixtures/ltap_direct.py) is an external storage client in
the test runner. Raw pages include inaccessible and dead versions.
Restrict access to this worker, its files and the test service ports.

## Inputs and read point

The fixture creates two keyless tables, each partitioned by integer ID
at 25000. All four leaves use the same [physical layout](ltap-codec.md).
Registration records database, timeline, relation, owner and file identity,
a fresh nonce, an XID lower bound and a WAL marker under SHARE locks.
The writer releases those locks after registration. Cooperating tree DDL
takes exclusive advisory locks using the [source convention](../fixtures/ltap_scale_source.py)
in root order. Refresh takes shared advisory locks and ACCESS SHARE
on both trees. The primary supplies identities, a synchronous flush fence
and a later allocated XID upper bound. A regular refresh never scans user
rows on the primary or starts a compute.

Both Pageservers must reach the fence. A single-owner backup experiment
opts into an unsharded tenant instead and checks its unique attached
generation with the incremental reader. All pages then use shard zero.
The lower complete record position X must be durable on every configured
Safekeeper. Check timeline, membership, generation, GC horizon and the
original lease deadline across all owners. Acquire leases for the parent
and X. A lease protects Pageserver history only. Missing or excessive WAL,
file changes, expired history or leases require stopping the old generation
and fully verifying a new registration and catalog.

On writer takeover, resume accepts only a trusted catalog's exact canonical
registration. Recompute the live system, tenant, timeline, partition
inventory and history. Reuse the original start, XID lower bound and
marker only after the marker is durable and ingested.
No second registration message is emitted. The test covers VACUUM
shrinking a heap to zero and growing it back to the old size before refresh.

## Checking the registration

Each identity check reads both partition trees and their catalog
attributes in one statement under the tree locks. PostgreSQL estimates
1,000 rows per tree. The lateral subqueries keep the class and attribute
lookups parameterized by relation OID. The worker checks the source
settings, heap properties, exact column layout, partition key and
bounds before returning the original nine fields per relation in root,
level and OID order. An unsupported extra partition invalidates the
entire tree. See the [boundary design](../../docs/rfcs/2026-12-31-ltap-boundaries.md).

Each incremental cold SQLite refresh opens six fresh backends inside
the request, at most three at a time. Four perform independent checks
of the parent, source, resulting image and publication respectively.
The other two handle the fence and backlog. To overlap catalog reads
with other work, the reader prepares three of the validation backends
with a five-second connection timeout in two phases.

1. While the caller checks the parent, a second connection takes the
   same shared advisory and tree locks and runs plain `EXPLAIN` on the
   identity statement. It discards the plan output and rolls back to
   idle. After both operations succeed, the second connection checks
   the source in a fresh transaction and holds the locks through the
   fence, lease acquisition and scan.
2. During the scan two more connections each acquire the same shared
   advisory and tree locks in order, execute the identity `SELECT`,
   discard the rows and roll back to idle. The scanner waits for both
   before releasing its own locks. Each connection then takes fresh
   locks in a new transaction and repeats the query for its own check.

This cold path runs six identity queries and one plain `EXPLAIN`
under seven separate acquisitions of the tree locks. Only the four
validation queries contribute evidence. The two additional queries
warm backend caches and increase catalog traffic. The reader still
scans WAL once for each of the four heaps.

Bootstrap, direct calls and pooled sessions skip this preparation.
An active cold reader cannot open another reader scope or switch to
pooled sessions. An extra validation after the planned connections
are exhausted fails without reconnecting. A failed preparation closes
its connection immediately, releasing any advisory locks acquired
before a conflict. The request closes its remaining connections after
the concurrent work finishes. A failure during the scan can leave a
fence and leases that expire normally.
Retry in a new request against the durable head.

The physical suite's `test_ltap_direct_identity` compares the serialized
registration with the original SQL projection, verifies lock acquisition
per backend in both phases, interrupts preparation and disconnects an
idle backend. It checks that DDL before source validation prevents
fencing and that enabling row security after the scan prevents
publication. Simultaneous scan and warmup failures must preserve
the scan error and leave the published head unchanged.

## Serial source sessions

By default Direct opens fresh source connections. A serial SQLite
writer can reuse idle PostgreSQL backends within a bounded scope.

```python
with worker.sessions() as pooled:
    image, writes = catalog.refresh(pooled, epoch)
    next_image, next_writes = catalog.refresh(pooled, epoch)
```

The scoped reader retains the registration and the original endpoint
for external callers. Only its internal source queries use the private
[session pool](../fixtures/ltap_sessions.py) shared in implementation
with the [resident publisher](ltap-service.md). Each pool belongs to
one process and thread and is keyed by the resolved DSN and autocommit
mode. Nested lock holders borrow separate backends. Each non-autocommit
borrow ends with a rollback and only idle connections return to the pool.
Each refresh still checks the live identity, placement, history and
leases, including the final source validation before publication.

A failed source check, disconnect or failed `catalog.refresh` closes
the pool even if the caller catches the error. Exiting the scope also
invalidates the scoped reader. Verify the durable head before retrying
in a new scope on the original worker. On process restart, resume from
the trusted registration as described above. Rebuild the registration
on incompatible changes. Use the unscoped worker to revert to fresh
connections. Neither mode changes the catalog format.

The [session regression](test_ltap_direct.py) runs with the physical
suite and checks PID reuse, idle state, lock release, fencing, backend
termination, resume and live DDL rejection.

## Selecting and converting pages

* The [summary control](ltap-codec.md#summary-control) records physical
  block coverage but has no pending-XID map. The testing HTTP getpage
  oracle enumerates every block at X and compares bytes with reconstructed
  Parquet. Layer visits and reconstruction records depend on the images
  available. Neither can prove that visibility stayed unchanged.
* The resident publisher uses a single physical WAL stream and decoder
  for all four leaves. The original reader scans once per leaf as a control.
  Combine each modified set with that leaf's previous pending set before
  resolving transactions across the registry.
  A commit or abort with no new block reference still replaces pending
  groups. Bootstrap reads every block. Check file size, growth coverage
  and every candidate against Nblocks.
* [Pagestream v3](../fixtures/ltap_pagestream.py) reads relation size and
  CLOG on shard zero, then pipelines up to 32 GetPage requests per owner
  with stripe size one. Both LSN fields equal X. Check each echoed request
  and response length. Client batch width is independent of server batching.
* Convert blocks in up to four worker threads. Verify exact reconstruction
  and project the reconstructed tuples through the [CLOG rules](ltap-mvcc.md)
  into Arrow. Reject MultiXact updates, ambiguous XIDs and unsupported
  tuple layouts. This assumes newly created tables in a recent XID window.
  Only visible rows enter the Arrow cache. Keep duplicate rows and emit
  an empty batch if the last visible version disappears.
* Reuse untouched objects. Publish the complete two-table image with
  its pending map through the [local catalog](../fixtures/ltap_catalog.py)
  or the [resident publisher](../fixtures/ltap_service.py).
  Internal images are trusted only after catalog integrity and source
  checks. Never expose them directly as a permission-checked query API.

## Reading the measurements

Each refresh logs scan count, aggregate WAL bytes and records,
bytes beyond the first scan, unique modified blocks, pages fetched,
owners, maximum batch width, distinct conversion threads, CLOG segments,
conversion time and remaining flush distance in bytes after conversion.
Object and byte counts include generated Parquet and Arrow before catalog
deduplication. Divide generated bytes by `8192 * pages` for a comparison
to the physical replacement volume when pages is positive. Count actual
new catalog objects separately. The LSM control logs full-enumeration
requests, layers and reconstruction records. Static PG checks the complete
row bags at exactly X, including a transfer committed between the two
root reads. Keep these controls outside worker cost measurements.

## Scanner compatibility

Build the testing binary with
`cargo build --release -p safekeeper --features testing --bin ltap_wal`.
Point `LTAP_WAL` at the updated binary before enabling the publisher.
The original stdin JSON object and stdout response remain valid. With
`--batch`, stdin is an array of one to four such requests. Only filenodes
and pending maps may differ. Reject duplicate heaps, invalid intervals,
incompatible registrations and malformed pending state before streaming.
Any decoding or file lifetime error invalidates the entire batch. Stdout
maps decimal filenodes to responses. The record and WAL byte counts in
each response describe the same stream and count once per batch.

Each batch response also reports `prev_lsn`, the preceding record end
at the selected cut. A one-record interval uses the supplied start,
before skipping any page header. The publisher requires identical,
eight-byte aligned values in the half-open interval from start to cut
and saves the result in the image statistics for historical recovery.
Single requests retain the original response fields. No change to native
WAL or the stored pending maps is required.

The [batch regression](test_ltap_batch.py) counts actual stream starts
in the Safekeeper log and compares all shared response fields with
four single requests on each identical interval. It also compares the
visible rows with PG while writes are held, committed and rolled back.
Run it with `./scripts/ltap_phase4.py --suite service` in the phase four
service environment. For a scanner-only check, use
`LTAP_PHASE4=1 ./scripts/pytest -n 0 --reruns 0 test_runner/regress/test_ltap_batch.py`
with the matching PG17 testing environment.
