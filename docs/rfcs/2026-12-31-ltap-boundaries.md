# Cold identity validation and relocation of a registered converter

Created on 2026-12-31

## Motivation

[Cold validation](../features/ltap-storage/VERIFICATION.md#diagnosis-of-the-three-tp-deadline-failures)
repeatedly parses and plans a large catalog join. A root or child that
no longer matches the registration must still stop publication. The
two-host witness already checks remote object lifetime. Exercise real
takeover by a second converter as a separate test.

## Design

C1 keeps the four independent checks with fresh backends on the cold
SQLite path. Simplify the single statement under the existing locks by
returning raw catalog facts and checking predicates in Python. Resolve
both public roots, enumerate the complete partition trees, retain even
unsupported members for rejection and check every relation and column,
database, system, settings, key and bound as before. Preserve the exact
ordered nine-field identity and all uses of it. No earlier snapshot,
new connection scope, caching of results or moving work outside a tick.
Measure the default comparison unchanged. A missed deadline, weaker
rejection or changed registration requires reconsideration.

C2 adds an isolated test on top of the existing v2 catalog and worker.
Keep the source, original catalog and object store on one host. Use a
second host with matching code and its native scanner. Export only the
loopback test ports and IDs, fixed main mapping and registration digest
through a private handoff file. No credentials, source paths, pickle,
heap payloads, private keys or arbitrary connection options travel in
the file. Use trusted SSH loopback forwards with identical ports on a
dedicated test network. Check the digest against the catalog, attach
to the live endpoints and revalidate the original registration before
claiming the next epoch. Preserve HTTP ports when capturing an attached
worker for spawn. The temporary branch map is a copy for an immutable
test branch. Check the source mapping before and after takeover.
Concurrent branch remapping and moving the catalog are out of scope.

Hold the old image pinned. Commit an update across both roots. Run a
second Service at epoch 2 on the peer. Require a real incremental batch,
the original parent, the expected two tables and a fenced old publisher.
Read the pinned image through GC. Return to the original host under
epoch 3 for another update, check the chain, release the pin and verify
exact reclamation and HTTP 404. Use bounded waits and a separate
process for the local CI exercise. Require different host evidence
for the manual gate. On failure discard the disposable cluster and
private tunnels. No changes to catalog or scanner formats. Roll back
by using the previous clients after stopping the workers.

## Alternatives and completion

Session reuse changes the cold control. The earlier image profile
increased writes. Neither qualifies the original default run. Changing
the native SLRU protocol is excluded. A remote witness alone cannot
show that a peer can read WAL and publish a successor. See the
[verification matrix](../features/ltap-storage/VERIFICATION.md#boundary-matrix).

## Revision 2. Overlap cold catalog planning

The serial projection still missed tick 3 in cell 9 at 1,068,192 µs.
Its scan took 318,341 µs. The two final validation windows took about
272 and 101 ms. Overlapping just the first two checks leaves the same
late stalls and would change their ordering.

For an incremental cold SQLite refresh, open the four distinct
validation backends within the timed request. Plan the identity query
with plain EXPLAIN concurrently on those connections, then roll back
and require idle connections. Do not execute the query or use plan
contents as registration evidence. A request-local reader consumes
each backend once for the original lock sequence and the original
query in a new transaction. Keep the fence and backlog connections
separate. Original validations, cut selection, scanner, publication
and timing stay serial. The control is still cold at each tick. The
peak number of open connections increases. No pooling across checks
or ticks, no changes to bootstrap, Service or the opt-in session pool.

Join all preparation workers before consumption or teardown. Close
all resources even on partial failure. Fail closed on a preparation
error or lost session. Use fixed SQL with bounded timeouts on trusted
disposable sources. A fresh validation after planning must catch schema
changes. Revert by removing the request scope. Retain the original
serial measurements and repeat both default rotations on the same host.

## Revision 3. Plan while validating the parent

Revision 2 failed at 1,005,795 µs on tick 2 of cell 12. From the
scheduled tick to the first attachment response took about 395 ms.
The two final checks already reached their first attachment responses
in about 21 and 7 ms. Focus on the initial wait.

On the same cold incremental path, run the real parent check on the
caller while three new backends acquire the same shared advisory and
tree locks in the usual order and plan the identity query. Aligned
catalog lookups may share page reads. Roll back every planning
transaction, await all tasks and require idle connections before the
second check. Preserve the order of actual validations, new transactions,
time limits and four distinct validation backends. Never substitute a
planning operation for a check. Preparation adds NOWAIT lock attempts
and may fail on concurrent DDL. Fail the entire operation on any error
and release all connections. Peak validation concurrency remains four.
Keep the same comparison and rollback boundaries as revision 2.

## Revision 4. Split planning into two phases

Revision 3 reached tick 5 of cell 12 before failing at 1,006,575 µs.
The initial four cold backends still needed about 400 ms to reach
the first attachment response. Stagger their work to reduce peak
concurrency and use the time waiting for storage.

Prepare only the second check alongside the first. Require success
of both and a real source validation before fencing. After acquiring
the lease, start two more planning tasks alongside the scan, under
the existing source guard. Those two connections run plain EXPLAIN
without taking their own tree locks at this point. Their real checks
must still acquire the original locks in fresh transactions. Join
both tasks before releasing the guard. Preserve the original scan
exception on simultaneous failure. Reject a lost connection or
failed plan without publishing. As with other scan failures a fence
and expiring source leases may remain. Never retain a connection
past the end of the request. Peak reader connections are now three.
All six are fresh and all work stays inside the deadline.

## Revision 5. Use the same planning sequence in both phases

In revision 4 the flush query to first attachment response after
conversion spanned 156, 217 and 158 ms on the last three observed
ticks of cell 12. The corresponding final window in revision 3 was
19 ms. Those windows include other work. Test whether acquiring
the same locks in both phases reduces repeated catalog access.

Keep the revision 4 schedule. All three planning backends acquire
the original shared advisory and ACCESS SHARE locks in the same
order, run plain EXPLAIN and roll back. Use try-locks and NOWAIT
even under the existing source guard. Conflicts fail the operation.
Each actual check still requires a new transaction and fresh locks.
The real parent, real source check, original fence, historical reads
and publication remain ordered. Revert to the serial reader if
connection capacity, contention or failed validation warrants it.

## Revision 6. Prefetch the two final catalog reads

Revision 5 missed tick 3 of cell 12 at 1,162,732 µs. The first
post-scan check reached the attachment response 230 ms after logging
the flush query. The next one took about 7 ms from the Direct result
log. Connection setup precedes the flush log. These windows include
other work and do not isolate query execution.

Keep the first EXPLAIN. For the two checks after conversion, compare
planning alone with issuing the exact read-only catalog SELECT during
the scan. The two prefetches discard results and roll back before
use. No prepared statement, cached OID, reused snapshot or change to
the required real queries. Reacquire locks and execute each validation
from scratch. A prepared statement would introduce name-resolution
and invalidation concerns while still omitting catalog reads during
execution. This prefetch adds two catalog SELECTs in short transactions.
It can reduce misses or increase contention. Count all work inside the
original deadline and compare cost against revision 5 and the stage.

Use the same controls. Check the query shape, per-backend ordering
and rejection of a catalog change after both prefetches. If the
deadline still fails, stop tuning the order of catalog operations.
Reassess the two costs together before proposing a wider redesign.
