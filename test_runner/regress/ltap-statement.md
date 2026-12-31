# Explicit replica SQL on a pinned image

Run the [service suite](../README.md#ltap-phase-four) on an isolated
Linux host with matching PG17.5 server headers, cc, an executable temporary
filesystem and the Python and object storage dependencies. The
[fixture](../fixtures/ltap_statement.py) builds a private
[function](../../scripts/ltap_statement.c) in a short-lived directory.
It installs the function in a disposable tenant and grants execute only
to the report login. All processes run as one trusted non-root OS user.
Discard the tenant and library together. The standard installation,
planner and existing integer replica provider are unchanged.

With the phase four environment and LTAP_WEED set, run these commands
serially from the repository root.

```sh
./scripts/ltap_phase4.py --suite service
./scripts/ltap_phase4.py --suite statement-perf
```

## Authority and snapshot

The trusted coordinator selects a real login. It locks both partition
trees recursively on the primary in SHARE NOWAIT, checks access and
publishes a fresh image at X. The publisher installs the
[handoff lease](ltap-service.md#publication-and-handoff) in the same
transaction as publication. Keep that lease until snapshot exit.
A separate standby monitor must
observe replay through X. Only then can a new connection as the login
establish a read-only repeatable-read snapshot and access both roots.
Check login and root OIDs, tenant, timeline and database before releasing
the primary locks. Confirm that the original connection still holds SHARE
on all six relations after establishing the standby snapshot. Pending
writers can prevent acquisition and new writes can block until this
handoff finishes, including object transfer time during snapshot setup.
Keep the entire transaction private
to the coordinator. All report statements in this session use that one
snapshot. Start a new session for a newer read point.

Each report runs a real SQL call on the replica. The SECURITY INVOKER
function has a fixed search path, rejects superusers and BYPASSRLS
and checks the login's table access through SPI. A private Unix socket
checks UID and peer PID in both
directions. Bind a one-use random nonce, backend PID, transaction-local
ID, login OID and X to the call. A dedicated child loads the pinned
Arrow groups, runs the grouped join on each call and sends a bounded
frame. The coordinator validates the live source, login privileges and
pin before returning a complete reply. PG expands the JSON and orders
the result using C collation. An independent child can execute the
detail query against the same pin without using the SQL function.
The [regression](test_ltap_statement.py) compares both with native PG
under that snapshot, including after replaying newer data.

The experimental API accepts only two fixed queries. It rejects RLS,
paused replay, unsupported table identities, superusers and BYPASSRLS.
Do not give untrusted callers access to the coordinator, raw groups,
catalog, server files or loopback services.

## Resource and cancellation behavior

Each query child has a Linux address-space limit of its initial mappings
plus 2 GiB, one DuckDB thread, a 32 MiB engine memory limit and disabled
spilling. The catalog checks the 64 MiB image budget before loading
objects. Check at most 16 MiB of serialized Arrow before constructing
tables. Serialize results a row at a time, at most 65536 rows and 4 MiB
of UTF-8 JSON. Bound each result frame separately, including its
one-byte discriminator and four-byte network-order length. Error replies
use the same framing with an independent maximum of 240 payload bytes.
Both header and body must arrive in full within the request deadline.
PG checks its own 4 MiB payload maximum and rejects embedded NUL bytes
and invalid UTF-8 before returning text. These byte limits cover
payloads. They exclude process overhead, PG executor
memory and the resident publisher. Tests lower each budget separately.

The backend uses a nonblocking socket and a single 20-second monotonic
deadline for connection, request writes and reply reads. Waits use
the PostgreSQL latch so a query cancel interrupts a full listener queue.
The coordinator
polls backend completion while receiving the engine frame, times out
stalled requests and reaps its children on context exit. A failed report
closes its persistent engine channel and invalidates both operations on
that statement. Cancelling a separate analysis closes only its own
short-lived channel. The cancellation test blocks at a live
DuckDB callback and cancels the backend from another connection. A second
callback cancels independent analysis using an event checked between
frame reads and before delivery. The test checks for leaked pins, sockets
and processes before retrying.

## Measurement

The [performance test](../performance/test_ltap_statement_perf.py)
loads two 2000-row tables sharing a single join key and checks the
eight ordered groups of four million matches. Time setup and first
complete report separately from subsequent calls. Warm each query once,
then alternate three pairs on the same backend and snapshot with parallel
query disabled. Include IPC, revalidation and complete client fetches.
Recompute each median in microseconds from the three entries of
`pairs_us` in `statement.json`. The gate is 1.20 times the PG median.
The warm ratio describes repeated queries on this one pinned snapshot.
