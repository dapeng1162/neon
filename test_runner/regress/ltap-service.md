# Resident physical publisher

Run the [phase four](../README.md#ltap-phase-four) service suite as an
unprivileged user. Use a disposable testing cluster, a private PG17
catalog database and a dedicated SeaweedFS 4.07 directory. The normal
suite provisions all three. No long-lived cloud credentials are needed.
Keep all ports on loopback or behind a private tunnel. Anyone with
access to the catalog or S3 can see raw heap versions.

## Publication and handoff

The [service](../fixtures/ltap_service.py) starts one supervised Python
process per registration. One request byte over its private pipe asks
it to refresh. The worker connects to the live source and compares the
PG, timeline, relation, membership and shard identity with the original
registration. It reads the durable head, uses the [batch scanner](ltap-direct.md#scanner-compatibility)
once across four heaps and publishes one complete image. A result carries
the cut, request counts and a handoff token. Its lease is committed with
the manifest. The caller uses it for the entire read or replica snapshot.
Replies have a 64 KiB limit. On pipe loss or a malformed reply discard
the service, reap the child and start a new writer. An unclaimed token
expires after 30 seconds. Reload the durable head after uncertain commit.
The process stays up between requests. It has no autonomous scheduler.
Each refresh still launches a decoder and reads the complete parent.
The [SQL coordinator](ltap-statement.md) obtains its own fresh cut and
establishes a replica snapshot before releasing the primary barrier.

The serial worker reuses private source PG sessions, an S3 HTTP client
and one HTTP session per Pageserver, Safekeeper and storage controller
across requests. Each request still checks placement, source history
and leases. Pageserver HTTP clients retain their default 503 and connect
retries and the caller's timeouts. Close the entire set on failure and
bind fresh clients on the next attach.

Each resolved source DSN, login, options and autocommit
mode has its own pool. Nested users of the same pool borrow separate
connections. Roll back non-autocommit work and require idle status before
reuse. After a worker error, close all pooled resources, fail that request
and attach again on the next request. Never reuse source check results,
pins, or object bodies. The worker has fixed source addresses. Recreate
the service when the primary endpoint changes and rebuild the registration
if the source identity changes. The regression checks backend reuse,
absence of open transactions and locks, and recovery after backend loss.

A synchronous refresh opens two catalog connections. The worker uses one
to load the head, publish and pin. The caller uses the other to read,
recheck and release the published image. Each catalog operation still
commits or rolls back independently and releases its locks at transaction
end. Both sides close their own session before leaving the request.
A lost connection fails the affected operation. The next request opens
new connections and reads the durable head. If a disconnect prevents
release of a committed pin, GC can remove it after expiry. Only stores
without a session cross process boundaries or serve concurrent callers.

The [version 2 protocol](../../docs/rfcs/2026-12-30-ltap-service-handoff.md)
requires a fresh database and physical/v2 prefix. Do not mix versions.
Stop earlier writers and collectors and drain readers. Retain the isolated
old catalog and objects for rollback or rebuild from native storage.

The catalog owns one state row, a manifest per cut and reader pins.
Each writer explicitly claims a new epoch under FOR UPDATE. Readers
choose and pin the head in one transaction under the same row lock.
Publishers take a shared transaction advisory lock (331106) in READ
COMMITTED isolation and read head and parent references together.
Upload new UUID keys before acquiring the publisher's source guard or
state row lock. Recheck epoch, head and source before committing the
new manifest, head and handoff lease. The source guard spans commit.
An explicit SQL snapshot still holds its separate primary SHARE barrier
across publication and replica handoff. Record size and SHA-256 for
each object. Identical bytes in the parent can be shared. The manifest includes both roots,
pending maps and the WAL predecessor. Never reuse an orphan key. Reject
a different image at the same cut. Recover a lost response by reading
the committed head or retrying the identical publication with that epoch.
A failed validation rolls back the manifest, leaving uploads for GC.
Never advance on a corrupt object, an expired source lease or incompatible
history. Stop and register into a new database and prefix on identity or
version change. Retain prior namespaces while readers drain.

Pin creation and expiry use catalog time. Keep a stable clock on that
server. Read the registration, unexpired pin and manifest together in
one READ COMMITTED statement. Recheck the token, registration, expiry
and original cut in a fresh statement after downloads and again before
query delivery. These reads never lock the state row. Pin creation,
release and expiry cleanup still serialize on that row. Object bodies
are bounded by the manifest before download.
Reject a manifest over 1 MiB or an image over 64 MiB, counting logical
references even for deduplicated objects. GC commits removal of expired
pins and unprotected old cuts first. LIST runs without a state lock.
On the same connection, acquire the exclusive transaction advisory
lock after LIST to wait for any listed uploads. In a new statement
reacquire the state lock and reread live references. Commit before
DELETE. Losing that connection during LIST aborts deletion. Once the
live set is known, a later publisher cannot resurrect an orphan. Repeat after an
interrupted sweep. A failed upload can finish after LIST and remain
until the next sweep. This assumes consistent object reads and listings,
no out-of-band catalog rollback or bucket mutation, and trusted clients.
The [regression](test_ltap_service.py) kills a writer, restarts the catalog,
disconnects a collector during LIST, exercises retry, corruption and a
pin covering an update, and checks the exact set of reclaimable bytes.

## Restoring a historical cut

The [restore helper](../fixtures/ltap_restore.py) accepts a single
unsharded owner and four single-segment PG17 heaps. The testing
Pageserver fullbackup command needs both X and the previous complete
record boundary for a writable historical import. Require matching
neon.signal and zenith.signal. Keep the private inventory, remainder tar
and physical objects from the same pin together. Protect the inventory
and archive as trusted backup material. Never extract untrusted tar
files or substitute an arbitrary predecessor.

Use a private directory on a filesystem that supports hard links.
The helper stages the native backup, stripped remainder and inventory
in a temporary subdirectory. It removes the native archive before
publishing the remainder and links the inventory last. Reconstruction
publishes only a closed, complete tar. Existing destinations are never
replaced. On a normal exception the staging area and newly linked
incomplete output are removed. After process death inspect the private
directory, discard incomplete sets and protect any raw backup fragments.
An inventory by itself cannot certify the integrity of the remainder.

The [test](test_ltap_restore.py) checks the final record independently,
changes the source after X, removes the native main files and rebuilds
them from Parquet alone. Other forks, indexes and cluster state stay
native. Verify size, identity, inventory and digests before importing a
new tenant and timeline. Discard any failed import and its partial output.
The test waits for upload, compares both tables, writes the new timeline
and restarts the compute. This path exercises the debugging import
interface. Keep native backups and WAL for normal recovery and PITR.

## Two-host gate

Use a new database and the dedicated, empty ltap-restart bucket on a
second isolated machine. Pre-create the bucket and verify a PUT and GET.
Forward both test ports over SSH on loopback. The peer needs psql,
curl and sha256sum. The isolated PG login owns only the test database.
Run the two commands concurrently with the phase four environment.
Use the actual forwarded ports locally and the original ports on the peer.

```sh
LTAP_SITE_DSN="host=127.0.0.1 port=$local_pg dbname=$db user=$login" \
LTAP_SITE_S3="http://127.0.0.1:$local_s3" ./scripts/ltap_phase4.py --suite site
python3 scripts/ltap_site_peer.py "$peer" "$db" "$pg_port" "$s3_port" --user "$login"
```

The [peer](../../scripts/ltap_site_peer.py) claims epoch 2 and pins the
old cut. The [driver](test_ltap_site.py) rejects the stale writer and
starts a replacement at epoch 3. Both conversion processes run on the
driver host. The peer verifies every old reference during collection,
releases its pin and checks the deleted key and manifest. Require both
commands to exit successfully. Stop the dedicated services and tunnel
after the run. This test does not simulate a failure of the catalog host.

## Converter migration

The [migration test](test_ltap_migrate.py) keeps the source, catalog
and objects together. It runs the second publisher on a separate
process in `--suite service`. The manual `--suite migrate` gate requires
two isolated Linux hosts of different architectures, both little-endian.
Use matching source trees, test dependencies and native release scanner
builds. Set `NEON_BIN` on each host. The peer hashes and runs the
[selected scanner](ltap-incremental.md). Use the same unprivileged login name
on both hosts for the trust-only catalog. Keep loopback addresses out
of HTTP proxies. Run only one peer, with no concurrent branch changes.

Follow the [phase four setup](../README.md#ltap-phase-four) on both
hosts to install the optional dependencies into each host's own
`$work/python`. On the source host also install the object server
in `$work/storage`. Supply a new absolute path in an existing private
directory. The driver rejects an occupied name, including a dangling
symlink, before starting the cluster.

```sh
(
set -eu
private=$(mktemp -d)
trap 'rm -rf -- "$private"' EXIT
export LTAP_MIGRATE_FILE="$private/handoff.json"
printf '%s\n' "$LTAP_MIGRATE_FILE"
LTAP_WEED="$work/storage/weed" PYTHONPATH="$work/python" ./scripts/ltap_phase4.py --suite migrate
)
```

On the other host, check that `poetry run python -c 'import sys, psycopg2; print(sys.executable)'`
selects the project virtual environment before starting the driver.
Set `source_host` to the SSH destination and
`handoff` to that printed path. Run the following in Bash as soon
as the file appears. Use a trusted SSH connection. The ports expose
test-only APIs and raw database access. The driver waits up to 175
seconds after publishing the file. A catalog pin lasts 280 seconds
and the source lease lasts five minutes.

```bash
(
set -euo pipefail
cleanup() {
    local rc=$?
    if [[ -S "$private/control" ]]; then
        ssh -S "$private/control" -O exit "$source_host" || rc=1
    fi
    rm -rf -- "$private"
    exit "$rc"
}
private=$(mktemp -d)
trap cleanup EXIT
scp "$source_host:$handoff" "$private/handoff.json"
ports=$(python3 -c 'import json,sys
for p in json.load(open(sys.argv[1]))["ports"]:
    assert type(p) is int and 1024 <= p <= 65535
    print(p)' "$private/handoff.json")
forward=()
for p in $ports; do
    forward+=(-L "127.0.0.1:$p:127.0.0.1:$p")
done
ssh -o ExitOnForwardFailure=yes -S "$private/control" -fMN "${forward[@]}" "$source_host"
PYTHONPATH="test_runner:$work/python" poetry run python -m fixtures.ltap_migrate "$private/handoff.json"
)
```

The [peer](../fixtures/ltap_migrate.py) reconstructs a temporary main
mapping from the trusted handoff. It checks that node IDs are unique
within each role before accessing the catalog. A Pageserver and a
Safekeeper can share an ID. It compares the registration digest
with the live catalog. It reattaches before claiming epoch 2, publishes
one incremental batch covering a two-table transaction and records its
architecture, child PID, scanner digest, cut and manifest digest after
shutdown. The driver checks the original branch mapping before and after
takeover. It rejects the fenced writer, verifies the pinned image through
GC, resumes in epoch 3 and compares both tables with PG. The last sweep
must remove exactly the unreachable keys and GET must return HTTP 404
for each. Require both commands to exit successfully. Confirm tunnel
closure, discard the handoff and use a fresh cluster after any failure.
This exercise excludes concurrent branch remapping, moving the catalog
and recovery from loss of the source host.

## Performance

Use the same toolchain, dependency lock and release options for both
scanner builds. Save the stage binary built from de8b218 before rebuilding
the candidate. Keep the original scanner at LTAP_WAL_CONTROL and the
candidate at LTAP_WAL. Run the two comparisons serially on an idle host.

```sh
./scripts/ltap_phase4.py --suite service-tp
./scripts/ltap_phase4.py --suite statement-perf
```

See the [measurement protocol](../../docs/features/ltap-storage/VERIFICATION.md#resident-service).
The per-node `-open` counters report HTTP session creation. Each session
registers a single response hook. The corresponding `-response` counters
count responses delivered to requests, excluding intermediate retries
inside the transport adapter. A session can reconnect its TCP socket.
These counts are independent of S3 requests.

CONNECT counts successful catalog connection opens separately from S3
requests. The regression checks two opens per incremental refresh before
GC. The TP driver counts HTTP requests at the client before send, including
parent and published image reads. GET includes LIST. PUT counts actual
new objects. DELETE includes collection in every enabled service tick.
The startup probe is excluded. Backlog is WAL flush distance from X,
including writes on an unrelated table. Use service-tp.json to recompute
per-cell TPS and nearest-rank P99 and statement.json for SQL timing.

### Source sessions and history

Run each [TP comparison](../performance/test_ltap_service_tp.py) on a
fresh disposable cluster. Keep complete results from each invocation
separate. The original `service-tp` uses four independent WAL scans
and cold source connections for SQLite. The following additional
experiments keep the same scanners, checks and deadlines.

```sh
./scripts/ltap_phase4.py --suite service-tp-reuse
./scripts/ltap_phase4.py --suite service-tp-isolated
./scripts/ltap_phase4.py --suite service-tp-images
```

* `reuse` labels the four-scan control `pooled`. One private source
  session scope spans bootstrap and all ten updates of that cell.
  The two idle backend PIDs must match before and after measurement.
* `isolated` branches each cell from the same main timeline cut after
  setup. It checks the ancestor on both shards and the new timeline
  on the endpoint. Each of three rounds includes Off, cold SQLite,
  Service and pooled SQLite. Compare Service to all three controls
  and pooled SQLite to cold SQLite. This comparison isolates history
  accumulated by prior cells. Keep the shared timeline runs to show
  cumulative pressure.
* `images` uses cold SQLite on one shared timeline. The opt-in native
  checkpoint and compaction settings cover all cells of the tenant.
  The [history check](../performance/ltap_tp_history.py) verifies the
  effective settings on each shard. Before each cell it takes the layer
  map on shard zero. A qualifying CLOG image covers block zero of segment
  zero and has to be newer than the first measured snapshot and no later
  than the read. This demonstrates availability. The server can choose
  any legal reconstruction path. The test rechecks the first segment
  byte for byte at its original leased cut after the rotation.
  See the [repair matrix](../../docs/features/ltap-storage/VERIFICATION.md#refresh-repair-matrix)
  for eligibility checks and costs.

For the extra pre-review arm, use a separate working copy and place the
frozen pre-review `ltap_service.py` in `test_runner/fixtures/pre_review.py`.
Supply the source with SHA-256
`df1ee8b79bf91a90ed55ddf5b7cb76c14d674a7bed68f513e7897a8a75ca165e`.
The driver checks the digest before importing it. Both the parent and
spawned publisher must be able to import this module. For example, use
`LTAP_TP_PRIOR=1 ./scripts/ltap_phase4.py --suite service-tp-reuse`
for the twelve-cell rotation. The same switch works for the cold and
image profiles. The isolated rotation already uses four arms and
rejects the switch.

Inspect each cell's profile, mode, timeline and `direct_backends` in
`service-tp.json`. Each `scheduled_us` sample runs from the scheduled
tick start through the final checks, including any scheduling delay.
The driver checks a strict one-second deadline before the next tick.
For enabled cells the costs also record cut, XID anchor and original
lease expiry. A partial rotation cannot qualify a complete comparison.

The shared-timeline profiles report Pageserver process CPU seconds
and Linux write bytes since the preceding sample across both shards,
including cell setup, teardown and background work. Image bytes refer
to the shard-zero image inventory before the cell. These counters do
not measure device amplification or total cluster cost. The physical
suite separately [forces an image](test_ltap_tp_history.py) in a test
tenant and verifies both sides of its boundary. Performance runs rely
on background maintenance alone.
