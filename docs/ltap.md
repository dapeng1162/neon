# LTAP baseline and prototypes

LTAP provides two opt-in experiments on standard Neon PG17.5.
[Setup and entry points](../test_runner/README.md#ltap-prototypes)
use isolated fixtures and synthetic data. Neither experiment changes
the default server, heap, WAL or recovery. The [design](rfcs/2026-12-18-ltap-prototypes.md)
records the alternatives and extension compatibility decision.

## Interactive SQL

A dedicated read-only Compute on the primary timeline serves local
READ COMMITTED. New statements can see replayed commits. An open cursor
retains its original snapshot. A lagging replica can return older data.
The [replica suite](../test_runner/regress/ltap-rc.md) configures the
extension, exercises access controls and measures three configurations.
In the accelerated configuration both Computes preload pg_duckdb. The
primary registers the extension and runs its hooks even though the
report runs on the replica. Enabling it on an existing primary without
the preload requires a restart. Before choosing a production integration,
measure the primary-only preload cost separately from the replica load.
An executed query needs positive evidence from the plugin to count as
accelerated. Native fallback is reported separately. There is no automatic
rerouting on error. The [verification record](features/ltap-rc-prototype/VERIFICATION.md)
covers the report, replay and impact on a concurrent writer.

## External queries

A controlled writer advances a progress row in the transaction that changes
the source table. The [publisher](../test_runner/regress/ltap-open-table.md)
exports one PG snapshot to business-column Parquet and replaces the current
Iceberg V2 table in a single REST commit. The Python client in a separate
process loads the catalog head and binds one immutable metadata location
per read transaction for DuckDB. The previous version
remains readable across publication. Retain all files until readers and
writers stop. The [verification record](features/ltap-open-table-prototype/VERIFICATION.md)
describes visibility, failures and the local catalog and S3 test boundary.
Native engine catalog isolation and cache refresh remain
[prerequisites for incremental design selection](../test_runner/regress/ltap-open-table.md#external-reads-and-evidence).

## Baseline controls

Each integration case gets a new tenant on one Pageserver and one
Safekeeper. The primary, replica and test driver run locally. The fixture
uses local filesystem storage and disables fsync for the Safekeeper and
Compute. The results characterize this topology only.

* The [transactional workload](../test_runner/performance/README.md#ltap-baseline)
  runs without an analytical reader. It measures successful client
  transactions and log generation, then checks how far the Pageserver has
  processed WAL on the same timeline. This check says nothing about upload
  to remote storage or crash durability.
* The [read controls](../test_runner/regress/ltap-baseline.md) run two
  independent scans in one read-only statement on a separate Compute.
  The tests inspect endpoint identity in that statement and compare both
  results with independently derived rows. An open cursor lets replay
  advance between scans while retaining the execution snapshot.
  Avoid moving this comparison to a second connection. On the pinned
  standby an [imported snapshot](features/ltap-baseline/VERIFICATION.md#standby-snapshot-counterexample)
  exposed later commits even though the snapshot text matched.
* The visibility probe uses a PG reader as a control. A committed version
  can be complete and still be too old for an outstanding sample. Pausing
  replay makes that distinction observable. The probe and its timing
  counterexamples are reusable when an external reader becomes available.

## Phase three experiments

The [guarded adapter](rfcs/2026-12-21-ltap-query-acceleration.md)
retains the native PG plan for a single bounded integer report. Only a
matching read replica can select accelerated scans. PG performs permission
checks. Unsupported shapes keep native execution. An error once execution
has started propagates to the client. The separate installation preserves
the earlier prototype as a control.

The [physical experiment](rfcs/2026-12-21-ltap-incremental-publish.md)
registers the source once and tracks outstanding transactions in the
Iceberg snapshot. A testing-only helper reads committed physical WAL.
A Static Compute reads affected page groups at the selected cut. A
separate DuckDB process resolves the table through the REST catalog.
The [setup and tests](../test_runner/README.md#ltap-phase-three) include
single-cut, two-cut, full-copy and logical-decoding controls.

The [guarded comparison](features/ltap-query-acceleration/VERIFICATION.md#core-campaign)
found faster bounded reports but failed the startup and first replay
checks. The [publication comparison](features/ltap-incremental-publish/VERIFICATION.md#final-local-pg17-run)
met the deadline on the tested stream and found write amplification on
sparse updates. Both experiments remain opt-in. The [new comparison](features/ltap-arrow-duckdb/VERIFICATION.md#c2-results-and-candidate)
selects a physical candidate for further testing with 32 pages per group
and up to 1024 rows per Parquet row group. The eight-page reference
remains available. Production qualification is open.

The [scan ablation](features/ltap-scan-ablation/PLAN.md) compares the
same replica with two LFC sizes, a preaggregated SQL control, and separate
snapshot-local Arrow and DuckDB representations. These cached images
are confined to the test driver and cannot serve application statements.

The [replica report experiment](rfcs/2026-12-21-ltap-replica-cache.md)
runs the original guarded SELECT directly in PG. Its optional executor
reduces the join to one product per output group. A backend can reuse
two Arrow fact columns and rebuild only the groups touched by replay.
Weights are always read under the same PG snapshot. C reuse requires a
clean transaction horizon. Uncertain snapshots use streaming aggregation,
so sustained writes can eliminate cache hits. The
[operating conditions](../test_runner/regress/ltap-guard.md#replica-report-modes)
and [measurements](features/ltap-replica-cache/VERIFICATION.md)
apply only to the private PG17.5 installation.

The [Arrow and DuckDB provider](rfcs/2026-12-21-ltap-arrow-duckdb.md)
submits either the original bounded join or the reduced expression to
DuckDB over PG-owned Arrow streams. By default each connection owns its cache. A
clean snapshot can publish a new baseline. During replay, a statement
can borrow unchanged batches and replace the others privately until the
next clean frontier. A lost interval requires bypass or full replacement.
The [standalone provider](../test_runner/regress/ltap-guard.md#deferred-duckdb-loading)
uses a separate replica installation. It needs no writer-side preload
or SQL extension. It loads DuckDB on the first authorized execution and
checks the original PG table and column permissions before each fetch.
The [ablation and mixed results](features/ltap-arrow-duckdb/VERIFICATION.md)
separate that cost from replay and subsequent scans. Backend-local
engine reuse remains experimental. The default installation and report
mode remain unchanged.

The optional [shared Arrow cache](../test_runner/regress/ltap-shared.md)
keeps one replica-wide image keyed by the effective user, authority,
source and catalog identity. Set `ltap.shared_groups` at startup in
the deferred provider. A value of zero preserves private caches.
An eligible replacement can evict the previous image. The reader
checks page history and the snapshot, then copies proven clean groups
under a generation check. If the copy races with replacement,
the reader scans with PG visibility. Sharing disables retention of
private images and idle DuckDB instances. Budget separately for active
copies, engine work memory, PG results and temporary files. See the
[cross-session comparison](../test_runner/performance/ltap-shared.md).

The [mixed workload requalification](features/ltap-arrow-duckdb/VERIFICATION.md#p0-mixed-workload-requalification)
passed when the probe released its own writer after testing pending
visibility. Holding it through sustained writes exceeded the primary
performance limits on native and accelerated replicas alike. The
probe never changes application transaction lifetimes.

The [incremental publisher](../test_runner/regress/ltap-incremental.md)
revalidates a branch against its registered physical timeline and stops
if the stored parent has fallen behind the applied GC cutoff.
A new source requires a fresh registration and a new table UUID.
The [restart test](../test_runner/regress/ltap-restart.md) uses
independent local services to exercise recovery after process loss.
The [boundary test](../test_runner/regress/ltap-boundary.md) measures
each commit through a fresh external query, including staged failure
and retry. A 30-second limit applies to the measured workload.

The [publication and joint workloads](../test_runner/performance/ltap-coexist.md)
measure the cost of advancing the external table while the primary
serves updates. The joint workload uses separate accounting, report
and publication relations on one timeline. See the [joint results](features/ltap-arrow-duckdb/VERIFICATION.md#c4-results)
for the eight-page publisher with a private report session. The PG and
Iceberg snapshots give no cross-table consistency guarantee.

## Sustained writes with a long transaction

**Open capacity issue.** Sustained writes with a low XID exceeded
the throughput limit in the 16-client test. See the
[C1 reproduction and exit criteria](features/ltap-arrow-duckdb/PLAN.md#open-issue-c1-for-sustained-writes-with-a-low-xid)
before sizing a deployment or setting a transaction age policy.

The [open writer experiment](features/ltap-arrow-duckdb/VERIFICATION.md#open-writer-on-the-primary)
keeps the original same-database transaction open through the full
minute. The [driver](../test_runner/performance/README.md) can vary
the primary's shared buffer budget and initial heap fillfactor while
retaining the replica settings and the transaction stream. These are
deployment choices for a fixed working set. LTAP never changes the
primary's settings or cancels an application transaction.

For the 100,000-account fixture, start with the explicit `ff30`
experiment on a fresh tenant. Its primary uses 256 MiB shared buffers
and pgbench initializes tables with fillfactor 30. The account heap
starts at 43.41 MiB instead of 12.81 MiB. This combination met the
mixed workload limits with four clients and 60 seconds of sustained
writes. The original 32 MiB primary ran out of buffer space for the
working set, and the larger `hot` layout missed the WAL byte rate
requirement. Results depend on write rate, initial layout, row width
and retention time. The fixture uses synchronous commit with fsync
disabled. Recheck with the intended durability and concurrency settings
before choosing an application configuration.

The [retention diagnostic](../test_runner/performance/README.md#retained-versions-and-page-reuse)
keeps the writer open for 30 minutes with 16 clients. It measures the
heap and index footprint during writes and checks whether subsequent
updates use space recovered by VACUUM. A successful cleanup can leave
the file size unchanged. The [256 MiB trial](features/ltap-arrow-duckdb/VERIFICATION.md#c1-default-profile)
completed cleanup but failed throughput. The [16 GiB diagnostics](features/ltap-arrow-duckdb/VERIFICATION.md#final-large-buffer-reproduction)
also failed qualification. Do not infer a safe transaction lifetime
from the 60-second profile.

### Diagnosing retained versions

On the primary, inspect the XID and snapshot horizons together. An
idle transaction with an assigned XID can limit cleanup even when
`backend_xmin` is null. In PG17, use a monitoring role with visibility
into the relevant sessions. The following read-only observations are
specific to one database and use the example account table.

```sql
SELECT pid, state, clock_timestamp() - xact_start AS transaction_age,
       backend_xid, backend_xmin
  FROM pg_stat_activity
 WHERE datname = current_database() AND pid <> pg_backend_pid()
   AND (backend_xid IS NOT NULL OR backend_xmin IS NOT NULL)
 ORDER BY xact_start NULLS LAST;

SELECT s.relid, s.n_tup_upd, s.n_tup_hot_upd, s.n_tup_newpage_upd,
       s.n_dead_tup, pg_relation_size(s.relid) AS heap_bytes,
       pg_indexes_size(s.relid) AS index_bytes,
       i.heap_blks_read, i.heap_blks_hit, i.idx_blks_read, i.idx_blks_hit
  FROM pg_stat_user_tables s JOIN pg_statio_user_tables i USING (relid)
 WHERE s.relid = 'public.pgbench_accounts'::regclass;

SELECT metric, value
  FROM neon_perf_counters
 WHERE metric IN ('getpage_sync_requests_total', 'getpage_prefetch_requests_total',
                  'getpage_wait_seconds_count', 'getpage_wait_seconds_sum');
```

The last query requires the Neon extension. Repeat in fresh statements
around a representative interval on the same endpoint and relation.
Discard intervals with a counter reset, restart or relation replacement.
Use update deltas for HOT and cross-page fractions. Compare heap misses
and synchronous fetches per completed transaction as the heap and
indexes grow. Block reads can hit another cache. Neon counters include
other relations and workers, and the accumulated wait across backends
can exceed wall time. Dead tuples are estimates. Check replication slots
and prepared transactions separately when the session list appears clear.

Reserve memory for concurrent work, indexes and history before increasing
shared buffers. Size for retained versions at the intended write rate
and maximum expected retention interval, then test tail latency near
that boundary. A larger buffer pool requires a primary restart. Lower
fillfactor reserves room on newly filled pages and can avoid index work
for updates that qualify for HOT. It can also enlarge the initial
relation and make scans more expensive. Changing the option on an existing
table does not redistribute stored rows. Reverting an option does not
compact them either. Rehearse layout changes on a copy. For the scratch
experiment, discard the tenant and omit the layout flag to return to
the previous profiles.

## Phase four qualification

The [qualification suite](../test_runner/README.md#ltap-phase-four) runs
only on disposable tenants. The [design](rfcs/2026-12-23-ltap-qualification.md)
and [evidence](features/ltap-qualification/VERIFICATION.md) distinguish
functional coverage, timed comparisons and outstanding deployment gates.
Keep the normal PG installation separate from the replica prefix.
No LTAP service starts in a default Neon deployment.

### Engine and capacity matrix

| Path | Tested components and data | Limits of the experiment |
| --- | --- | --- |
| [SQL on a replica](../test_runner/regress/ltap-replica-faults.md) | Neon PG17.5, standalone `ltap_replica`, `ltap_engine_v1`, DuckDB 2.0.1 from the pinned [build](../scripts/ltap_pg_duckdb.sh). Local RC, one guarded integer report with 65,536 facts and 1,024 weights in the timed workload. | Two execution slots, two engine threads per query, 256 MB engine setting, spill disabled. The joint run uses a private cache. Separate fault and SQL controls exercise eight shared Arrow groups. Neither cache bounds RSS. |
| [Physical publication Y](../test_runner/regress/ltap-incremental.md) | One stable unsharded PG17.5 primary-key heap, leased static read point, 32 pages per group and at most 1,024 rows per Parquet row group. | The joint stream starts with 6,400 rows and six scheduled 100-row changes. Keep all ancestry, pending state and data files. No snapshot expiry or online resharding. |
| [Expanded sources](../test_runner/regress/ltap-scale.md) | Two fixed shards, two range partitions, keyless duplicates and a controlled writer. One primary repeatable-read snapshot covers the progress row and the full export. | Tested at 100,000 rows with a 10,000-row move. Admission caps each image at 120,000 rows and 64 MiB of values. Only the documented constant-default addition has a rebuild path. No general DDL, uncoordinated writes or incremental publication for this layout. |
| External reads for both publishers | Iceberg V2, PyIceberg 0.12.0, PyArrow 26.0.1, local REST with SQLite and mock S3. DuckDB 1.4.4 in a separate process with matching Iceberg, HTTPFS and Avro extensions. Use the [pinned wheels](../scripts/ltap-requirements.txt). | One snapshot per table per read transaction. No cross-table cut. No claim for other readers, type mappings, Iceberg V3, delete files, remote services or shared catalog failures. |

The [joint comparison](../test_runner/performance/ltap-coexist.md#phase-four-joint-stream)
uses distinct relations for TP, SQL reports and publication. It measures
one minute per cell with four TP clients and no retained writer. Do not
apply those numbers to full exports, shared images, other CPU or storage
profiles, or the [open long-transaction case](#sustained-writes-with-a-long-transaction).
Validate production durability, representative bursts and sustained
resource use separately before enabling either path.

### Monitoring and incident response

* **Replica.** Record accelerated and native executions separately. Check
  slot occupancy, memory errors, PG temporary file usage and recovery
  conflicts. Compare replay progress with a known record on the same
  timeline. Pause freshness-sensitive traffic if progress stalls.
  A local RC result can be stale. A saturated reader can select native
  execution before it starts. Propagate a cancellation, memory failure
  or DDL conflict after execution begins. Check schema and privileges
  before a new statement. Stop the old writer and verify disconnection
  before a same-timeline replacement. Verify replay and a fresh result
  before restoring service. Concurrent primaries and automatic failover
  are outside this procedure.
* **Publication.** Track each table's last verified snapshot, source
  progress, oldest unobserved acknowledgement and outage intervals.
  Inspect every sample in `visibility.json`, including pending commits,
  plus P50, P95, P99 and maximum. Flag an open outage or missing result
  immediately. Any commit over 30 seconds violates the limit, including
  time spent retrying or rebuilding. Serve an older verified head only
  to readers that accept stale data. Continue independent tables.
* **Recovery.** Stop Y on lost history, lease, coverage or identity.
  Preserve the old generation. Re-register and fully verify a new UUID
  before switching readers. For full copies, reconcile an ambiguous
  commit by its exact snapshot, attempt and inventory. An unchanged
  head can still precede a delayed commit. Block writes and cleanup
  until reconciliation, or abandon the destination and rebuild.
* **Maintenance.** Monitor active pins, staged objects, unresolved
  catalog requests, retained bytes and free space. Only the local
  full-copy owner may expire history after all readers and writers
  drain. Follow the [collection procedure](../test_runner/regress/ltap-scale.md#recovery-maintenance-and-rollback).
  If ownership is lost, disable cleanup permanently for that prefix.
  Keep REST and object storage available for independent readback.
  An expired snapshot cannot be recovered by reverting code.

For rollback stop admitting new work, drain readers and publishers,
retain verified generations and disable all maintenance. Route new PG
sessions to a standard replica after checking its replay position.
Discard the private installation only after its processes exit.
No PG data conversion or WAL migration is required.

## Consistency experiments

The [two-table reader](../test_runner/regress/ltap-fusion.md) holds the
published files fixed and uses one exact Static read point for both heaps.
It checks whether a synchronous primary fence, physical WAL and pending
groups can cover commits missing from ordinary Iceberg snapshots. The
[shard test](../test_runner/regress/test_ltap_cut.py) separately pauses
one of two Pageservers before a commit. It rejects a read while that
shard is behind the acknowledged flush position, then leases the minimum
complete position on both shards and verifies the transfer on Static PG.
Fusion remains limited to a single shard.

The [visibility probe](../test_runner/regress/ltap-mvcc.md) independently
selects physical versions on immutable images. It still uses PG for
MultiXact members, TOAST and catalog access. These opt-in tests leave the
replica SQL path and ordinary Iceberg reads unchanged.
See the [design](rfcs/2026-12-30-ltap-consistency.md) and
[verification matrix](features/ltap-consistency/VERIFICATION.md).

## Storage experiments

The [direct reader](../test_runner/regress/ltap-direct.md) fences two
partitioned tables on a PG17 writer, reads the sharded heap and CLOG
through pagestream v3 and converts changed and pending blocks in parallel.
It uses [physical Parquet](../test_runner/regress/ltap-codec.md) for a
reversible representation and Arrow for the selected visible versions.
The [local catalog](../test_runner/regress/ltap-catalog.md) publishes
both tables atomically and protects readers during collection. One
explicit report and one independent analysis share a fresh cut.

The initial clients are isolated. Static PG supplies differential results,
and two offline PG clones test reconstruction and WAL replay. Native
storage remains required. No standard Pageserver, replica hook or Iceberg
reader consumes this private catalog. See the
[design](rfcs/2026-12-30-ltap-storage.md) and
[acceptance matrix](features/ltap-storage/VERIFICATION.md).

### Resident publication and replica SQL

The [resident publisher](../test_runner/regress/ltap-service.md) uses
one WAL stream for all four heaps, a separate PostgreSQL catalog for
writer epochs, heads and reader leases, and persistent S3 objects.
[Catalog v2](rfcs/2026-12-30-ltap-service-handoff.md) transfers a
reader lease in the publication transaction. Uploads and collection
coordinate separately from the state row. Use a fresh database and
prefix when switching versions. The isolated
[converter migration test](../test_runner/regress/ltap-service.md#converter-migration)
moves publication to another host and back on a fixed branch. The
database, object store and source stay in place.

The publisher can supply physical heap groups for a historical, single-owner Neon
import with a retained native backup. A trusted [replica SQL function](../test_runner/regress/ltap-statement.md)
and an independent process read the same pin. Establishing the standby
snapshot can block concurrent writers. This opt-in experiment requires
trusted hosts, cooperative DDL, fixed partition trees and a fresh
registration after a history change. The existing integer provider and
the standard compute and storage paths are unchanged. See the
[service design](rfcs/2026-12-30-ltap-service.md).

The [local writer](../test_runner/regress/ltap-direct.md#serial-source-sessions)
can opt into the same idle source session management in a serial
scope. A fresh transaction and live source validation are required
on every check. The [history comparisons](../test_runner/regress/ltap-service.md#source-sessions-and-history)
exercise isolated branches and a disposable tenant with native image
creation. The ordinary server configuration and the complete segment
read at X are unchanged.

## Qualification boundary

The [initial architecture](rfcs/2026-12-18-ltap-baseline.md) defines the
online experiment. The prototypes do not implement a primary freshness
contract, general SQL routing, automatic failover, distributed object reclamation
or a production availability guarantee. See the [baseline evidence](features/ltap-baseline/VERIFICATION.md)
for the original controls.
