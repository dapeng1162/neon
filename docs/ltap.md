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
sparse updates. Both experiments remain opt-in. The publication method remains open.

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
DuckDB over PG-owned Arrow streams. Each connection owns its cache. A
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

## Qualification boundary

The [initial architecture](rfcs/2026-12-18-ltap-baseline.md) defines the
online experiment. The prototypes do not implement a primary freshness
contract, general SQL routing, automatic failover, object reclamation
or a production availability guarantee. See the [baseline evidence](features/ltap-baseline/VERIFICATION.md)
for the original controls.
