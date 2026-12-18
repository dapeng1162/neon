# LTAP on standard Neon

Created on 2026-12-18. Proposal for review. Only the baseline and test
infrastructure are in scope for phase one.

## Summary

Keep one transactional primary and offer two independently deployable read
paths. An interactive SQL session connects to a read-only PostgreSQL Compute
on the same timeline. An external engine reads a published Iceberg table
through a standard REST catalog and object storage. Each path needs its own
evidence for correctness, freshness and isolation from the writer.

## Motivation and scope

Transactional workloads must keep their existing PostgreSQL behavior.
Interactive reports need statement consistency and low overhead. External
readers need stable table versions that remain usable when the source stops.
Neither requirement currently justifies changing XIDs, heap pages, WAL, the
PostgreSQL ABI or recovery. Keep standard builds, storage and upgrade paths.
Phase one adds no serving code, new persisted state or acceleration claims.

## Proposed implementation

### Interactive reads

Choose **replica-local READ COMMITTED** for the initial service tier. It is
usable during replay lag and provides no bound on staleness relative to
the primary. Show replica identity and replay progress separately. A paused
replica can return old committed data. A session that needs uncommitted writes
stays on its original connection. Require the intended tenant, timeline,
read-only endpoint and recovery state. Reject ambiguous routing or changed
history on reconnect or promotion.

Use one PG execution snapshot for the entire ordinary SELECT, including
joins, parallel execution and any safe fallback. A cursor keeps its opening
snapshot. A subsequent statement can see newly replayed commits. A future
accelerator must preserve privileges and row filters, prove the executed
route, and fail if it cannot reuse the snapshot or has emitted any output.
Count native fallback separately. Compare native PG, local file cache (LFC)
and LFC with pg_duckdb on the same workload before selecting an engine.

Session read-your-writes requires tracking a verified source and commit
position. Primary-current reads also need a reliable lower bound covering
other sessions' acknowledged commits from the current writer. Both incur
a replay wait **before** snapshot acquisition, including on fallback.
If a wait times out or history cannot be proven, return an error. Evaluate
both separately with paused replay, writer change and absolute wait times
if users require stronger freshness. A test barrier on a fixed writer
does not implement either service contract.

### External reads

The publisher coordinates one writer per table, including rewrites and
garbage collection. Write immutable business-column Parquet, then atomically
advance catalog metadata. Pin one snapshot per table for the life of a read
transaction, including self-joins. Other tables can advance independently.
Retain files needed by readers and in-flight publications. Acknowledged
source progress, schema, table generation and any incremental state must
match the published data. After a lost response verify the catalog before
retry, fence obsolete writers and never advance on uncertain history.
Readers need only the catalog and object store for an already published
snapshot. Apply independent authorization there, since files bypass PG
permissions. Use synthetic data for the baseline.

For the first online experiment target one initialized, unpartitioned
integer-key table, at most 10,000 live rows and 10 MiB of logical data,
one serial writer at up to one transaction per second, at most 100 changed
rows and 100 KiB per transaction. Use integer and non-null text columns,
fixed schema, insert/update/delete and a single Neon shard. Measure sizes
as UTF-8 field bytes plus fixed-width integers, counting both images of
updates. Include sparse commits followed by idle time. These are proposed
test limits, not measured capacity. Larger or concurrent workloads, DDL,
TOAST stress and duplicate rows are adversarial fixtures until qualified.

Start the online window only after a verified initial snapshot and seamless
handoff. Report bootstrap time separately. For every acknowledged commit
and affected table record elapsed monotonic time until the first **completed
new external query** showing a complete, independently verified version
covering that commit. Include queueing, conversion, upload, catalog and
reader caching. Keep samples for overwritten versions. A later version
covers earlier commits only with proven contiguous source progress.
Report P50/P95/P99, maximum, total, observed, pending, breaches and
unavailable intervals. A latency above 30 seconds is a breach. Outstanding
commits never disappear, and an incomplete run cannot pass.

On outage continue timing and counting breaches, alert on missed deadlines
or unavailable reads, expose last verified progress and mark it stale.
Serve the last complete snapshot only to readers explicitly permitting
stale data. Reject freshness-sensitive reads while uncertain. Resume from
verified progress or isolate and rebuild the table if continuity, schema
or generation is uncertain. Report downtime and catch-up separately.
There is no recovery-time guarantee. Require a new verified handoff to
resume service. Never reset the clock for outstanding samples.

### Alternatives and rollout

Begin with full export at a consistent PG snapshot. For physical increments
use a frozen Compute at one protected cut for bootstrap, decoding, catalogs,
TOAST, progress and pending pages. Prove a durable common WAL prefix and
complete change history across valid shard generations. Neither two readable
endpoints nor a checkpoint watermark proves coverage. Revisit pending pages
even in commit-only batches. Detect truncation, rewrites and defaults that
change logical rows without touching heap pages. Compare against full scans.
A two-cut diff may reduce sparse rewrites at the price of historical reads.
Logical decoding provides an alternative bootstrap with an exported snapshot
and consistent point at the cost of slot retention and DDL handling.
Choose by recovery, correctness, freshness, TP impact and measured bytes.
Reconsider shared storage only after measuring a cold-read bottleneck.

Deploy and disable either path independently. Route back to native PG
within the selected contract, or fail closed. Stop publishing without
removing live files. Decide engine, catalog, format version, fencing and
retention protocols in later reviews before implementing them.

## Definition of done

For phase one require a repeatable standard PG17 build, a measured pure
transactional reference, observable cold and warm SQL workloads, controlled
concurrency, snapshot and per-commit checks, and permanent CI tests that
reject missing, duplicate, partial, misrouted and stale results.
[Verification](../features/ltap-baseline/VERIFICATION.md) distinguishes
local test evidence from later external and production qualification.

## Revision 2 — keep the comparison inside the active statement

On the pinned PG17 hot standby, after 32 primary commits and verified
replay, a second session importing the exported snapshot returned 34
rows. The exporter and its open cursor returned two. Both sessions
reported the same snapshot text. The [counterexample](../features/ltap-baseline/VERIFICATION.md#standby-snapshot-counterexample)
disqualifies this transfer as a general oracle.

Instead evaluate two separately tagged branches under one PostgreSQL
statement snapshot. Verify the real endpoint in that statement and check
against independently derived expected rows. For the concurrency control
fetch one branch through a cursor before the writes, then execute the
reference branch after replay under the cursor's original snapshot.
Prove the execution order with replay observations. Require a fresh RC
statement to return the full new state. This also exercises the actual
failure interval without depending on the defective transfer.

Independent RC queries can drift during replay. A repeatable-read-only
control would miss RC statement renewal. Waiting for a different XID
range would exclude the observed failure. Patching snapshot serialization
would require a separate kernel and upgrade review. Keep the baseline
standard and block reliance on imported standby snapshots until both the
counterexample and recovery overflow handling have been resolved.
