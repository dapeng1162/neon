# Run a replica report over Arrow in DuckDB

Design 1. Private PG17.5 experiment. The [previous experiment](2026-12-21-ltap-replica-cache.md)
measured a C consumer. The [scan study](../features/ltap-scan-ablation/VERIFICATION.md)
used a separate engine and snapshot. To isolate the engine, use one SQL
entry point and one pinned in-process DuckDB build.

## Execution and ownership

Keep the previous admission, ACL, RC, slot, role and fetch checks. Add
explicit LTAPReport modes duck_join (original expression), duck_preagg
(two per-key sums before the join, full refresh), duck_delta (same SQL,
selective refresh). Keep guard default and C controls. No arbitrary SQL,
new primary hook, heap format, WAL or external service. Recheck resource
limits before actual execution. The fact and weights heaps have the
validated shape and integer bounds from the previous RFC. Scan weights
fresh and use es_snapshot throughout. Never call PG through a second session.
Cap weight rows at 524288 and outputs at 524288, error on excess. Facts
are bounded by 4194304. A cache bypass packs query-owned batches under
the same snapshot. Bound and document auxiliary memory separately.

Only the backend accesses PG. Collect sealed Arrow buffers synchronously,
keeping them immutable until execution and DuckDB destruction finish.
Build C Data structs with two non-null int32 children per batch. Use
DuckDB ArrowScanFactory with independent stream offsets and descriptors,
including empty streams. Use arrow_scan_dumb with explicit projections
and predicates in DuckDB. An Arrow provider must implement any accepted
pushdown, otherwise a filter can vanish. Avoid persistent views and COPY.
Release callbacks only free descriptor ownership. Use query-scoped
connections and an isolated in-memory engine, with blocked worker signals,
configured thread/memory bounds, no filesystem spill, extension loading
or external access. Include setup in latency. First measure setup before
considering longer-lived state.

Resolve the int4 threshold in PG, use only a typed integer or NULL and
fixed internal SQL. Enforce ordering, non-null int4 key and BIGINT total.
For matching pairs the sums factor exactly by key and fit int8. Execute
the original join and reduced computation in the same engine. Record real
Arrow stream deliveries and the selected computation, verify actual join
cardinality in a diagnostic run or through a count in the query. Do not
infer engine work from expected cardinality. Poll cancellation in main
thread execution and interrupt DuckDB, catch C++ exceptions and destroy
all objects before any PG error or interrupt processing. Copy bounded
outputs to portal-owned storage, never retain Arrow pointers across FETCH.
No retry after engine choice. Roll back by switching modes or restoring
the private prefix and restarting.

## Reads during replay

Keep clean_prefix as the only publication condition. For duck_delta
only, allow a previously published clean image to serve a busy recovery
MVCC snapshot with the wait policy and no overflow. Require matching
relation, locator, role and valid generation. Capture head before reading
next full XID. Require same epoch and ordinary unsigned ordering
baseline.next <= xmin <= xmax <= next, normal XIDs, span below 2^31.
Reject shrink, history loss and older snapshots. If no reusable baseline
exists or proof fails, use a private snapshot scan. A clean snapshot
still rebuilds after a gap.

A transaction visible to the statement has already replayed its heap
changes before the captured head. A transaction active at the baseline
could invalidate this reasoning, so only publish at the proven clean
frontier. Combine the complete ring interval from the previous position
with a sticky bitmap and any growth including the previous partial tail.
Rescan these groups under es_snapshot into private storage, reuse only
unchanged groups. Retain the original buffers, block count and XID fence.
Only advance a busy ring cursor together with all cumulative bits after
successful capture. Never clear bits on a busy read. Every clean reader,
including C controls, must incorporate the bitmap before retiring it on
successful publication. Concurrent replay beyond head remains for the next
read. Invalidate on errors during mutation. Commit-only WAL, subabort and
low XIDs finishing late require no per-XID inference. A long busy interval
can progressively dirty the entire table. Measure that cost. A full XID
tracking protocol or shared mutable batches require another review.

## Design 2 addition for E4, replica-only admission

An older [provisioning test](../features/ltap-query-acceleration/VERIFICATION.md#interpretation)
charged CREATE EXTENSION on the writer. Retain that experiment and its
failures. Add a separate opt-in PG17 replica-only installation with
shared_preload_libraries on the replica and no SQL extension on either
node. Require the existing endpoint checks and a new postmaster-only
ltap.replica_reports switch defaulting off. Create the NOLOGIN role
ltap_analytics via ordinary PG DDL as a workload prerequisite. Require
that explicit duckdb.postgres_role value and a valid role at execution,
checking has_privs_of_role and the current caller again on each fetch.
The role grants no table access. PG checks table privileges normally.

Maintain the registered extension path and direct execution restrictions.
Only on the unregistered opt-in path, consider a validated candidate at
plan time, authorize exclusively the new DuckDB Arrow modes at
ExecutorStart with the existing policy/resource, nesting, slots and
snapshot checks, and recheck authorization at fetch. Never expose the
general DuckDBScan, C controls or SQL extension APIs through this path.
Deny the path with a duckdb foreign data wrapper. Missing prerequisites
mean native execution before binding or an explicit error afterwards.
Revoke by disabling the option and restarting. Keep existing controls.

Keep the endpoint and full provisioning measurements. Test pure TP on
both service baselines, and native PG vs Arrow DuckDB on both primed
replicas under the identical 10000-transaction stream (four clients).
Measure an unprimed first and a second replay barrier separately with
the original polling protocol. Gather independent mixed report samples
and replay progress. Prove overlap with the transaction log, force busy
cache reads during the workload using a pending transaction on another
table and a WAL flush and later commit marker. Populate an initial clean
image before that transaction. Compare medians across four serial
rotations. A 60-second sustained stream and scaling profiles follow.

Review clarification. Compare the replica against native PG on each
service baseline. Freeze the authorization source as well as the chosen
mode at binding. Require a fresh check for extension and FDW conflicts,
role existence before membership, and the same authority at FETCH.

## Design 3, opt-in backend reuse

The ECS study's first three H blocks reached about 25.8 ms on a warm
read, just above the provisional 25 ms goal. The small warm case also
takes about 12 ms with only 65536 rows. Measure instance construction
independently. Keep H unchanged. Add a fourth mode duck_reuse (U) with
the same selective scan, same two Arrow views and reduced SQL, borrowing
one backend-local DuckDB instance. A simpler no-filter SQL specialization
does not isolate initialization and would change the execution comparison.

The owner is a single PG backend. Never initialize in the postmaster.
Only the in-memory database may be retained. Use a fresh connection per
execution. No prepared statements, temporary tables, streams, pointers,
permissions or results survive. A C++ owner takes exclusive custody of
the idle instance before use. Compare current user, authority, memory
and thread limits before reuse. Database, tenant and timeline cannot
change in a backend. Keep the existing per-fetch checks. Drop an
incompatible instance before replacement and evict when switching out
of reuse on a subsequent report. Before PG backend shutdown run an
idempotent before_shmem_exit cleanup. No static C++ shutdown dependency.

Attach a shared lifetime token to both factories and every outstanding
stream and array descriptor that can address PG data. Check exclusive
ownership after query results and connection destruction. On any retained
reference destroy the instance before returning to PG and report error.
All C++ exceptions, cancel and failure paths drop the borrowed instance
before PG error handling. Guard worker startup with blocked signals.
Drop on PG errors before reporting success via an error cleanup hook or
PG_TRY around execution, including refresh and cancellation. Limit the
retained DuckDB buffer manager usage to min(8 MiB, configured limit / 8).
This does not bound process RSS. At most one idle instance per opted-in
backend can keep up to threads minus one workers. Keep opt-in only,
document eviction and record actual reuse, initialization time and
resource changes. No shared memory for the engine.

## Design 4, cold backend metadata

The first four replica-only rotations failed the first replay-barrier
comparison. The same backend's second check passed. Keep the original
polling interval, independent cold connections, timing boundaries and
comparison rules. Investigate the extension registration scan and cache
initialization in a cold monitoring backend.

For the explicit replica-only, read-only standby configuration only,
defer pg_duckdb metadata on a structurally proven native scalar SELECT.
Admit a single bare built-in scalar zero-argument function with a built-in
result, or a built-in literal. No range tables, CTEs, qualifications,
subqueries, target lists with extra entries, casts, ordering, limits,
aggregates, window functions, row marks or utility wrappers. Check the
analyzed tree and pinned PG17 built-in identifiers. Avoid matching SQL
text or special casing any monitor function. All other plans retain
registration and DuckDB-only checks. In this configuration ordinary PG
plans without a candidate or DuckDB plan can avoid registration in
executor start and finish. Preserve the previous hooks, command and
nesting bookkeeping, release, direct execution, logging and utility
restrictions. Check the actual extension, FDW and authority at each
admission and fetch. Never cache absence as authority.

Alternatives of warming the monitoring backend before measurement or
omitting the first sample lose the cold cost. Globally disabling metadata
would bypass registration checks on user functions. Preserve the old
binary as a control and keep the fast path independent of the U study.

## Design 5, a separate replica provider

On the ECS a control with only PG_MODULE_MAGIC and a libduckdb.so
dependency reproduced the first-barrier delay with no report hooks.
Defer dynamic loading to the first authorized report. Do not move the
page hook, alter the replay algorithm or change measurement boundaries.
Retain the registered guard, previous replica-only and native controls.

Build an alternative private prefix with the same pinned PG17, headers,
DuckDB library and Arrow code. Distribute a PG module ltap_replica and a
separate backend-only ltap_engine_v1 shared object. Exclude pg_duckdb.so
and its extension control and SQL files from that prefix, including any
inherited from the copied distribution. Refuse the mixed preload. No
registered pg_duckdb SQL API, FDW, direct DuckDBScan or C control may run
in this configuration. Check live registration, FDW, role OID, membership,
PG ACLs, endpoint, snapshot, limits and declared role on every relevant
binding and fetch. Conflicting metadata cannot authorize acceleration.
Keep replica_reports off by default. Use the existing private settings,
reserve prefixes, protect resource GUCs, validate both names and aliases
or reject unsupported settings. Respect nest level and error recovery
across executor hooks, including subtransactions. Always chain prior
hooks. Reuse the same candidate validation, fallback, slot release,
Arrow conversion, tracking ring, invalidation and cancellation paths.

The PG preload must not link libduckdb. Before engine invocation, use
the fixed absolute installation path under pkglib_path. Load once in
the backend via RTLD_NOW and RTLD_LOCAL. No search path, GUC, or SQL
chooses this filename. Resolve a versioned C interface, verify the ABI
and structure sizes before publishing any pointer. Pass only plain
values including validated limits and immutable Arrow buffers. Keep
code mapped for backend lifetime. Never load for discard, planning or
EXPLAIN. A missing or incompatible provider must error before output
and allow a subsequent retry. Preserve the registered adapter's build
and isolation. No C++ exceptions across the ABI or longjmp across C++.

Use an independent replica prefix and an explicit runner option. Run
the unchanged ABMNH workload with H using this provider and all other
cells keeping the same PG and Neon binaries. Preserve the original
plugin measurements and report the first-query transfer cost. Include
backend mapping evidence before and after the first query. Keep worker
and memory limits, xact state, targeted regressions and CI install
separate. Roll back by discarding the dedicated prefix and reader.

### Design 5 follow-up, portal permissions and startup limits

A real replica continued to return cached rows after a table privilege
was revoked and replayed between DECLARE and FETCH. A role check alone
cannot implement the stricter contract of this provider. Keep PG's
initial check and call ExecCheckPermissions again on the bound report's
original range table and permission records before each ExecutorRun,
including a resumed portal. Fail the fetch before further output. Keep
the per-row role checks and existing native and registered controls.
Compare against a valid column-only grant and revoke both before
first use and between fetches. Check revocation has reached the reader.

The PG17 custom variable mechanism can warn and silently restore a
default during conversion of a startup placeholder. Reject invalid
numeric resource limits before conversion, including slots and ring
capacity. Reject leftover unknown private placeholders when reserving
the two namespaces. Keep PG units and parsing. Check both installation
paths independently. No new PG patch, privileges or fallback.

PostgreSQL 17 does not acquire a fresh transaction snapshot for FETCH.
An independent reproduction of the direct FETCH showed that the local
catalog cache can still contain the previous ACL. Even a diagnostic
query on the cursor connection can hide this. On entry to a bound
report, process queued invalidations before rechecking permissions.
Keep the original executor snapshot for user data. An independent
monitor checks replay and privileges. The reporting connection must
issue FETCH directly. Preserve old data in a still-authorized portal
and observe the new version in the next statement.
