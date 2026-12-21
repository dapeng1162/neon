# Guarded SQL execution on a read replica

Created on 2026-12-21. Phase three, design revision 2 for controlled experiments.

## Summary and motivation

The [prototype](2026-12-18-ltap-prototypes.md) accelerates a fanout report.
Its forced planner, tiny working set and short runs leave important questions
about visibility, authorization and throughput. Test one restricted engine
in a separate PGXS prefix, maintaining the [replica-local RC contract](2026-12-18-ltap-baseline.md#interactive-reads).
Keep the original prototype and the default installation intact. No server
ABI, WAL, heap, XID or recovery changes.

## Proposed implementation

Use the same checksummed pg_duckdb 1.2.3 and DuckDB 2.0.1 with LFC.
Preload on both endpoints, register on the primary, accelerate only on a
verified read-only replica. Scope the experiment to trusted roles on
disposable instances with external access and installation disabled.
Restrict even forced and DuckDB-specific entry points. Never grant users
the ability to change the policy. A dedicated engine on the other side
of a new SQL connection would lose the statement snapshot.

Classify the rewritten tree recursively by OID, including operators,
types and dependencies. Start with bounded integer filter, join,
aggregation and deterministic sort. Reject unproved multiplication and
accumulation bounds. Check validated constraints and keys rather than
planner estimates. For the first report use non-null bounded integers,
fact primary keys 1 through 65536, amounts 0 through 96, and unique
(bucket, weight) with weights 1 through 32. Retest with a larger proved
fact range. Use native plans for row security, views, locks, nested
execution, unverified types, functions or collations. Deny unsafe special
engine operations. Keep the primary native.

Try a copyable top-level CustomScan wrapper with the native root and
rewritten query. Preserve the native range table, permissions, locks,
role dependencies, costs and invalidation metadata. Choose the execution
plan in a per-portal copy before downstream ExecutorStart, rechecking the
endpoint, role, schema, parameters and quotas. Keep the original
QueryDesc snapshot. PG InitPlan must perform its privilege checks before
the engine prepares or binds. Never edit a shared cached plan. Test
generic and custom plans separately. Require actual scan evidence.
If this mechanism cannot preserve semantics, keep unsupported cases
native and reopen the decision before expanding it.

A soft refusal before initialization can select the native root in the
same statement. Propagate identity failures, denials, errors after
initialization, cancellations and partial-output failures. Never resubmit
SQL. Bound admission, threads, memory, temporary files and runtime.
Release resources on success, portal close, error and backend exit.
Start with PG scan workers off. Test real workers before enabling them.

## Alternatives, rollout and definition of done

Retain PG with and without LFC. Compare shared columnar data, independent
column storage and caching only if cold reads dominate. To roll back,
drain sessions, restore the normal preload configuration and restart
the isolated Computes with their original installation. Require the
[functional and performance matrix](../features/ltap-query-acceleration/VERIFICATION.md)
before any wider deployment.
