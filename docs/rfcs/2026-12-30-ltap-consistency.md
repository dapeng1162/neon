# Testing live reads across independent LTAP publications

Created on 2026-12-30

## Summary and motivation

An atomic Iceberg snapshot per table can miss a whole acknowledged transfer,
even with the right total. Test whether a single complete WAL cut, physical
invalidation and PostgreSQL visibility suffice for a live read. Separately
test a proposed independent visibility rule. Both are disposable experiments
on synthetic data, with no changes to the server or public catalog format.

## Proposed implementation

1. Freeze the validated publisher states and live file maps once. Keep all
   ancestors and objects. On the registered primary after query invocation
   emit a synchronous WAL fence or sample a synchronous flush lower bound.
   Require the same system, database, tenant, main timeline and WAL history.
   Wait with a deadline for a complete Pageserver record X covering the
   lower bound and every M, within every configured Safekeeper's committed
   and flushed WAL. A fresh fence allows requiring X strictly after M.
   Check attached placement and generations, GC cutoffs and leases at M and X.
   Repeat the checks before returning, including original deadlines. Discard
   partial results on any failure. Destroy Static endpoints in finally and
   stop renewing on exit. Server grants expire by TTL. They cannot retain
   Safekeeper WAL. Retry the whole query on lag. Rebuild a registration on
   history loss. Keep Y single-shard and reject splits. Test the catch-up
   barrier separately on two stable shards using one stripe per page, a
   common complete record and individual leases.
2. Use one Static Compute, exact normalized checkpoint and one read-only RR
   transaction. Bind each fixed integer/text heap to its registration at X,
   including relation OID, relfilenode, schema and TOAST identity.
   Restrict test names and permit heaps without keys explicitly in this
   experiment. Retain existing keyed Y validation. For each (M,X] use
   ltap_wal with the persisted pending state, including earlier row WAL
   whose transaction subsequently only commits or aborts. Drop every
   touched group from the pinned Parquet inputs. Fetch each entire group
   once by CTID range, including empty results. Preserve duplicates.
   No latest-head refresh, publication wait or full heap fallback. Keep
   full-scan controls outside the reader. Record M, X, blocks, groups,
   files and executed range plans.
3. In a separate probe at an exact Static cut, inspect normal heap line
   pointers via pageinspect and decode pg_xact bits from materialized
   SLRUs. Use frozen and invalid flags and distinguish lock-only xmax
   from an updater, resolving MultiXact members with PG. Compare independently
   selected physical TIDs with PG, plus manually derived data. Test external
   values with PG detoasting and historical catalogs. Require evidence of
   the intended tuple states. Reject missing or ambiguous status, including
   unresolved subcommits. A difference refutes the proposed rule and must
   be recorded, never repaired using the oracle. Exercise real epoch crossing
   only in the existing disposable wrap suite.

## Alternatives, reliability and limits

A full Static scan provides a control but reads unchanged groups. A catalog
barrier adds dependence on publication progress. Pure business columns lack
MVCC history. A first experiment using existing pending plus WAL avoids new
storage formats. CLOG alone omits tuple flags, updater membership and online
snapshot state. An immutable recovered point can test a narrower hypothesis.
No new XID format, heap patch or CSN log is justified by this experiment.

Assume trusted local writers, retained immutable files, no migration or
concurrent schema changes in fusion, bounded WAL and XID windows and private
loopback superuser fixtures. No service, production permissions, online MVCC
equivalence, multi-shard fusion, or performance claims. Remove the test
entry points and discard their private tenants and prefixes to roll back.

## Definition of done

The [matrix](../features/ltap-consistency/VERIFICATION.md) requires path
evidence, failure controls, exact PG and independent results, and the
dedicated release suites with no missing or skipped cases.
