# LTAP baseline

## Scope and baseline

Run phase one of the requested LTAP redevelopment plan. The exit criterion
is repeatable standard builds and benchmarks with falsifiable acceptance
tests and recorded boundaries. Integration testing is authorized in an
isolated environment. Stop after independent verification. No commits,
push, production changes, custom kernel, new format or phase-two prototype.

The fixed project and pre-phase baselines coincide at
`ltap2@b3df668d9093a4daf601b6da6b990c0fa6ea3e7c`. Its parent
`5165b52` differs only in contributor instructions. Local planning drafts
and desktop metadata are excluded. The PG17 gitlink and
[version table](../../../vendor/revisions.json) specify 17.5
`1e01fcea2a6b38180021aa83e0051d95286d9096`. Use standard release
with testing enabled and PG14–17 headers. Reuse no binaries from the old
LTAP branch.

## Requirements and decisions

| ID | Source | Decision or requirement | Falsifier or review trigger |
| --- | --- | --- | --- |
| B | USER LOCKED | Standard Neon TP, throughput, tail, WAL and Pageserver ingest | Missing samples, unobserved ingest, modified build or incompatible formats |
| Q | USER LOCKED | Aggregate, join, sort and window workloads, cold and warm, same snapshot | Different read point, wrong route or unverified cache state |
| C | USER LOCKED | Hot updates, append, duplicates, large fields, concurrent DDL, deterministic interleaving | A race depends on sleep or checks only final counts |
| V | USER LOCKED | Per-commit visibility, per-table SI and 30 s upper bound as the future external target | Late, stale, partial or missing results pass |
| G | USER LOCKED | Clean reproducible entry and CI with deliberate errors | Missing required checks or silently skipped paths |
| D1 | ARCHITECTURE ACCEPTED | [RFC v1](../../rfcs/2026-12-18-ltap-baseline.md) chooses local RC and a bounded online publication experiment | Stronger freshness needs, engine limits or changed failure semantics |
| D2 | DERIVED SUPERSEDED | Standby export and import failed after concurrent replay. See the [counterexample](VERIFICATION.md#standby-snapshot-counterexample) | Replaced by D3 |
| D3 | ARCHITECTURE ACCEPTED | [Revision 2](../../rfcs/2026-12-18-ltap-baseline.md) retains an active PG statement snapshot, using the same WAL and Pageserver controls | Snapshot, route or replay evidence changes |

## Tasks and delivery

One reversible test-only change includes the RFC, current architecture,
tests, gate and operating instructions. Removal requires no data migration.

| Task | Status | Owner and dependency | Scope and tests | Re-evaluate when |
| --- | --- | --- | --- | --- |
| Design | DONE | Lead and independent reviewer | RFC v2 and [matrix](VERIFICATION.md) | Counterexample or scope change |
| Read and visibility controls | DONE | PG worker after design | Regression and fixture modules, Q/C/V/N | Snapshot, route or measurement semantics change |
| Standard TP | DONE | PG worker after design | Performance module, B | Load, counter or topology change |
| Gate and integration | DONE | PG worker and lead after design | Runner, CI, docs, G and all scenarios | Build identity or selection changes |
| Independent acceptance | DONE | Verifier after self-tests | Full delta from baseline, I | Any effective delta or failed required test |
