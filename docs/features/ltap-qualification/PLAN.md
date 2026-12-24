# LTAP scale, recovery and production qualification

## Scope and baseline

USER LOCKED, design and implement phase four of the LTAP redevelopment plan.
The requirements below carry the scope of scale, recovery and production
qualification from sections 1, 3 and 4.
Design, implement, test and independently assess. The user authorized
a local commit after review. Push, production deployment and compute
provisioning remain out of scope. Preserve user drafts and
.DS_Store. Branch ltap2, no staged changes at entry. Fixed reference
b3df668d9093a4daf601b6da6b990c0fa6ea3e7c, stage entry
d5154438e537a9604162502007d34a2e55be9079. PG17.5 gitlink, nested HEAD
and version table match 1e01fcea2a6b38180021aa83e0051d95286d9096 despite
absent submodule registration. No installed test binaries at entry.

## Requirements and decisions

| ID | Required outcome and counterexample |
| --- | --- |
| R | Local statement RC under admission, memory, temporary file, cancel, DDL, lag, standby restart and primary replacement. Wrong result, wrong route, leaked slot or stale result after proven replay fails. |
| S | Keyless duplicates, partition movement, schema evolution, sharding and bounded large initialization and transactions. A partial bag, ambiguous source or lost sample fails. |
| M | Independent failure, catalog outage, compaction, expiry, orphan cleanup and pinned reads. Early deletion or no eventual collection fails. |
| J | Pure TP and all three analytical combinations, independent dual TP limits, SQL benefit and per-commit visibility at most 30 s. |
| O | Publish compatibility, capacity, monitoring, intervention and reversal. Separate unproven combinations and require independent acceptance. |

| Decision | Origin and status | Revisit |
| --- | --- | --- |
| Preserve the unbroken Y recovery chain and distinguish the old joint workload | DERIVED, source review in ltap_publish._history and ltap_coexist.Stream | Protocol or build changes |
| [Qualification RFC v2](../../rfcs/2026-12-23-ltap-qualification.md) | ARCHITECTURE ACCEPTED | New ownership, layout, writer, fault model or freshness requirements |

## Task boundaries

| Task | State | Dependencies and owner | Deliverables and gates |
| --- | --- | --- | --- |
| Replica | DONE | Design, pg_worker | Deferred replica regression and guide, R |
| Expanded tables | DONE | Design, pg_worker | Separate publication and maintenance fixture, tests and guide, S/M |
| Joint | DONE | Design, pg_worker | New coexistence profile, replay negatives and performance guide, J |
| Integration | DONE | Component contracts, lead | Mandatory driver, CI, architecture and operating guidance, O |
| Final acceptance | DONE | Entire diff, verifier | R/S/M/J/O, CI selection and independent replay, V |

The initial integrated review requested an interleaved commit during
export, readback after retiring both owners and recovery from a lost
expiry response. All three are now mandatory cases within S1/M1/M2.
A rejected H run exposed a stepped host clock. The reviewer approved
using Linux PG17's fixed pgbench epoch model for phase four only,
with separately recorded wall times and unchanged acceptance limits.
See [joint replay](../../../test_runner/performance/ltap-coexist.md#phase-four-joint-stream).

The user requested a new run on a replacement x86-64 ECS test host.
Both revisions were rebuilt on that instance against the pinned
PG17.5 with identical flags and dependencies. All gates ran again,
including the diagnostic isolation mutation, with the CI Pageserver
I/O backend. The evidence was copied back and independently replayed
separately from the AArch64 run.

DONE covers the qualification suite and the decision for the tested
configurations. Production use remains unqualified. See the
[ECS review and decision](VERIFICATION.md#ecs-independent-review-and-decision)
for outstanding deployment and merge conditions.

Each behavior ships with its tests and dedicated CI entry. Evidence,
blockers and retest conditions are in [VERIFICATION.md](VERIFICATION.md).
