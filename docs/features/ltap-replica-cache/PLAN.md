# Replica report acceleration

Run the user's three requested changes in priority order and ablate them
on the designated ECS. Continue on tmp/ltap3-column-cache at ef4200a
(guard at 3438259). Do not include the local plan edits or drafts. Leave
ltap2 unchanged pending qualification. See [design 2](../../rfcs/2026-12-21-ltap-replica-cache.md)
and [verification](VERIFICATION.md). No production rollout or format change.

| ID | Source | Acceptance |
| --- | --- | --- |
| R1 | USER LOCKED, applicable SQL preaggregation | Same report text, reduced products with identical ordered rows |
| R2 | USER LOCKED, local Arrow and large scans | Repeated RC report consumes cached Arrow batches, avoiding fact reads |
| R3 | USER LOCKED, changed pages | Real replay events, selective refresh after commit, no stale or torn answer |
| R4 | USER LOCKED, ECS ablation | Independent paths, comparable repetitions and raw measurements |
| D1 | DERIVED VERIFIED | v17 gitlink 1e01fce matches version table and separate checkout. Main submodule uninitialized. Pinned heap replay and private hooks as in RFC |
| D2 | ARCHITECTURE ACCEPTED | RFC design 2. Revisit on visibility counterexample, missing hook coverage, no cache hits or broken PG version assumption |

One integrated feature increment includes the private provider and its
cache, permanent regression, benchmark, runbook and CI. Work tree only.

| Task | State | Owner, scope and dependency |
| --- | --- | --- |
| Q | DONE | Kernel worker after review. Provider and guard integration, R1/V1 |
| C | DONE | Cache worker after review. Ring and Arrow batches, R2–3/V2–3. Shared interface agreed before coding |
| T | DONE | Lead integrates SQL regressions, CI and comparison runner with Q and C, R1–4/V1–4 |
| I | DONE | Independent review after Q/C/T, V5 |

Design 2 and the integrated implementation passed independent review
for the private PG17.5 experiment. The [evidence](VERIFICATION.md#final-evidence)
lists the remaining deployment and wider qualification limits.
