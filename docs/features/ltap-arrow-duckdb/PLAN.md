# Phase three follow-up

The user selected Arrow + DuckDB and requested sequential implementation
and tests in priority order on the designated ECS. Preserve earlier C and
guard controls on tmp/ltap3-column-cache. Start at ef4200a plus the reviewed
[cache increment](../ltap-replica-cache/PLAN.md) (tree 87dde09f0e30b9e16055a06a9088ac9aab879456).
Leave local drafts and ltap2 alone. No push or deployment.

* USER LOCKED. P0 first, PG snapshot SQL, local Arrow, DuckDB, preaggregation,
  changed-page refresh, TP impact and independent recoverable publication.
* DERIVED VERIFIED. Gitlink and separate clean source and pg_config agree
  on PG17.5 1e01fce. Use private builds
  of pg_duckdb 1.2.3 and DuckDB 2.0.1. The prior fastest provider uses C.
* ARCHITECTURE ACCEPTED. [Designs 1–5](../../rfcs/2026-12-21-ltap-arrow-duckdb.md)
  and [gates](VERIFICATION.md). Reopen on any visibility counterexample,
  missing path, unsupported ABI, budget violation or failed comparison.

| Work | State | Owner and scope |
| --- | --- | --- |
| E1 | DONE | Engine worker. Private C/C++ report and installer, Arrow scan, V1 |
| E2 | DONE | Test worker. SQL regression, paired ablation, CI and instructions, V1–2 after E1 |
| E3 | DONE | Cache worker. Concurrent replay under DuckDB, tests and instructions, V3 after E1–2 |
| E4 | PARTIAL | Mixed worker. Replica-only setup and 60-second trials. Passed with the bounded fixture, Q4. Open writer at 256 MiB and fillfactor 30 met the 96 gates in L6b. The original 32 MiB setting failed V4 and Q3 |
| E5 | DONE | Engine worker. Backend instance reuse and ABHU rotations, V1–2 |
| E6 | DONE for prompt retries | Engine and workload workers. Deferred loading addressed the first barrier. Earlier repeat failures remain in V4. Both prompt-retry comparisons passed in Q3 and Q4 |
| B | PARTIAL | Publication worker. Passed B4, B8, B9 and B10 on both platforms. Method selection among the [outstanding gates](../ltap-incremental-publish/PLAN.md) remains open, V5 |
| S1 | DONE | SQL worker. Independent admission and per-reader refresh checks, V6a |
| S | PLANNED | SQL and resource workers. Expand admitted shapes and cost routing, multitable cache, types, quotas and concurrency after P0, V6 |
| I | BLOCKED | Lead and independent verifier. Local integration checks complete. L6b qualifies one open writer profile. The original V4 and Q3 failures and publication decisions remain open, V7 |

Design 1 covers E1–3 and measurement. Re-review changes to admission,
resource ownership and publication separately before implementing them.
Each increment includes permanent regressions and dedicated PG17 selection.

### S1 admission qualification

Independent review approved two additional deferred-provider cases on
the existing installed ABI. This is a test of the current scope with
distinct non-superuser PG backends. Keep routing and lock semantics
unchanged. V6a requires the configured limit and actual advisory lock
owners, both private images, checked original results, evidence for
every accelerated execution and an unambiguous native result without
engine notices on saturation. At one slot, require reuse after CLOSE
within the original transaction and after abort. At two slots, hold
two portals, exercise the third backend, advance replay, check original
rows and show each reader refreshing only changed groups before hits.
A failure reopens the design. Concurrent portals do not prove parallel
engine execution or a total memory bound. Gate both cases in the existing
PG17 deferred suite and record the outcome separately from throughput.

## P0 mixed workload follow-up

USER LOCKED. Resolve the long-transaction interference, improve replay
waiting and repeat mixed workload acceptance on the designated ECS.
Keep the temporary branch and prior changes. No push or merge.
DERIVED VERIFIED. The pre-change tree is 0713f7e0e95046aa5fc2e1cf4a3c3d962420b4eb.
PG17.5 is pinned at 1e01fce. The provider and the SQL workload are
unchanged. ARCHITECTURE ACCEPTED. See the
[mixed workload RFC](../../rfcs/2026-12-22-ltap-mixed-qualification.md)
and [matrix](VERIFICATION.md#p0-mixed-workload-requalification).

| Work | State | Owner, dependencies and gates |
| --- | --- | --- |
| Q1 | DONE | Mixed worker after review, combined profile, evidence, negative checks and CI, Q1–2 |
| Q2 | DONE with held-writer failure | Lead after Q1, serial fresh ECS acceptance, Q3–4 |
| Q3 | DONE | Lead and independent verifier, cumulative checks and disposition, Q5 |

## Open writer on the primary

USER LOCKED. Continue optimizing long transactions on the newly designated
ECS. Keep Arrow and DuckDB. Preserve the temporary branch and drafts.
DERIVED VERIFIED. Start from tree 76f2143db94c04e6c3de442460212382f3d190ca
on ef4200a, PG17.5 1e01fce. The prior Q4 pass involved early release.
The Q3 pressure failure remains. ARCHITECTURE ACCEPTED.
See the [open writer RFC](../../rfcs/2026-12-22-ltap-held-writer.md)
and [acceptance matrix](VERIFICATION.md#open-writer-on-the-primary).

| Work | State | Responsibility and dependencies |
| --- | --- | --- |
| L1 | DONE | Mixed worker after review. Explicit primary profiles, evidence validation, permanent tests, CI and instructions, L1–2 |
| L2 | DONE with hot gate failure | Lead after L1. Fresh serial ECS controls, qualification and cost analysis, L3–4 |
| L3 | DONE | Lead and independent verifier after L2. Integrated tree and replay, L5 |

### L6. Reduce space reserved for updates

USER LOCKED. Same open writer and designated ECS. DERIVED VERIFIED.
The first six valid L3 trials support the cache hypothesis. The hot
layout reserves over ten times the original initial heap. In the first
L4 block A1 and B1 produced 378.73 and 378.72 WAL bytes per commit
while M1 produced 313.60. The corresponding ingestion rates of 4.805,
4.846 and 3.684 MB/s raise a risk under the unchanged lower limit.
Complete and retain the entire L4 trial.

ARCHITECTURE ACCEPTED. Add one explicit v6 `ff30` layout, keeping 256
MiB primary buffers. Preserve the same evidence fields, seven waits,
service builds and replica settings. Only the new option changes
initial fillfactor. This is parameter selection within the
[open writer design](../../rfcs/2026-12-22-ltap-held-writer.md).
Require a new application of the complete qualification matrix.
Reopen on a correctness counterexample or a performance failure.

| Work | State | Responsibility and dependencies |
| --- | --- | --- |
| L6a | DONE | Mixed worker after review. Add ff30 to both layout maps, generalize the initialization check to exact named values, wrong-layout negatives, CI and driver guide |
| L6b | DONE | Lead after L4 and L6a. New private checkout and all four rotations, independent of L4. Retain L3–4 and verify with L5 |

L4 failed all six sustained WAL byte-rate comparisons. L6b passed
the original 96 comparisons and the additional checks. Use the
[qualified layout](VERIFICATION.md#l6-qualification-with-ff30) only
within the observed scope. The first lever was keeping the working
set in primary buffers. Reserving space on the heap also reduced
cross-page updates and WAL. The experiment establishes no fixed bound
on retained versions. Before expanding the deployment scope, measure
the working set through the intended maximum retention interval,
including repeated writes at the intended concurrency, recovery of
space after commit and actual durability settings.
