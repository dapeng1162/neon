# Phase three follow-up

## Integration status

The local integration into `ltap2` includes the opt-in experiments and
the [P0 measurements](VERIFICATION.md#p0-execution-on-linux-x86-64).
The code at `2fa8a01` passed the publication, shared cache and joint
matrices. **Long-transaction capacity remains open** and prevents
overall performance acceptance. No deployment or change to production
defaults is part of this integration.

## Open issue C1 for sustained writes with a low XID

**Status** — Open since 2026-12-22. No safe maximum transaction age
has been established for this workload.

Reproduce with the [capacity driver](../../../test_runner/performance/README.md#retained-versions-and-page-reuse)
on a disposable PG17.5 tenant. Hold one assigned XID in the same
database for 1800 seconds, run 16 pgbench clients at scale one with
fillfactor 30 and execute the prepared replica report every 500 ms.
Keep the 300, 900 and 1800 second observations, including actual
transaction overlap, visibility and post-commit space reuse.

* **Primary throughput.** With 256 MiB of shared buffers, the heap
  exceeded the buffer budget by minute five. TPS fell from 25460.4
  to 346.4 between the opening and closing five seconds. All 3600
  timed reports hit the pending image. VACUUM recovered space on
  572 sampled pages and later updates reused 49. See the
  [eligible diagnostic](VERIFICATION.md#c1-default-profile).
* **Replica cache.** In the last 16 GiB attempt, 1293 timed pending
  hits were followed by 2307 bypasses. All rows matched. The first
  post-commit read reported overflow. This establishes lost history
  by release. The initial trigger is unknown. Preserve the fallback
  to a scan under PG visibility when history cannot be proved.
* **Evidence limits.** None of the 16 GiB runs qualified. The
  [first](VERIFICATION.md#first-large-buffer-run) and
  [last](VERIFICATION.md#final-large-buffer-reproduction) triggered
  disk eviction. The [second](VERIFICATION.md#second-large-buffer-run)
  missed a scheduled report and failed teardown. Retain all failures.

**Next investigation.** Separate retained-version and index work
from page fetches using the [primary diagnostics](../../ltap.md#diagnosing-retained-versions).
On the first bypass capture the reason, relcache invalidation state,
snapshot bounds and the replay ring head and reader position. Use
enough disk for the data, WAL, layer creation, compaction and test
logs without triggering eviction. Keep application transactions intact.

**Close when** a fresh full run passes the
[original gates](VERIFICATION.md#p0-capacity-and-coexistence) with
no teardown error, missed slot, unexpected cache action or incorrect
result. Each interval and the closing five seconds must retain at least
80% of opening TPS. Verify the writer's release, replay, balances,
VACUUM and actual page reuse. Preserve the earlier failures and
recheck both performance baselines for any change to the execution path.

## Development history

Work started on `tmp/ltap3-column-cache` at `ef4200a` plus the reviewed
[cache increment](../ltap-replica-cache/PLAN.md) (tree 87dde09f0e30b9e16055a06a9088ac9aab879456).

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
| I | DONE for local integration | The 60-second L6b profile is bounded. C1 remains open for full performance acceptance. |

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
This work was first evaluated on the temporary branch.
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

## P0 capacity and coexistence

The four P0 items were completed before local integration.
DERIVED VERIFIED. Start from f6d92b93 on
ef4200a with the same PG17.5 gitlink and service controls.
[Measurement design](../../rfcs/2026-12-22-ltap-capacity-and-publication.md)
and [matrix](VERIFICATION.md#p0-capacity-and-coexistence).

| Item | State | Responsibility and dependencies |
| --- | --- | --- |
| C1 | OPEN, CAPACITY FAILED | [Default diagnostic](VERIFICATION.md#c1-default-profile) complete, three ineligible large-buffer attempts including the [last reproduction](VERIFICATION.md#final-large-buffer-reproduction) |
| C2 | DONE | Four rotations, both restart profiles and [physical candidate](VERIFICATION.md#c2-results-and-candidate) reviewed |
| C3 | DONE | Shared suite, BPS negative checks and ABPS timing independently accepted after [memory and visibility review](../../rfcs/2026-12-22-ltap-shared-arrow.md) |
| C4 | DONE | All [joint cells](VERIFICATION.md#c4-results) reviewed with the private reader and eight-page recovery reference |

C2a ACCEPTED after independent review before measuring C2. A file for each physical group
incurs both fixed footer costs and repeated Parquet row group costs.
The current [writer](../../../test_runner/fixtures/ltap_publish.py)
splits fully materialized lists every 128 rows, reusing the size of a
streaming cursor. Estimate the cost independently with the same
PyArrow schema and defaults, using a 6500-row sorted synthetic list,
240-byte repeated strings, changing every 64th key from key one.
At 23 rows per heap page, a 128-row cap gave 98705 bytes for one
file and 142700, 105448 and 99732 bytes for 8, 32 and 128 pages
per file. A 1024-row cap gave 43769, 98962, 50731 and 44883 bytes.
These estimates do not include real tuple placement, catalog commits,
storage or retries.

Compare a bounded 1024-row cap with the original batch size at 32
pages. Eight pages still carry high file overhead. A 128-page group
risks recopying most of a small table even for a local update. Changing
the page width of an existing source in place violates registration.
Changing the writer batch size is local to the new file. It leaves
the schema, state, recovery and CAS unchanged. The candidate consumes
at most 1024 input rows per temporary Arrow batch, in addition to
the already materialized group. No new compression or sorting. Retain
the 128-row default and the streaming export contract. Reopen on an
incompatible reader or a measured regression.

C1 REOPENED. In the initial unprepared run, 127 timed reports used
the pending cache and the next one took 2223 ms with bypass. This
prevented the next scheduled execution. The reader waited 2068 ms
on a getpage for pg_statistic_relid_att_inh_index (2696), while a
primary read waited 1054 ms. A 30-second smoke had completed. Keep
the failed attempt. ACCEPTED after independent review. Isolate repeated planning by preparing
the same no-argument SELECT once and executing it at each original
time. This uses the supported generic plan without weakening the PG
snapshot, permission or result checks. Requalify from the start.

C1b ACCEPTED after independent review. The prepared test has reached 300 seconds. At that
observation 600 scheduled pending hits had completed. The accounts
heap grew from 45514752 to 294404096 bytes. Heap reads reached 115601.
Getpage wait time across the primary grew by 3822.708 seconds. The
measured heap alone now exceeds 256 MiB. Try one isolated 16 GiB
primary with the same layout and load. At the opening rate about
45 million retained 164-byte updates would consume about 7 GiB
before history, index, catalog and buffer overhead. Size the trial
above that estimate on the dedicated 61 GiB machine. This is a
diagnostic upper bound. A larger pool cannot remove visibility checks
or reclaim a retained version. Do not recommend this size by default.

C2 REOPENED before formal measurement. An explicit zero-LFC
configuration was rejected under the fixture's global no-LFC mode.
Enable fixture configuration and validate that the actual primary
still uses zero. The next smoke registered the correct snapshot ID
but returned the wrong full row set. Starting an endpoint for every
cut plus a retry took longer than the 2 s interarrival period. The
third target was selected more than six seconds into the stream.
A later items change could already be visible. Keep the failure.
ACCEPTED after independent review. Capture each complete cut immediately after the corresponding
acknowledgement in the source worker, before issuing the next change.
Run publication separately against this exact target on every retry.
Use a harness-only target from the existing verified cut path and keep
parent, history, GC, durable boundary and lease revalidation. Retain
the default advance API for other callers. Never use a guessed WAL
offset. Compare the exact independent external rows as before.

C2 D REOPENED. With verified targets, the double-read smoke reached
36617.038 ms, beyond 30 s. The publisher created fifteen static
endpoints for the initial cut, six pairs of reads and one retry.
The last pair alone took over 12 s to start, read and tear down.
ACCEPTED after independent review. Retain the last accepted static endpoint as the next parent
and reread it at the stored cut on every attempt. Open a new
candidate endpoint, read both tables in full and stop the old
endpoint only on acceptance. Discard a staged candidate. Never use
previously returned rows as the old input. Keep the design limited
to the two-cut control, with at most two active historical endpoints.
This avoids starting a second PG service for a cut that is already
open. Parallel startup still duplicates that work and would affect
CPU and traffic. Releasing both endpoints is the rollback.

C4 REOPENED during smoke. The publisher selected a later event's
contents on update five. The Pageserver spent 158, 5229, 9792,
15933 and 26029 ms on the first five static base backups, with
zero wait for the requested LSN. Most of this elapsed before
the SLRU blocks were collected. Each commit adds CLOG work. In the
default in-memory layer these reads can involve many scattered
records. Enabling on-demand SLRU download alone can still require
the same CLOG segment during startup.

ACCEPTED after independent review. Use the same verified source cuts for I and J as in C2.
Reduce checkpoint_distance to 8 MiB on every joint tenant to flush
the Pageserver's in-memory layer earlier, sorting the delta by key.
Check the effective configuration. Measure base backup and start
cost as well as the elapsed WAL decode. If the new startup or
compaction work breaches the gates, retain that result and reopen.
No server default, tenant outside this test, source workload, client
count, report schedule, overlap requirement or deadline changes.

C4 startup smoke passed after the two changes above. Keep the
8 MiB distance confined to the five joint arms. Record TP costs
with all three services running before selecting a configuration.
C2 uses the unmodified tenant checkpoint setting. Both retain their
original deadline and each matrix has its own two pure TP controls.

C1b REOPENED. After freeing 11.47 GB of disk space, the second run
completed the 5 and 15 minute observations but missed a scheduled
report near minute 20. The first bypass preceded the miss by more
than 15 minutes. Preserve the failure. Independent review accepted
one unchanged reproduction to check for recurrence and obtain the
post-commit and reclamation evidence if possible. Capacity remains
unqualified across the series. No pooling of partial intervals,
selection of a best run or extension of the 200 ms launch allowance.

C1b CLOSED with failures. The last reproduction obtained a complete
diagnostic trace including post-commit overflow and page reuse.
Disk pressure invalidated the invocation. The elapsed throughput
and report-action gates also failed. No further identical trials
are planned. Provision a larger test volume before requalifying.
Keep one specific diagnostic for the initial fallback and analyze
retained versions on the primary independently of reader cache hits.
No change to application transactions, defaults or retention policy.

P0 implementation and the four experimental evaluations are complete.
C1 prevents overall performance acceptance. Neither local integration
nor a successful offline replay constitutes production approval.
