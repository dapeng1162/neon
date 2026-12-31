# Storage experiments

USER LOCKED. Complete S1–S5, “存储直读与统一持久化”, and run integration
on the specified remote host. Run through independent acceptance without
committing or pushing. Retain the existing consistency work and unrelated
local edits. Fixed project reference 5165b52, stage de8b218 plus the
[consistency changes](../ltap-consistency/PLAN.md). PG17.5 gitlink and
clean vendor source 1e01fce. No production cutover.

ARCHITECTURE ACCEPTED. [Design v1](../../rfcs/2026-12-30-ltap-storage.md).
Reassess on omitted WAL, divergent PG results, incompatible recovery,
permission races or unsupported storage interfaces.

| Work | Owner and reversible scope | Dependency | State |
| --- | --- | --- | --- |
| S1, S2 | Direct worker, reader and storage regressions | existing WAL and S3 decoder interface | DONE |
| S3 | Codec worker, isolated PG and recovery regressions | PG17 | DONE |
| S4, S5 | Lead, catalog and consumers, lifetimes, adapter and regressions | S1–S3 image contract | DONE |
| Integration | Lead and verifier, CI runner, documentation and measurements | all | DONE |

Each increment includes its module notes and permanent tests. See
[verification](VERIFICATION.md) for release criteria.

Acceptance covers the isolated v1 experiments, the split deployment and
the [on-host suites](../ltap-consistency/VERIFICATION.md#on-host-integration-on-2026-12-30).
The follow-up below covers the resident worker, catalog and explicit SQL.
Automatic replica routing and production approval remain open.

## Remaining storage boundaries

USER LOCKED. Complete the three remaining storage boundaries and integrate
on the designated remote host. Delete completed items from the task list.
No commit or push. Baseline de8b218 plus S1–S5 and previous integration,
pre-change file inventory 39b49e997331bbad750ed669f2516b367b6c7c4df5fb0a9e388d31d10b3613b3.
[Service v1](../../rfcs/2026-12-30-ltap-service.md) ACCEPTED.
Reassess if snapshot fencing, durable publication or exact recovery fails.

| ID | Scope and dependencies | State |
| --- | --- | --- |
| B1 | Batch scanner, Direct and differential tests | DONE (local and x86-64) |
| B2 | Resident service, catalog, object and cross-host tests using B1 | DONE (local and two-host gate) |
| B3 | Native import and recovery using B1 and B2 | DONE (local and x86-64) |
| B4 | Explicit replica SQL and shared analysis using B2 | DONE (local and x86-64) |
| B5 | Performance, CI, remote integration and independent review | BLOCKED (extended cold TP deadline) |

Approved adjustments to v1 after reproducing failures in integration.

* List the private prefix under the reacquired state lock and reread
  the live set on that connection before deleting. A disconnected
  collector must fail before deleting a successor's uploads.
* Carry the actual preceding WAL boundary in the batch result and pass
  it to historical fullbackup. Reject a missing predecessor or mismatched
  signals. The legacy single-request format stays unchanged.

See the [service evidence](VERIFICATION.md#resident-service) for local,
split-host and on-host scope. A local pass cannot close B5.

B5 exceeded the TP P99 limit on its first comparison. The independently
reviewed revision limits catalog connection reuse to each side of one
synchronous call. Maintain separate transactions, existing locks and
fail-on-disconnect behavior. Include connection counts and a disconnect
regression. Repeat service, both comparisons and the site gate where
reachable. Preserve the first result.

After the second P99 failure, independent review accepted worker-private
reuse of idle primary sessions and the S3 client. Verify idle backend
identity, fail on a lost backend, discard connections on error and
reattach without caching validation results. Keep all comparisons and
data checks unchanged.

The third TP comparison still exceeded the off P99 bound. Independent
review approved reusing HTTP connections per storage node in the
publisher. Preserve every validation, timeout and retry policy. Keep
the scheduling priority fixed. Count client creation and responses
separately. Rebuild all clients when the publisher reattaches.

Independent final review accepted the local functional and performance
results. The [replacement two-host run](VERIFICATION.md#two-host-gate)
closed B2. See the [on-host results](#replacement-host-on-2026-12-31)
for B5. Check the original host's isolated services before reusing it.
No merge or production approval.

## Review fixes

User requested verification and repair of review findings 1 through 8
against de8b218 plus the prior service worktree (32-file digest
725564ddc13a0a790d44e41356695be3c8a83779fd3442958b1f41d116b6de97).
[Handoff design](../../rfcs/2026-12-30-ltap-service-handoff.md).
B2–B5 results above predate the review repairs. Follow the
[revised results](VERIFICATION.md#review-fixes). Preserve
unrelated local files, exclude them from delivery and keep release
decisions separate from source review.

| Scope | Owner | State |
| --- | --- | --- |
| H1 Publication, GC, leases, service failure and peer | Service worker | DONE (local and x86-64) |
| H2 Replica SQL, engine protocol and cancellation | Statement worker | DONE (local and x86-64) |
| H3 Backup failure cleanup | Lead | DONE (local and x86-64) |
| H4 Delivery isolation, verification, CI and evidence | Lead and verifier | BLOCKED (extended cold TP deadline), hosted CI pending |

## Replacement host on 2026-12-31

The [replacement run](VERIFICATION.md#replacement-host-on-2026-12-31)
passed the two-host gate, 32 on-host functional tests and six SQL
comparisons. Public smoke checks count separately. Both four-arm TP
runs missed the first refresh deadline in the last SQLite cell.
The original three-arm suite also missed tick 2 in its final SQLite
cell. The [diagnosis](VERIFICATION.md#diagnosis-of-the-three-tp-deadline-failures)
identified repeated catalog reads on fresh backends and reconstruction
of the entire CLOG segment as major costs. Address both without
discarding validation, changing the controls or reading a different
snapshot. Repeat both protocols with the same gates.
Keep the earlier host's cleanup status separate. No new product
changes, commits or pushes are part of this validation.

## Refresh deadline repair

USER LOCKED. Design, implement and test the repair on the replacement
host. Exclude P2. Preserve local edits and do not commit or push.
Baseline de8b218 plus the reviewed tree in the December 31 verification
record. [Refresh design](../../rfcs/2026-12-31-ltap-refresh.md) ACCEPTED after independent review.
Reassess if reuse changes validation, history, fencing or recovery.

| Work | Owner | State |
| --- | --- | --- |
| R1 Shared source sessions, Direct and CI failure regression | Session worker | DONE |
| R2 Paired and shared history comparisons using R1 | TP worker | DONE |
| R3 Native image policy experiment | Lead and TP worker | DONE |
| R4 Remote integration and independent review | Lead and verifier | DONE (scoped checks) |

[Refresh results](VERIFICATION.md#refresh-repair-results-on-the-replacement-host)
cover the explicit profiles. B5 and H4 still require the original
cold comparison. Neither the one-second deadline nor the 20% limits
were relaxed. The original cold runs timed out and the image policy added
substantial background writes. Keep both optimizations opt-in.
See the next section for the subsequent cold and migration tests.

## Cold validation and converter relocation

USER LOCKED. Continue the outstanding storage checks on the replacement
host. P2 stays excluded. The preceding series was committed separately.
Use 020ee86 as the stage baseline. Preserve unrelated edits, no further
commit or push. [Boundary design](../../rfcs/2026-12-31-ltap-boundaries.md)
revision 6 ACCEPTED after independent review. The serial projection
still missed cell 9. Waiting for all four plans missed cell 12. Overlap
one plan with the parent check and two prefetches with the scan.
Use the original shared lock sequence within each cold request.
Reassess any change to identity, locks, read point, workload or
durable format. See the [matrix](VERIFICATION.md#boundary-matrix).

| Work | Owner | Dependency | State |
| --- | --- | --- | --- |
| C1 Simplify fresh identity reads, physical regression and notes | Direct worker | original Direct | DONE (functional) |
| C2 Reattach a converter across hosts, service regression and notes | Service worker | v2 catalog | DONE (local and cross-host) |
| C3 Cold comparisons, remote integration and independent acceptance | Lead and verifier | C1 and C2 | BLOCKED (cell 12 deadline) |
| C4 Hosted CI and original host checks | Lead | external access | BLOCKED (candidate unpublished, SSH timeout) |

[Final cold controls](VERIFICATION.md#final-cold-controls) passed
nine-cell service-tp and standalone storage-tp on the replacement host.
Both passed again in [reverse order](VERIFICATION.md#reverse-order-controls).
The extended LTAP_TP_PRIOR=1 rotation failed in its final SQLite cell.
Its repeat met the deadline with SQLite P99 20.018% above Off.
Keep the one-second limit and all original controls. Stop tuning the
catalog operation order. The [manual handoff](VERIFICATION.md#final-cross-host-run)
covered a fixed branch and surviving source, database and bucket.

## Follow-up on the cold reader and relocation review

Review the uncommitted revision 6 overlay on 020ee86. Preserve the
[boundary design](../../rfcs/2026-12-31-ltap-boundaries.md), validation
order and scope of the benchmarks. Leave P2 excluded. Limit this
repair to cleanup on errors, scope misuse and migration inputs.
See the [checks](VERIFICATION.md#review-hardening-matrix).

| Work | Dependency | State |
| --- | --- | --- |
| D1 Close failed planning connections promptly and reject reader misuse | C1 | DONE |
| D2 Make scanner selection consistent and validate the handoff early | C2 | DONE |
| D3 Integration and independent review | D1 and D2 | DONE |
