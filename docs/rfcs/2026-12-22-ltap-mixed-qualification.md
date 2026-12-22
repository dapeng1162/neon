# Bound the mixed workload's writer and replay waits

Created on 2026-12-22

## Summary

Qualify the standalone PG17 Arrow and DuckDB reader with the existing
busy snapshot checks followed by sustained reporting. Give the synthetic
writer a lifetime tied to the test that needs it. Use bounded prompt
polling for the two measured barriers and the other replica catch-ups in
this profile. Keep the original long-writer stress test and the isolated
diagnostics reproducible.

## Motivation

In the [previous experiments](../features/ltap-arrow-duckdb/VERIFICATION.md)
the driver alone kept an unrelated write open in M, N and H, including
after it had tested pending visibility. PG17 ComputeXidHorizons includes
a backend's assigned XID even with a null backend xmin. This can prevent
pruning. All three mixed arms lost about two thirds of primary throughput
while the writer remained open. The repeat replay observation also
included a fixed 5 ms delay after a single miss. Separate trials changed
one factor at a time. Neither tested the two changes together.

## Scope

Only the PG17 dedicated mixed driver, its evidence validator, permanent
negative tests and dedicated CI job change. A and B remain pure TP.
M and N run the native reader on the fixed and stage builds. H uses
the standalone replica provider on stage. All share the same PG
installation. The application determines its own transaction lifetime.
There is no cancellation, commit or rollback of another session, change
to MVCC, retention, WAL, replica feedback, default Neon or report routing.
The interval has no application freshness guarantee.

## Proposed implementation

Select the new version 5 with the explicit combination of
`--deferred --steady --prompt-retry --release-writer`. Bind the version,
profile and both policies to the manifest and every cell. Reject
incomplete mixes, inconsistent policies and evidence from other versions.
Retain v1–4 replay with their original checks and commands.

* On all mixed arms, use a new cold monitor and the same marker SQL.
  Reuse the prompt loop for both timed barriers and for warmup, initial
  image preparation, pending visibility, release and final catch-up.
  For the latter five preserve the pre-marker primary flush check.
  Read the LSN in a fresh statement. Stop at the first successful
  observation. Reject null, zero, noncanonical or regressing LSNs, SQL
  errors, cancellation and deadline expiration. Poll up to eight times
  including the first query before sleeping 5 ms between subsequent
  polls. Use one monotonic 20-second budget per wait, including the
  successful observation. Bound synchronous monitor SQL with a connection
  option. The budget rejects late completion. It cannot interrupt a
  blocked transport. Record per-poll LSN, timestamps, prior gap, requested
  sleep and client thread CPU per barrier. Keep setup and visibility
  checks separate from the two original timing intervals.
* The marker is emitted before its own commit. A reached marker covers
  preceding commits only. Check actual committed rows separately at
  READ COMMITTED. Preserve the low XID write and the higher committed
  write across all 10000 transactions. Require the original pending
  result, backend identities, plans and cache actions. Commit only the
  fixture's writer, immediately after this stream. From an independent
  observer check the same writer PID and XID before release and the
  idle PID, no XID or xmin, and observer snapshot xmin past the old XID
  after release. Reject ambiguous 32-bit versus full XID comparisons
  outside the fresh single-epoch fixture. Verify a fresh replay marker
  and both negative rows before the 60-second stream and again after it.
  Require the same reader and image, 120 scheduled overlapping reports
  with no refresh, and a resolved hit. On failure stop the test, close
  its connections and discard that tenant.
* In every arm verify that the two accounts observations bracket the
  timed stream, that its update delta matches the raw completion count
  and that its snapshot horizon advances. For mixed arms the initial
  accounts observation must also be past the old XID. Verify all
  barrier traces offline, bind them to actual targets and order, and
  report query counts, gaps and CPU alongside the original metrics.

## Alternatives and limitations

Keeping the extra writer open tests a real stress case and remains a
separate required comparison. Native M and N under the same pressure
distinguish a common slowdown from the extra cost of H. Comparing H only
to them would hide the impact on pure TP. An automatic transaction
timeout could abort application work and change results. Moving the
writer to another database would change the workload. A server wait API
would require new PG integration. A warmup query or a forced minimum
number of polls would change the cold or first-success observation.
Keep the two original elapsed time gates, including variation when the
first poll lands on either side of replay.

## Definition of done

Use the [closed comparison matrix](../features/ltap-arrow-duckdb/VERIFICATION.md#p0-mixed-workload-requalification).
A qualifying run needs all arms and all existing gates. No average
may offset a slow metric. Retain failures and keep the original
held-writer verdict distinct. Roll back by selecting the older explicit
profiles. No persistent state or binary format changes.
