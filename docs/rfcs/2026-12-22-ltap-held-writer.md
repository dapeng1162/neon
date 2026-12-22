# Accommodate an open writer on a PG17 primary

Created on 2026-12-22

## Summary

Test an explicit deployment profile for mixed reporting with a real
unresolved writer in the same database. Budget primary buffers for the
retained working set and leave space on frequently updated heap pages.
Keep the [previous profiles](2026-12-22-ltap-mixed-qualification.md)
and their results. No default changes.

## Motivation

With a writer open in the original stress run, throughput deteriorated
even with a native replica. PG17 ComputeXidHorizons accounts for an
assigned XID even when a backend has no active query snapshot. The
fixture keeps updating 100000 accounts in this interval. Old versions
cannot be pruned normally. Once pages leave the 32 MiB primary buffer
pool, a read may need to fetch a page from the Pageserver. A move to
another heap page can also require index work and more WAL. Test these
two effects separately. No claim of a constant space bound follows from
a fixed duration.

## Proposed implementation

Expose explicit version 6 layouts on the deferred, steady, prompt retry
driver. Hold the writer for both windows. Apply the selected primary
settings to all five arms, keeping the replica configuration separate.

| Layout | Primary shared buffers | pgbench initialization fillfactor |
| --- | ---: | ---: |
| original | 32 MiB | default 100 |
| buffers | 256 MiB | default 100 |
| hot | 256 MiB | 10 |

At scale one a low initial fillfactor reserves room for multiple new
versions per account. With roughly six accounts per 8 KiB page and about
seven updates per account, most updates might stay on the same page.
This is a sizing hypothesis. Measure the actual size and HOT rate.
Only initialization changes. Keep pgbench's original simple updates,
reads, history inserts, client count, seed, WAL and durability settings.
The fillfactor also applies to the small branch and teller tables, which
the simple update workload leaves untouched. No forced prewarming.
Check effective settings, relation options and initialization command.
Use the original cache-disabled primary and 32 MiB, 256 MiB LFC replica.

For M, N and H, the same low-XID transaction inserts the marker before
the short stream. Observe its PID, assigned XID and pinned horizon
across both windows. At READ COMMITTED require the higher committed
row alone before the short stream, between streams and after the timed
stream, before COMMIT. Commit only the test connection after timed
writes. Require a fresh replay fence, both rows, the same idle backend
with no XID or xmin, an advanced observer horizon and the resolved
report. Reuse the seven prompt barriers, replacing release with a held
checkpoint between streams. Check actual LSN, clock and statement
ordering. Require all 120 steady reports to overlap transactions and
every H mixed and steady report to use the original pending image.
Preserve A and B as pure TP. No probe, replica or reader in those arms.

Bracket steady writes with account update, HOT, cross-page, dead tuple
estimate, heap and index size, block read and hit counters. Record
endpoint-wide Neon getpage wait time and request counts, including
other backends. Check raw completion counts and counter consistency.
Record layout, provider and writer policy in the manifest and each cell.
Reject incomplete or mislabeled runs and retain legacy replay semantics.
An error invalidates the trial. Close test connections and discard the
tenant. No changes to WAL, recovery, PG, report routing or cache code.

## Alternatives and limits

Early release covers a different workload. Cancelling a client, ignoring
an assigned XID or advancing the pruning horizon could corrupt semantics.
Moving the transaction to another tenant loses the common visibility
test. A larger cache alone may leave cross-page WAL high. Lower fillfactor
alone expands the footprint before the first update. Quantify the memory
and initial space cost before recommending either setting.

This profile applies to a new disposable workload. A real shared buffer
change requires a restart and host memory headroom. A fillfactor change
on an existing relation does not redistribute existing rows. Restoring
its prior option also leaves the physical layout in place. No automatic
rewrite, DDL against user tables or transaction timeout is proposed.
Longer retention, large databases, different update distributions or
maintenance may require a different budget. Roll back the experiment
by omitting the layout flag and using fresh test tenants.

## Definition of done

Use the [held writer matrix](../features/ltap-arrow-duckdb/VERIFICATION.md#open-writer-on-the-primary).
Distinguish a qualified configuration from the original 32 MiB verdict.
