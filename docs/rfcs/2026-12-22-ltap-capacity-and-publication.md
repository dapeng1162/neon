# Measure retained versions, publication alternatives and joint load

Created on 2026-12-22

## Summary

Extend the PG17.5 experiments on the [open writer](2026-12-22-ltap-held-writer.md)
and [incremental publisher](2026-12-21-ltap-incremental-publish.md).
Keep the existing profiles and their verdicts. Run only in new disposable
tenants, with separate source, build and data directories. No new PG
version, persistent format, replication protocol or production setting.

## Motivation

A minute of sustained writes cannot establish a retention limit.
The known fast report fits a single backend. A page group can amplify
sparse changes enough to cost more than a whole table. Measure retirement
of old versions, publication costs and concurrent operations independently.
Joint load must include actual executions of all three services.

## Capacity design

Keep one assigned low XID open in the same database on the ff30
primary. Use a continuous 16-client scale-one simple-update workload
with four pgbench worker threads, seed 42, plus authorized reports
on the same replica connection every half second. Observe elapsed
minutes 5, 15 and 30 in a single 30-minute retention interval.
Report the activity in each interval, rather than extrapolating a
one-minute sample or assuming the buffer pool is sufficient. Keep
the separate 60-second v6 qualification intact. A short CI fixture
runs the same control flow with smaller time intervals. Use explicit
timeouts, disk bounds, raw transaction times and per-client sequences.
A missed overlap or absent interval invalidates the observation.

Check the writer PID, horizon and actual marker visibility before,
during and after the interval. Only commit the fixture writer, after
the end check. Wait for replica replay, verify both markers, compare
rows and actual provider events, then measure ordinary VACUUM with
truncation disabled. Check stable file identity and live data.
Compare old versions and free space on sampled heap pages before
and after cleanup. Reapply updates and measure reuse and growth.
Keep autovacuum enabled. Separate cleanup, time to reuse and growth
from physical file shrinkage. A timeout or missing proof fails the
run. Close all fixture connections on error and discard the tenant.

## Publication and joint design

Compare full replacement, one physical cut, a two-cut difference
and logical decoding. Use fresh registration, independent Iceberg
reads, unchanged source operations and a single clock from COMMIT
acknowledgement through verified external visibility. Run serial
rotations. Count actual rewritten files and bytes, read work and
interference with TP. Preserve recovery and history checks, including
retained pages. A key-based control without an independently verified
recovery path cannot be chosen on latency alone.

Then compare pure TP, reports, publication and both together. Require
an independent reader, successful publication under real writes,
an overlapping accelerated report, and the same input transactions
under each configuration. Use fresh tenants and identical release
binaries across experimental arms. Record timings and counts. The
existing two baseline builds and per-metric gates remain in force.

## Alternatives and rollback

Never release a transaction early to improve throughput or drop failed
arms. Keep overflow and unavailable history as explicit diagnostics.
For joint load the published table, accounts and report inputs are separate
relations in the same database. These harnesses introduce no cross-table
snapshot contract. Disable by omitting the explicit drivers. The shared
cache needs a separate review before implementation.

## Definition of done

See the [P0 matrix](../features/ltap-arrow-duckdb/VERIFICATION.md#p0-capacity-and-coexistence).
