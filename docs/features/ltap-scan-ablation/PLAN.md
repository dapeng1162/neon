# LTAP scan cost experiments

The request is to locate the main bottleneck and try a local column cache,
including Arrow, in isolation before considering a merge. Freeze the
[previous experiment](../ltap-query-acceleration/VERIFICATION.md) at
`34382592fdb6302efa7bfc5a173e54546b3fc38f`. Keep `ltap2` at `0ffd47b`.
Only the benchmark may cache data. No production routing, binary, extension,
storage format, or freshness contract changes.

## Design 1

The old large run is invalid. A clue worth testing is that the 177 MiB
fact heap exceeds a 64 MiB LFC and 32 MiB of shared buffers. PostgreSQL
can recycle a small bulk-read ring on sequential scans. Directly measure
how many page requests survive a scan. Vary LFC capacity alone before
attributing cost to tuple conversion. Distinguish remote page handling,
heap reads, aggregate input, and the 32-fold join expansion. Do not add
overlapping CPU and wait counters as if they partitioned wall time.

[Lakebase, sections 6 and 7.4](https://www.vldb.org/pvldb/vol19/p4385-pandis.pdf)
motivates reusable parsed columns and selective replacement. [Hermes,
sections 3 and 4](https://www.vldb.org/pvldb/vol18/p2334-milkai.pdf)
motivates measuring the cost of merging a small change separately from
loading the stable base. Here PostgreSQL resolves visibility. Do not
infer a PG snapshot from an LSN, use a page bitmap as a complete change
feed, or feed uncommitted WAL into an external reader.

Use one synthetic read replica at a time. For the plugin and native paths
use distinct roles on the same schema with identical table privileges,
a quiet source and replica-local read committed. Preserve the two-table
report and independent expected rows. Test a native query that reduces
each table to sums per bucket before multiplication. The rewrite relies
on the exact non-null integer bounds and inner join of this fixture.
It is not a general optimizer rule.

In a separate read-only repeatable-read transaction, extract both tables
using binary COPY and build process-local Arrow columns. Compare repeated
reads, a DuckDB in-memory table loaded from those columns and the same
algebraic rewrite. Compare representations only within the same engine
version. Report build and reuse separately. Never route a PG statement
through those cached rows. A controlled, known-key change on the primary
tests rejection of stale rows and the cost of refresh. The writer supplies
the affected IDs only in this test. Verify against the new PG snapshot.
Drop memory and connections at the end of each case. No cross-session
authorization, crash recovery, real change capture or transparent RC hit
is claimed. See the [matrix](VERIFICATION.md) for acceptance and exclusions.

## Work items

| ID | State | Scope and dependency |
| --- | --- | --- |
| S1 | DONE | Database worker after design review. Replica, paths, counters and aggregate control |
| S2 | DONE | Column worker after design review. Extraction, local alternatives and change control |
| S3 | DONE | Lead after S1/S2. Closed runner, data checks, CI, comparisons and independent review |
