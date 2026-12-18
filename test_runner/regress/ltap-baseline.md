# LTAP read controls

Use the [PG17 baseline entry](../README.md#ltap-baseline) for the full
suite. The four [read tests](test_ltap_baseline.py) use local PG sessions
and synthetic data. See the [scope](../../docs/ltap.md) for the limits of
this evidence.

## Query workload

The fact table contains IDs 1 through 8,192, a bucket equal to ID modulo
32 and an amount equal to 17 times ID modulo 97. The dimension maps each
bucket to the MD5 of its decimal text. Group sums and the dimension join
are unordered multisets. The sort breaks amount ties by ID. Window sums
advance in ID order within a bucket and the result is ordered by ID.

For each query, clear unpinned buffers on the 32 MiB replica with LFC
disabled. The cold plan must read shared blocks. The immediate repeat
must show shared hits and zero shared reads. Inspect the executed plans
in `plans.json` under the case output directory. OS and Pageserver
caches are outside this control.

The result check runs separately. A single read-only RC statement runs
two tagged scans with `UNION ALL` under one active execution snapshot.
Both branches run native PG in this baseline. Check each pair against
independent Python expectations and verify recovery state, port, tenant
and timeline from the statement itself. Send the same aggregation to
the primary and require route rejection despite equal rows. All queries
are nonempty. The [standby snapshot counterexample](../../docs/features/ltap-baseline/VERIFICATION.md#standby-snapshot-counterexample)
explains why a token transferred to another session is unsafe here.

## Interleaving and visibility

At each catch-up barrier, write a transactional logical message in its
own autocommit statement on the primary. Require the replica to replay at
least the end of that message, strictly past the prior flush position.
This provides a complete record boundary even if an idle primary has
flushed just part of a WAL record.

Disable parallel execution and open a forward-only cursor on the two
branches, with no outer sort or shared data materialization. Fetch both
rows of the first branch, then commit 32 transactions that each update
one hot key and append an event. After replay, fetch the reference
branch. Each branch samples the live replay position on every row.
Require the first positions to precede the marker and the second ones
to reach or pass it. Both branches must return the initial duplicate
rows with 64 KiB external text. Keep a separate single-scan cursor open
across the same writes, fetching one old row on either side of replay.
The next RC statement sees all 34 rows. Substituting those new rows into
the earlier comparison must fail.

An independent reader on the primary then blocks an ALTER TABLE until
the test observes its PID as the blocker. Check the new column's default
on all rows after replay.

For the [visibility probe](../fixtures/ltap.py), pause and confirm replay,
then commit changes to tables A and B, A only, and both again. Each table
has two balances that must equal the negative and positive table version.
Stale reads leave the five samples pending. Resume replay and poll fresh
autocommit queries. Only a complete validated version can cover earlier
commits in the same table's contiguous source history.

`visibility.json` records monotonic nanoseconds per table from COMMIT
acknowledgement through query completion, including the deliberate pause.
The report tracks the first covering version, outstanding samples, breaches
and unavailable intervals. Nearest-rank percentiles and maximum use only
observed samples. Missing and late samples both fail the check. The
deterministic detection test exercises the exact deadline and one
nanosecond over it without waiting in real time.
