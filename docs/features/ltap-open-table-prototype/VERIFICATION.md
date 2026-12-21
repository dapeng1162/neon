# Open table verification

Same [entry, topology and selection rules](../ltap-rc-prototype/VERIFICATION.md)
as interactive SQL. Run regress/test_ltap_open_table.py using a private
catalog, SQLite and Moto S3 on loopback. Python publisher and independent
DuckDB Iceberg reader. No TP binary changes. The new end-to-end measure
has no equivalent in either baseline. Apply the absolute deadline.

| ID | Mandatory test and falsifier | Status |
| --- | --- | --- |
| B | test_ltap_open_table. Named cursor, multiple Arrow batches, interleave write during export. One V2 snapshot per replacement, only business fields, independently expected rows. Hold an old read transaction across publication, repeat and self-join old, verify new transaction reads new | PASS |
| V | Same case. Verify bootstrap, then serial insert, update and delete transactions including multi-row, overwrites, single commit then 60 s with no source writes. Poll new external transactions while idle. Save every acknowledgement and completed observation with VisibilityProbe including pending, outages, nearest-rank P50/95/99/max and breaches. No missing, torn or regressing state and no latency over 30 s | PASS |
| F | test_ltap_open_retry. Abort before catalog, lose response after commit, stale base conflict, source identity or schema change, verify reload and idempotence. Stop source and publisher, fresh external process reads final complete snapshot. No orphan cleanup | PASS |
| G/I | Dedicated closed gate, environment and full delta checks as in 2A. Independent review from dc63d83 | PASS |

Use a fixed integer primary key and non-null text. Include a multi-batch
initial table and at least three measured online transactions spaced by
at least one second. Include a transaction changing 100 rows within the
[envelope](../../rfcs/2026-12-18-ltap-baseline.md#external-reads).
Time from successful COMMIT using one monotonic clock through full fetch
in a new reader. Include scheduling, upload, catalog and refresh. Save
reports on failure. Outages and unverified observations cannot pass.

## Design review

Revision 1 approved before implementation on 2026-12-18. Inspect actual
POST requirements for UUID and base ref including empty, force zero
commit retries, lose the HTTP response after success and reject a stale
commit with no history change. Require publication without further source
writes and continuous wall-time coverage during the idle interval.

## Local results on 2026-12-18

The [combined entry](../../../test_runner/README.md#ltap-prototypes)
used a clean checkout plus the phase changes, standard PG17.5 and
Python 3.11.6. The [pinned wheels](../../../scripts/ltap-requirements.txt)
were installed to a separate directory over the standard Poetry
environment. PyIceberg 0.12.0 used a SQLite-backed HTTP REST fixture
and a Moto 5.0.6 S3 endpoint. Fresh DuckDB 1.4.4 processes loaded the
signed HTTPFS, Avro and Iceberg extensions and queried immutable S3
metadata locations. The PG plugin was inactive in these cases.

### Online samples

The original integrated run completed bootstrap in 278.728 ms.
The reader made 42 new observations after bootstrap. All four versions
were individually observed. The final poll finished 60.020 s after
commit 4. The clock includes deliberate synchronization of the second
commit during the first export. The initial table had 300 rows.
The maximum live count was 302. The table-size limit was not stress tested.

| Version | Source change | Covering version | Latency (ms) |
| --- | --- | --- | --- |
| 1 | Update 100 rows | 1 | 1155.662 |
| 2 | Overwrite those 100 rows | 2 | 506.577 |
| 3 | Insert two rows | 3 | 286.344 |
| 4 | Delete two rows and idle 60 seconds | 4 | 162.771 |

P50 was 286.344 ms. P95, P99 and maximum were 1155.662 ms. There
were no pending commits, breaches or unavailable intervals. See
`visibility.json` for every acknowledgement, completed observation and
monotonic timestamp. The external long transaction and its self-join
kept all old rows while new transactions saw the replacement.

### Failure controls

* The first integration attempts exposed optional AWS checksum trailers
  in Moto objects and an implicit Avro extension download. The fixture
  now uses required checksums only. Preinstall and load all three wheels
  for offline queries.
* The original file replacement used scan planning, which can prune a
  zero-row file. After publishing an empty table and inserting again,
  the prototype failed the one-live-file assertion. Enumerating live
  manifest entries fixed that same test and the integrated run. The checks
  inspect business field IDs, row groups, row count and file count.
* A commit between progress lookup and opening the named cursor left
  both the earlier row set and progress visible in the same source
  transaction. Changing the source isolation to RC in a disposable copy
  made that same case fail at the first row (`v1` instead of `item-0`).
* Aborting after upload left the old catalog head. Dropping the HTTP
  response after the commit and retrying produced no duplicate version.
  A stale base lost the race to a newer publication. The HTTP requirements
  carried the expected UUID and previous main ref. The new history and
  rows survived retry. Identity, schema and progress errors stopped
  publication. After publishing the empty version and restoring two
  rows, the source stopped. A fresh process read version 7 and both rows
  with no publisher active.

The original self-test passed both cases with a 1185.982 ms
maximum and zero breaches. These results apply to the synthetic online
trial. The separate fault controls have no recovery deadline. No
independent catalog vendor, cloud S3, arbitrary PG writer or incremental
handoff has been qualified.

## Independent acceptance

On 2026-12-18 the reviewer reran both required cases as part of the
[combined 8/8 run](../ltap-rc-prototype/VERIFICATION.md#gate-and-independent-acceptance).
B, V, F, G and I passed locally. The independent fresh tenants produced
49 observations. Bootstrap took 847.058 ms. Latencies in commit order
were 1375.676, 1020.341, 763.312 and 776.015 ms. P50 was 776.015 ms.
P95, P99 and maximum were 1375.676 ms. There were zero pending commits,
breaches or unavailable intervals. Polling continued through 60.031 s
after the last commit. The original external evidence archive contains
the two `visibility.json` reports and the source isolation and empty-file
counterexamples.
The independent run confirmed the final shared fixture changes.
Hosted CI, human approval and production validation remain outstanding.

## Review of dec133d

Repeat B/V/F with the same workload, latency limit, idle period and
failure controls. Validate missing and malformed destination progress,
reader failure diagnostics and publication shutdown before the history
check. Pass the mock storage configuration to the child reader. Verify
G/I with [the integrated gate](../ltap-rc-prototype/VERIFICATION.md#review-of-dec133d).
The earlier evidence applies to the client-pinned reader only.

### Results on 2026-12-21

Both tests passed on the [x86-64 ECS build](../ltap-rc-prototype/VERIFICATION.md#ecs-results-on-2026-12-21)
and in an independent AArch64 run. The online tests exercised the same
two overwrites, insert and delete as the original run. All values are
milliseconds except the final idle interval. With four commits P95 and
P99 equal the maximum.

| Run | Commit 1 | Commit 2 | Commit 3 | Commit 4 | P50 | Max | Idle s |
| --- | --- | --- | --- | --- | --- | --- | --- |
| ECS first | 1161.176 | 648.968 | 274.628 | 286.411 | 286.411 | 1161.176 | 60.017 |
| ECS final | 1167.139 | 668.135 | 283.211 | 291.215 | 291.215 | 1167.139 | 60.018 |
| Independent | 1154.694 | 510.591 | 260.226 | 302.642 | 302.642 | 1154.694 | 60.038 |

No pending samples, breaches or outages were observed. The historical
implementation raised TypeError for missing progress and reported EOFError
on reader failure. With the same inputs the updated tests require an
unknown-history error without another catalog commit, and a reader error
identifying the command and exit status. Simultaneous injected foreground
and publisher failures previously surfaced the background exception.
The revised test retained the foreground failure and wrote the pending
sample and outage. Only a completed worker permits final history checks.

These results cover a Python client resolving one immutable metadata
URI per transaction. DuckDB scanned the objects, while Python managed
the REST lookup and pinned version. Native catalog and schema compatibility
still need [separate tests](../../../test_runner/regress/ltap-open-table.md#external-reads-and-evidence).
