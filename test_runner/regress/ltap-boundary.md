# Online publication at the proposed row and byte limits

Follow the [phase three setup](../README.md#ltap-phase-three) with
standard PG17, the testing build of `ltap_wal` and the pinned Iceberg
and DuckDB dependencies. Use a disposable local environment without
cloud credentials. Run separately from the smaller
[incremental workload](ltap-incremental.md).

```bash
PYTHONPATH="$work/python" ./scripts/ltap_phase3.py --suite boundary
```

The runner enables both `LTAP_BOUNDARY=1` and `LTAP_INCREMENTAL=1`.
Expect one passing PG17 `test_ltap_boundary` in the JUnit report.
The [test](test_ltap_boundary.py) uses one shard, three syncing
Safekeepers and one synchronous writer. The initial 10,000 rows contain
100 × 512, 9,860 × 1,054 and 40 × 1,053 bytes, totalling 10 MiB. Each
row includes a four-byte integer and the UTF-8 bytes of its text.
PostgreSQL and an independent expected table check these sizes.

The writer commits twelve times at least one second apart. After the
pinned reader closes, it commits once more and stays idle for at least
60 seconds. Each statement affects 100 rows. Commit four deletes the
first 100 keys and commit five inserts 100 new keys, each transaction
changing 50 KiB. Each of the eleven updates changes 100 KiB counting
both images. The statement checks the affected keys, values and byte
counts against the model using the original snapshot and `RETURNING`.

The [shared probe](../fixtures/ltap_online.py) interrupts the first
incremental publication after upload and verifies that the original
snapshot remains readable before retry. Timing starts at each client
acknowledgement and includes the interruption. It ends on completion
of the first fresh external DuckDB query covering that version. The
entire result must uniquely match a committed table. Check each WAL
interval against the previous cut and replay each published cut in a
separate Static Compute. The pinned reader must still see the initial
snapshot. A new reader must see the final snapshot after source shutdown.

Inspect `visibility.json` under the test output directory. It records
bootstrap duration separately, failure and retry times, logical byte
counts, cut positions, snapshot IDs, query completion times and the
first covering version for each acknowledgement. Require 13 observed,
zero pending and zero breaches of the 30-second per-commit deadline.
These results describe this workload at the
[proposed limits](../../docs/rfcs/2026-12-18-ltap-baseline.md).
Other data distributions and concurrent writers require separate runs.
Stop the isolated services before discarding the test directory.
