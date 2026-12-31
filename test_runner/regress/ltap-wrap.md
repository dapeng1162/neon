# PG17 epoch transition during Iceberg publication

The [wraparound regression](test_ltap_wrap.py) advances a fresh tenant
across a PostgreSQL transaction ID epoch. Use an isolated Linux host,
a disposable test directory with several GiB of free space, and the
[phase-three release builds and Python dependencies](../README.md#ltap-phase-three).
Keep the project PG17 source submodule checked out. A separate checkout
of the same commit can be selected with `LTAP_PG17_SOURCE`.

From the repository root, with `work` pointing at the directory
containing the phase-three Python wheels and `POSTGRES_DISTRIB_DIR`
pointing at the standard installation, run

```sh
./scripts/ltap_wrap.sh "$work/wrap"
PYTHONPATH="$work/python" POSTGRES_DISTRIB_DIR="$work/wrap" \
    ./scripts/ltap_phase3.py --suite wrap
```

The [installer](../../scripts/ltap_wrap.sh) copies the release prefix
and builds only the upstream PG17.5 `xid_wraparound` test module using
PGXS. The module deliberately jumps the XID counter and belongs only
in this disposable installation. The suite requires the testing build
of `ltap_wal` and enables both `LTAP_WRAP` and `LTAP_INCREMENTAL`. After
the endpoints stop, discard the private prefix.

The test advances in steps of at most 100 million IDs. It commits a row
after each step and verifies freezing in every database including
`template0`. Periodic checkpoints reclaim obsolete `pg_subtrans` segments.
Registration occurs about 8192 XIDs before wrap so the static checkpoint
can round up to the next 1024 boundary in the same epoch. The three
[physical publication](ltap-incremental.md) cuts must show

1. An old-epoch change that is still invisible and pending.
2. A committed next-epoch change in a different group, with the earlier
   transaction and page still pending.
3. The earlier writer committing without another heap change. The old page
   must still be selected and the pending set must become empty.

At each cut the test checks the [raw tuple selection](ltap-mvcc.md)
and static PG full scan against expected rows,
reloads publication state and opens a fresh native DuckDB client to verify
the exact snapshot and ordered rows. The publication stays inside the
existing unambiguous registration window. A successful crossing supplies
no evidence for a registration spanning half the XID space.
