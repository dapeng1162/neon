# Restart the catalog and object service independently

Run the [phase three setup](../README.md#ltap-phase-three) on Linux
x86-64 or AArch64. Keep the standard PG17 release prefix and the
testing build of ltap_wal. Use a disposable, isolated test environment
with loopback networking, no cloud credentials and a fresh output path.

```bash
./scripts/ltap_object_store.sh "$work/storage"
PYTHONPATH="$work/python" LTAP_WEED="$work/storage/weed" \
  ./scripts/ltap_phase3.py --suite restart
```

The [installer](../../scripts/ltap_object_store.sh) verifies the pinned
SeaweedFS 4.07 archive before extraction. For offline use set
`LTAP_WEED_ARCHIVE` to the corresponding local release tarball.
The [regression](test_ltap_restart.py) starts a local S3 endpoint and
a separate Iceberg REST process backed by SQLite. It uses throwaway
test settings. It never connects to an existing object store.

The first snapshot includes an unresolved page. A handoff rewrites one
file and keeps that page pending. Kill the catalog, reopen its SQLite
database, then kill and restart just the object process over the original
volume and filer directories. Check the actual snapshot, files and rows
after each restart. Reject a stale writer at the current head. Resolve
the pending page on a COMMIT-only advance and query it from a fresh
DuckDB process after stopping Compute. An assertion on child exit,
process identity or data visibility fails the test. Inspect service.log
in the test's objects directory on failure.

All services are local. The three Safekeepers and the writer use sync
writes. This test covers process death and leaves power failure,
disk loss and remote service failover unqualified. Discard the test
directory and tool installation after the processes have stopped.

The suite runs two independent profiles. The original eight-page
group uses the default 128-row cap. A 32-page group starts with
`Publisher(..., batch_rows=1024)`. Only the integers 128 and 1024
are accepted. This option bounds temporary Arrow batches while
encoding an already materialized page group. It leaves the streaming
export limit and the source registration unchanged. The regression
reads the actual Parquet footers, verifies a byte-for-byte handoff
copy across both process restarts and resumes with the default
128-row writer. Only the group containing the resolved update is
re-encoded. The same snapshot can contain both row group sizes.
Changing the number of heap pages per group still needs a new
registration and destination.
