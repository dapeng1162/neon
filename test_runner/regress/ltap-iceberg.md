# Incremental Iceberg destination controls

Use the [prototype dependency setup](../README.md#ltap-prototypes) with a
standard PG17 release testing build on an isolated host. The
[destination cases](test_ltap_iceberg.py) need the open-table Python
dependencies, DuckDB extension wheels and loopback networking. Run from
the repository root.

```sh
LTAP_INCREMENTAL=1 ./scripts/pytest -n 0 --reruns 0 -ra test_runner/regress/test_ltap_iceberg.py
./scripts/ltap_prototypes.py --suite open
```

The first command exercises three cases covering native reads, recovery
and compatibility. The second checks the separate [full-copy
control](ltap-open-table.md). Each test uses its own disposable SQLite
catalog and Moto S3 bucket. These controls cannot establish durable
service recovery or the online deadline. See the [verification
matrix](../../docs/features/ltap-incremental-publish/VERIFICATION.md).

## Publication and recovery

The [publisher](../fixtures/ltap_publish.py) implements the [single-cut
design](../../docs/rfcs/2026-12-21-ltap-incremental-publish.md). Register
one empty unpartitioned Iceberg V2 table named `ltap.items` with required
fields `id` (ID 1, int) and `value` (ID 2, string) and
`commit.retry.num-retries=0`. Preserve its UUID, the serialized source
registration and an exclusive random writer token outside the table.
Bootstrap assumes a trusted first writer.

1. Construct `Publisher(catalog, table_uuid, source, epoch)`. Call
   `load()` to resolve and validate the current head. An empty catalog
   table returns `None`.
2. Call `publish(base, lsn, pending, groups, anchor=anchor)` with complete
   rows for every affected page group. An empty list removes all rows
   from a group. Untouched groups retain their Parquet paths. A batch
   with no groups copies one group or creates an empty initial file.
3. One overwrite advances `main` using table UUID and base snapshot
   requirements. The summary references immutable version 1 JSON in
   `ltap/<batch>.json` and its SHA-256 digest. State binds the registration,
   destination, parent, batch, epoch identifier, LSN, full-XID anchor,
   pending full transaction IDs in decimal with their heap blocks, and
   group numbers with their live files. The loader checks linear ancestry
   and the complete live manifest mapping, including empty files.
   `State.sizes` reports each group's Parquet bytes from the manifest.
   Count changed paths to measure rewritten data, separately from
   metadata and transport overhead.
4. After a timeout, lost response or crash, reload the head before
   computing the next candidate. Reuse the confirmed pending state.
   Discard stale work and retain abandoned objects. Never advance from
   local staging or automatically rebase a failed commit.

The [loopback service](../fixtures/ltap_open_catalog.py) serializes commit
requests and checks the presenting writer against the current epoch.
The token travels over loopback HTTP and only its SHA-256 identifier
is stored in Iceberg. This fixture assumes a trusted host. Hand off with
`rotate(base, new_epoch)` and retain both tokens until the unchanged
source position and new epoch are confirmed by reload. Old writers are
fenced even if they reload the new base. Do not reuse an epoch.

Stop on unverified history, identity changes, schema evolution or invalid
state. Rebuild into a new table UUID. For rollback, stop publishing and
retain the last verified snapshot for readers accepting stale data.
Disable expiration, garbage collection and other writers throughout.
The full-copy and incremental formats use separate tables.

## Native reader and compatibility limits

The [native reader](../fixtures/ltap_open_reader.py) starts a separate
DuckDB process and attaches the REST catalog directly with no delegated
credentials. It receives the loopback endpoint and test S3 settings.
It reports the snapshot observed during each transaction using DuckDB
HTTP telemetry and a response header from the fixture. A new snapshot
requires a matching manifest-list request. A cache hit may repeat only
the previous verified snapshot. The caller checks the complete sorted
rows. Long reads repeat the scan and a self-join
after publication. New transactions and a new process must refresh.

The compatibility probe uses a separate ordinary Iceberg table. It
checks signed int32 boundaries, UTF-8, empty and trailing-space strings,
the implicit null default for an added optional field, and real position
and equality deletes. The [test-only manifest writer](../fixtures/ltap_iceberg_compat.py)
uses `list<int>` for field 135 per the [Iceberg
specification](https://iceberg.apache.org/spec/#manifests).
PyIceberg 0.12.0 emits `list<long>` by default, which caused an
INT32/INT64 error in DuckDB 1.4.4 with a populated equality-ID list.
Recheck the manifest writer and HTTP telemetry when changing versions.
The incremental path supports only the registered fixed schema and
data-file replacement. Non-null default evolution and merge-on-read
publication are outside that contract.
