# Publishing a small table from Neon

Run the [prototype setup](../README.md#ltap-prototypes) with the standard
PG17 testing build and the open-table Python dependencies. From the
repository root run

```sh
./scripts/ltap_prototypes.py --suite open
```

No PG extension is needed. The [two integration tests](test_ltap_open_table.py)
use separate Neon primaries, SQLite catalogs and S3 buckets. Allow at least
60 seconds for the idle test. Run on an isolated test host with loopback
access. The local services use synthetic data and test credentials.

## Source and registration

The [publisher](../fixtures/ltap_open.py) supports a single unpartitioned
permanent primary table, `public.items(id integer PRIMARY KEY, value text NOT NULL)`,
and a single-row `public.item_progress(version bigint NOT NULL)` initialized
to zero. One serial writer increments the version in **every** transaction
changing items. For example

```sql
BEGIN;
INSERT INTO public.items VALUES (300, 'extra'), (301, 'new');
UPDATE public.item_progress SET version = version + 1;
COMMIT;
```

A write without this increment can remain invisible indefinitely. The
publisher enforces the [table size limits](../../docs/rfcs/2026-12-18-ltap-baseline.md#external-reads)
during export. Rate, per-transaction limits and writer exclusivity are
input assumptions. Use one PG primary, a fixed schema and no row filters.
There is no support for DDL, failover, external maintenance, concurrent
publishers or another writer to the same Iceberg table.

Before publishing, provision an empty unpartitioned Iceberg V2 table named
`ltap.items` with the publisher's `SCHEMA` and `commit.retry.num-retries=0`.
Register its UUID and the source identity returned by `source_snapshot`.
The latter includes Neon tenant, timeline, database, relation, physical
file and progress table identifiers. Preserve both values across retries.
The fixture provisions a disposable registration per test.

## Atomic replacement and failure handling

Call `Publisher(dsn, rest_catalog, table_uuid, source).publish()` to publish
once. Poll independently of source writes. The online test waits 250 ms
between attempts. Each invocation loads the REST head, takes a read-only
repeatable read snapshot, checks registration, and reads progress and rows
at that same snapshot. A named cursor streams batches of 128 rows to a
unique Parquet object with only the two business columns and their Iceberg
field IDs. A single snapshot atomically replaces all live data files and
records `ltap.source` and `ltap.version` in the snapshot summary. The commit
requires both the expected table UUID and the prior main snapshot, including
an absent main ref on first publish. Read live manifest entries when
replacing an empty version. Query planning can prune its zero-row file.

After interruption, a lost response or a rejected stale commit, invoke the
same method again. It reloads catalog state, returns matching progress or
re-exports from a new source snapshot. An existing snapshot must identify
the registered source and contain a nonnegative decimal `ltap.version`
in the format written by the publisher. Reject missing or malformed history
before export. Stop on unexpected identity, schema or progress regression.
Isolate and rebuild into a new destination if
continuity is uncertain. Never rebase an old export onto a new head.
Preserve old and abandoned objects. This experiment implements no GC.
To roll back, stop the publisher and readers and discard their disposable
test environment.

## External reads and evidence

The [REST fixture](../fixtures/ltap_open_catalog.py) implements configuration,
load and commit requests over HTTP. Apache PyIceberg's SQL catalog validates
requirements and conditionally updates its SQLite metadata pointer.
The repository's Moto fixture provides the S3 endpoint, region and test
credentials to the catalog, publisher and reader. The fixture disables
optional AWS checksum trailers because Moto 5.0.6 can store those bytes in
the object.

The [reader](../fixtures/ltap_open_reader.py) starts an independent Python
interpreter with DuckDB's HTTPFS, Avro and Iceberg extensions. For each new
transaction the Python client loads the REST head and binds its immutable
metadata URI to a DuckDB view. DuckDB uses `iceberg_scan` to read the
metadata, manifests and Parquet over S3. The probe checks the complete
result against the expected rows for the version in the REST response.
An open transaction repeats a scan and self-join across publication while
a second process observes the new version. A fresh reader also runs after
the source stops and the synchronous publisher exits. All reads here
explicitly accept the last published state, which can be stale. No client
requiring primary freshness should use this interface.

Snapshot isolation here depends on the client pinning the URI. Before
selecting an incremental publication design, verify the target engine's
native REST catalog client, including configuration, table loading, cache
refresh, transaction isolation and the 30-second visibility bound. Also
verify type and default-value handling, position deletes and equality
deletes. This experiment uses only complete replacements of a fixed schema.

Inspect `visibility.json` in the online case output. Bootstrap time is
separate. The four online commits overwrite the same 100 rows twice,
insert two rows and delete two rows. The second commit occurs while the
first export is reading. The last commit is followed by 60 seconds without
further source writes. Samples use the driver's monotonic clock from
successful commit to receipt of the first complete result from a new
transaction. The report includes observations, pending commits, breaches,
unavailable intervals and latency percentiles. Unavailable, incomplete or
late samples fail the test. This validates the measured local scenario.
It provides no guarantee for external catalog vendors, cloud storage,
maximum load, crash durability or recovery time. The REST client uses
its default transport on loopback. A service deployment would need
explicit network deadlines and an independent watchdog for stalled
publication or observation.
