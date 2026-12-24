# Sharded full-copy qualification

This PG17.5 fixture exercises [expanded tables](../../docs/rfcs/2026-12-23-ltap-qualification.md#expanded-tables)
with cooperative writers and readers. It never resumes or expires a
[physical publisher](ltap-incremental.md) history. The expanded source
uses a separate REST catalog, bucket and Iceberg V2 UUID per generation.

## Run

Use the [release testing setup](../README.md#ltap-baseline) on an
isolated Linux host without cloud credentials. Set `NEON_BIN` and
`POSTGRES_DISTRIB_DIR` to the testing binaries and standard PG prefix.
Run from the repository root using Python 3.11.

```sh
work=$(mktemp -d)
poetry run python -m pip install --only-binary=:all: --no-deps \
  --target "$work/python" -r scripts/ltap-requirements.txt
PYTHONPATH="$work/python" TEST_OUTPUT="$work/results" \
  poetry run python scripts/ltap_phase4.py --suite scale
```

The [four mandatory cases](test_ltap_scale.py) use separate tenants with
two Pageservers, one-page stripes, a primary, loopback REST with SQLite
and mock S3. DuckDB 1.4.4 loads the pinned Iceberg, Avro and HTTPFS
extensions in a new process. The reader checks the manifest actually
opened, orders the complete bag by all business fields and tests a
self-join on two independently selected 16-row prefixes. This bounds
join output even if every key is identical.

## Source and visibility

The [controlled source](../fixtures/ltap_scale_source.py) accepts a
permanent, keyless range root on integer `id` split at 25000 and two
heap leaves. Both `id` and text `value` are required. Each data or
schema transaction increments the table's bigint progress row. Every
tree DDL path must take the exclusive session lock in `Source.locked`
before its transaction. Registration and export use the shared lock
before taking their PG repeatable-read snapshots. A busy tree rejects
the attempt. The fixture requires a stable shard assignment. Online
movement, arbitrary DDL, uncoordinated writers, RLS and schema inference
are outside the experiment.

The [owner](../fixtures/ltap_scale.py) reads the complete source,
including the size preflight, under one snapshot. The cap is 120,000
rows and 64 MiB of four-byte integers plus UTF-8 payloads per image.
The preflight and ordered export both cost primary reads. Each
ordinary file contains at most 8192 rows in batches of at most 1024.
These limits are input guards. They give no latency, RSS or TP
interference guarantee. The scale case bootstraps 100,000 rows and
moves 10,000 in one transaction. A second connection changes values
without changing row count after the publisher reads progress and
before it opens the export cursor. A fresh external query must see
the entire earlier version. The next publication must expose the
later one. The case also rejects initial images above both limits
before admitting those sources. For the supported addition
of `rating integer NOT NULL DEFAULT 7`, stop the old publication,
register a new UUID with field ID 3 and verify a complete fresh query
before directing new reads to it. Pinned readers can finish on the
previous generation.

Keep `collection.txt`, `results.xml` and each `visibility.json`.
Initialization is timed separately. The latter file includes commit
acknowledgements, covering versions, fresh read completion, outages,
pending samples, P50/P95/P99 and maximum latency. Alert on an open
outage, pending commit or any latency over 30 seconds. A pending sample
fails qualification even before its deadline. A 503 on one catalog
must leave the peer advancing. Label old data as stale. The visibility
clock continues during retry, failure isolation and generation rebuild.

## Recovery, maintenance and rollback

* Resolve a lost commit response with `reconcile()`. Require the exact
  UUID, source, placement, snapshot, parent, attempt, version, content
  digest and live files. An old head cannot prove a timed-out POST has
  failed. Block further writes and cleanup on an unresolved outcome.
  If the owner is lost or the result stays ambiguous, retain the prefix
  and rebuild on a fresh UUID. Do not restart a second owner there.
* Use `publish(compact=True)` only for a multi-file head with unchanged
  source progress. It re-exports one file, checks the ordered input
  digest and atomically replaces the data. A pin covers the full
  `reader()` context, including worker shutdown. Publication can run
  alongside that pin. `collect()` rejects active readers or writers.
* After draining, `collect()` excludes new entrants, expires all
  noncurrent snapshots, reloads the sole reference and walks its
  manifests including empty files. Only this owner's unreachable data
  paths are eligible. If the expiration acknowledgement is lost,
  retain every file and block new reads and writes. Retry `collect()`
  only through the existing owner. It must confirm the exact
  post-expiry state before deletion. Preserve foreign files, metadata and any
  uncertain inventory. Historical reads of expired versions cannot
  be restored by rolling back the test code.
* A single process owns admission and pins every managed reader
  process. Owners cannot be copied, serialized or transferred to a
  different process. There is no distributed lease or persisted
  ownership. Never run collection with unmanaged readers, independent
  writers, historical query clients or another GC service.
* To hand off a frozen generation for independent reads, drain all
  activity and call `abandon()`. This permanently disables managed
  admission, publication, recovery and cleanup for the UUID. Preserve
  the entire prefix. The isolation test then stops the primary and
  checks both frozen tables using fresh standalone native readers
  through their still-running catalogs. For rollback stop
  admission, drain all child processes and stop the disposable services.
  Discard only the isolated test environment. No PG configuration or
  standard Neon format changes are required.
