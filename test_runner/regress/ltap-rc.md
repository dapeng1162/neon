# LTAP replica SQL experiment

Follow the [prototype setup](../README.md#ltap-prototypes) to build the
standard testing binaries and a private PG17.5 installation with pg_duckdb.
The [PGXS installer](../../scripts/ltap_pg_duckdb.sh) builds against the
matching server headers. It inherits the PGXS release C++ flags and
the plugin's own compiler options. It clears the CI `COPT` setting only
for this third-party build. See [the ABI and permission checks](../../docs/rfcs/2026-12-18-ltap-prototypes.md#revision-2--build-the-extension-against-the-pinned-pg17-headers)
before changing the plugin or server version. Run the interactive suite
from the repository root with the private `POSTGRES_DISTRIB_DIR` selected.

```sh
./scripts/ltap_prototypes.py --suite rc
```

The [regressions](test_ltap_rc.py) start a disposable primary and a
separate read-only replica. Both preload Neon and pg_duckdb using
[DUCK_CONFIG](../fixtures/ltap_rc.py). Preloading requires a restart on an
existing primary and installs planner and executor hooks there too.
The primary registers the extension and creates a test login in the
configured DuckDB role. Grant this role only to trusted users in an
isolated installation without credentials.
External access, extension downloads and PostgreSQL scan workers are
disabled. The two cases use 1 MiB LFC. The suite also runs the separate
[mixed workload](../performance/test_ltap_mix.py) with and without LFC.

## Run a report

With the fixture tables and grants in place, connect as the analyst to the
replica on the expected tenant and timeline. Check the read-only and
recovery status. Set both options on that session.

```sql
SET duckdb.log_pg_explain = on;
SET duckdb.force_execution = on;
SELECT bucket, sum(amount * weight)
FROM sales JOIN rates USING (bucket)
GROUP BY bucket ORDER BY bucket;
```

Look for `DuckDBScan` in a standalone `EXPLAIN (FORMAT JSON)` and
`PGDuckDB/PostgresTableReader` notices for both tables in the actual
execution. A forced query may still run in PostgreSQL. The tests clear
prior notices and record accelerated, fallback and native executions
separately. Use `SET duckdb.force_execution = off` for native execution
of this report. On error, propagate it and end any aborted transaction.
Never reissue a partially consumed query at a different snapshot.

## Interpret the results

* `routes.json` records plans, replay target, rows and execution evidence.
  Native PG establishes the snapshot in a read-only repeatable-read
  transaction. The primary increments every sales amount. After replay a
  separate READ COMMITTED session must see sums 14 and 32. Only then does
  the original transaction run its first accelerated report. DuckDB and
  the subsequent native query must both return 10 and 28. After commit
  the same backend must accelerate the report and return 14 and 32.
  The catalog query must fall back.
* The analyst can read one view and lacks access to another view and
  a private table. Each denial must report SQLSTATE `42501` and the
  correct object both alone and when joined to the permitted view.
  The [PG17 adaptation](../../scripts/ltap_pg17.patch) asks PG to report
  permission failures during a full query check. The plugin retains
  its own refusal if a permission hook only returns false. The analyst
  must also be unable to write on the replica.
* `replay.json` covers replica-local READ COMMITTED. Declare a forward
  cursor, pause replay, commit changes to both tables and verify that
  another accelerated session still reads old totals. After replay an
  ordinary query in the cursor session sees new totals via native fallback.
  The first fetch still returns old totals via DuckDB. Closing the cursor
  allows the next statement in the same transaction to use DuckDB and see
  the new totals. A timed-out cross join must have begun scanning in DuckDB.
  A subsequent accelerated report must succeed on the same backend.

In pg_duckdb 1.2.3 an open portal keeps the executor nesting level
positive. The planner then declines to accelerate a new report. A plain
`EXPLAIN` inside an explicit transaction can also change the next route.
Keep plan probes in separate autocommit statements. This experiment makes
no primary freshness guarantee and does not qualify arbitrary SQL, row
security, foreign tables, views or mixed writes. Stop the disposable
endpoints and return to the original PG installation after testing.
