"""Shared PG17 setup and execution evidence for the private report provider."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

from fixtures.ltap import catch_up
from fixtures.ltap_guard import SETTINGS, replica_settings, schema
from fixtures.ltap_rc import require_replica
from fixtures.utils import USE_LFC, query_scalar

if TYPE_CHECKING:
    from psycopg2.extensions import cursor

    from fixtures.neon_fixtures import Endpoint, NeonEnv

TRACE = re.compile(
    r"LTAP report mode=(\w+) action=(\w+) groups=(\d+) refreshed=(\d+) "
    r"batches=(\d+) max_batch=(\d+) events=(\d+) facts=(\d+) products=(\d+)"
)
FIELDS = ("groups", "refreshed", "batches", "max_batch", "events", "facts", "products")


def trace(cur: cursor, mode: str) -> tuple[str, dict[str, int]]:
    matches = [m for n in cur.connection.notices if (m := TRACE.search(n))]
    assert len(matches) == 1 and matches[0][1] == mode, cur.connection.notices
    return matches[0][2], dict(zip(FIELDS, map(int, matches[0].groups()[2:]), strict=True))


DUCK_TRACE = re.compile(
    r"LTAP DuckDB mode=(\w+) fact_rows=(\d+) fact_batches=(\d+) "
    r"weight_rows=(\d+) weight_batches=(\d+) join_rows=(\d+)"
)


def engine_trace(cur: cursor, mode: str) -> dict[str, int]:
    matches = [m for n in cur.connection.notices if (m := DUCK_TRACE.search(n))]
    if not mode.startswith("duck_"):
        assert not matches
        return {}
    assert len(matches) == 1 and matches[0][1] == mode, cur.connection.notices
    fields = ("fact_rows", "fact_batches", "weight_rows", "weight_batches", "join_rows")
    return dict(zip(fields, map(int, matches[0].groups()[1:]), strict=True))


INSTANCE_TRACE = re.compile(
    r"LTAP instance reused=([01]) kept=([01]) init_ns=(\d+) idle_bytes=(\d+)\s*$"
)


def instance_trace(cur: cursor) -> dict[str, int]:
    matches = [m for n in cur.connection.notices if (m := INSTANCE_TRACE.search(n))]
    assert len(matches) == 1, cur.connection.notices
    fields = ("reused", "kept", "init_ns", "idle_bytes")
    return dict(zip(fields, map(int, matches[0].groups()), strict=True))


def configure(cur: cursor, mode: str) -> None:
    cur.execute("SET statement_timeout='60s'")
    cur.execute("SET duckdb.log_pg_explain=on")
    if mode != "guard":
        cur.execute("SET ltap.report_mode=%s", (mode,))
        assert query_scalar(cur, "SHOW ltap.report_mode") == mode


def replicas(
    env: NeonEnv,
    *,
    limit: int = 65536,
    tracking: bool | None = True,
    slots: int = 65536,
    policy: str = "wait",
    populate: bool = True,
) -> tuple[Endpoint, Endpoint]:
    assert USE_LFC
    config = ["shared_buffers=32MB", "synchronous_commit=on"]
    primary = env.endpoints.create_start(
        "main",
        config_lines=config
        + SETTINGS
        + ["neon.max_file_cache_size=0", "neon.file_cache_size_limit=0"],
    )
    primary.safe_psql_many(
        [
            "CREATE EXTENSION pg_duckdb",
            "CREATE EXTENSION neon",
            "CREATE ROLE analyst LOGIN IN ROLE ltap_analytics",
            "CREATE ROLE regular LOGIN",
            *schema(limit),
            "ALTER TABLE fact SET (fillfactor=90, autovacuum_enabled=false)",
            "GRANT SELECT(bucket,amount) ON fact TO analyst",
            "GRANT SELECT ON weights TO analyst",
            "GRANT SELECT ON fact,weights TO regular",
            "CREATE TABLE warmup(i int)",
        ]
    )
    if populate:
        primary.safe_psql_many(
            [
                *(
                    f"INSERT INTO fact SELECT i,i%32,i%97 FROM generate_series({lo},{lo + 65535}) i"
                    for lo in range(1, limit + 1, 65536)
                ),
                "INSERT INTO weights SELECT i%32,i/32+1 FROM generate_series(0,1023) i",
                "ANALYZE fact",
                "ANALYZE weights",
            ]
        )
    settings = [
        *config,
        *replica_settings(env),
        "neon.max_file_cache_size=256MB",
        "neon.file_cache_size_limit=256MB",
        f"neon.running_xacts_overflow_policy={policy}",
    ]
    if tracking is not None:
        settings += [f"ltap.track_pages={'on' if tracking else 'off'}", f"ltap.page_slots={slots}"]
    replica = env.endpoints.new_replica_start(primary, config_lines=settings)
    with primary.cursor() as writer, replica.cursor() as monitor:
        # Pass the nextXid rounded up at bootstrap before measuring a clean
        # snapshot. Every arm, including the old plugin, pays the same setup.
        writer.execute("""DO $$ BEGIN FOR i IN 1..1025 LOOP
            INSERT INTO warmup VALUES(i); COMMIT;
            END LOOP; END $$""")
        catch_up(writer, monitor)
        require_replica(monitor, replica, 256 * 1024 * 1024)
        assert query_scalar(monitor, "SELECT count(*) FROM warmup") == 1025
        assert query_scalar(monitor, "SHOW neon.running_xacts_overflow_policy") == policy
        for name in (
            "max_connections",
            "max_worker_processes",
            "max_locks_per_transaction",
            "max_wal_senders",
            "max_prepared_transactions",
        ):
            assert query_scalar(writer, f"SHOW {name}") == query_scalar(monitor, f"SHOW {name}")
        if tracking is not None:
            assert query_scalar(monitor, "SHOW ltap.track_pages") == ("on" if tracking else "off")
            assert int(query_scalar(monitor, "SHOW ltap.page_slots")) == slots
    return primary, replica
