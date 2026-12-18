"""Shared configuration and route checks for the PG17 replica experiment."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from psycopg2.extensions import cursor

    from fixtures.neon_fixtures import Endpoint

# Use a fresh installation without stored secrets or external data sources.
DUCK_CONFIG = [
    "shared_preload_libraries='neon,pg_duckdb'",
    "duckdb.postgres_role='ltap_analytics'",
    "duckdb.enable_external_access=off",
    "duckdb.autoinstall_known_extensions=off",
    "duckdb.autoload_known_extensions=off",
    "duckdb.max_workers_per_postgres_scan=0",
    "duckdb.threads=2",
    "duckdb.max_memory=256MB",
]


def require_replica(cur: cursor, replica: Endpoint, lfc_bytes: int) -> None:
    cur.execute("""SELECT pg_is_in_recovery(), current_setting('transaction_read_only'),
                          inet_server_port(), current_setting('neon.tenant_id'),
                          current_setting('neon.timeline_id'),
                          pg_size_bytes(current_setting('neon.file_cache_size_limit'))""")
    assert cur.fetchone() == (
        True,
        "on",
        replica.pg_port,
        str(replica.tenant_id),
        str(replica.env.initial_timeline),
        lfc_bytes,
    )


def table_scans(cur: cursor) -> list[str]:
    """Match only the PG scans started by DuckDB in this execution.

    Enable duckdb.log_pg_explain and clear connection.notices immediately
    before executing the query.
    """
    return [n for n in cur.connection.notices if "(PGDuckDB/PostgresTableReader)" in n]
