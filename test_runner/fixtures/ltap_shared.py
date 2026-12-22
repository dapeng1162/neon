"""Fixed PG17 standby and evidence for the optional cross-session Arrow cache."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

from fixtures.ltap import catch_up
from fixtures.ltap_guard import replica_settings, schema
from fixtures.ltap_rc import require_replica
from fixtures.utils import USE_LFC, query_scalar

if TYPE_CHECKING:
    from psycopg2.extensions import cursor

    from fixtures.neon_fixtures import Endpoint, NeonEnv

_SHARED = re.compile(r"LTAP shared generation=(\d+) saved=([01]) evicted=([01])\s*$")


def shared_trace(cur: cursor) -> dict[str, int]:
    notices = [n for n in cur.connection.notices if "LTAP shared" in n]
    if not notices:
        return {}
    (notice,) = notices
    m = _SHARED.search(notice)
    assert m, notice
    return dict(zip(("generation", "saved", "evicted"), map(int, m.groups()), strict=True))


def warmup(primary: Endpoint, replica: Endpoint) -> None:
    # Cross the nextXid range reserved at bootstrap after each startup.
    with primary.cursor() as writer, replica.cursor() as monitor:
        writer.execute("""DO $$ BEGIN FOR i IN 1..1025 LOOP
            INSERT INTO warmup VALUES(i); COMMIT;
            END LOOP; END $$""")
        catch_up(writer, monitor)
        require_replica(monitor, replica, 256 << 20)
        assert query_scalar(monitor, "SHOW neon.running_xacts_overflow_policy") == "wait"
        assert query_scalar(monitor, "SHOW ltap.track_pages") == "on"
        assert query_scalar(monitor, "SHOW ltap.replica_reports") == "on"
        assert int(query_scalar(monitor, "SHOW ltap.slots")) == 2


def replicas(
    env: NeonEnv,
    *,
    groups: int | None = 8,
    page_slots: int = 65536,
    verify: bool = False,
) -> tuple[Endpoint, Endpoint]:
    """Use groups=None to exercise the startup default without passing the GUC."""
    assert USE_LFC
    primary = env.endpoints.create_start(
        "main",
        config_lines=[
            "shared_buffers=256MB",
            "synchronous_commit=on",
            "neon.max_file_cache_size=0",
            "neon.file_cache_size_limit=0",
        ],
    )
    primary.safe_psql_many(
        [
            "CREATE ROLE ltap_analytics NOLOGIN",
            "CREATE ROLE analyst LOGIN IN ROLE ltap_analytics",
            "CREATE ROLE peer LOGIN IN ROLE ltap_analytics",
            *schema(),
            "ALTER TABLE fact SET (fillfactor=90, autovacuum_enabled=false)",
            "GRANT SELECT ON fact, weights TO analyst, peer",
            "CREATE TABLE warmup(i int) WITH (autovacuum_enabled=false)",
            "INSERT INTO fact SELECT i,i%32,i%97 FROM generate_series(1,65536) i",
            "INSERT INTO weights SELECT i%32,i/32+1 FROM generate_series(0,1023) i",
            "ANALYZE fact",
            "ANALYZE weights",
        ]
    )
    settings = [s.replace("pg_duckdb", "ltap_replica") for s in replica_settings(env)]
    if groups is not None:
        settings.append(f"ltap.shared_groups={groups}")
    replica = env.endpoints.new_replica_start(
        primary,
        config_lines=[
            *settings,
            "shared_buffers=32MB",
            "synchronous_commit=on",
            "neon.max_file_cache_size=256MB",
            "neon.file_cache_size_limit=256MB",
            "neon.running_xacts_overflow_policy=wait",
            "ltap.replica_reports=on",
            "ltap.track_pages=on",
            f"ltap.page_slots={page_slots}",
            "ltap.slots=2",
            f"ltap.verify={'on' if verify else 'off'}",
        ],
    )
    warmup(primary, replica)
    with replica.cursor() as monitor:
        assert int(query_scalar(monitor, "SHOW ltap.page_slots")) == page_slots
        assert query_scalar(monitor, "SHOW ltap.verify") == ("on" if verify else "off")
        if groups is not None:
            assert int(query_scalar(monitor, "SHOW ltap.shared_groups")) == groups
    return primary, replica
