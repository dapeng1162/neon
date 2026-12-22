"""Single-shard publication at the declared row and logical byte limits."""

from __future__ import annotations

import os
import time
from typing import TYPE_CHECKING

import pytest
from fixtures import ltap_source
from fixtures.ltap_online import run_online

if TYPE_CHECKING:
    from pathlib import Path

    from fixtures.ltap_open_catalog import Catalog
    from fixtures.ltap_publish import Publisher
    from fixtures.neon_fixtures import Endpoint, NeonEnv, NeonEnvBuilder
    from psycopg2.extensions import cursor

pytestmark = pytest.mark.skipif(
    os.getenv("LTAP_BOUNDARY") != "1" or os.getenv("LTAP_INCREMENTAL") != "1",
    reason="requires the dedicated incremental boundary suite",
)
target = ltap_source.target

MAX_BYTES = 10 * 1024 * 1024
MAX_CHANGE = 100 * 1024


def _seed_boundary(env: NeonEnv) -> Endpoint:
    primary = ltap_source._seed(env)
    primary.safe_psql("""
        TRUNCATE items;
        INSERT INTO items SELECT i, repeat('x', CASE WHEN i<=100 THEN 508
            WHEN i<=9960 THEN 1050 ELSE 1049 END) FROM generate_series(1,10000) i
    """)
    assert primary.safe_psql("SELECT count(*), sum(4 + octet_length(value)) FROM items") == [
        (10000, MAX_BYTES)
    ]
    return primary


def _change(cur: cursor, rows: dict[int, str], version: int) -> tuple[int, dict[str, int | str]]:
    # DELETE the first 100 keys and INSERT replacements with different keys.
    # All other updates replace a 512-byte image with another 512-byte image.
    first = 1 if version <= 4 else 10001
    keys = range(first, first + 100)
    value = f"price {version}".ljust(505, ".") + "元"
    if version == 4:
        operation = "delete"
        sql = "DELETE FROM items WHERE id BETWEEN 1 AND 100"
        args: tuple[object, ...] = ()
    elif version == 5:
        operation = "insert"
        sql = "INSERT INTO items SELECT i,%s FROM generate_series(10001,10100) i"
        args = (value,)
    else:
        operation = "update"
        sql = "UPDATE items SET value=%s WHERE id BETWEEN %s AND %s"
        args = (value, first, first + 99)

    # Both CTEs share the statement snapshot. RETURNING gives the affected
    # images, while the sibling SELECT sees the original rows on PG17.
    cur.execute(
        f"""WITH changed AS ({sql} RETURNING id, value)
            SELECT 'before',id,value,4+octet_length(value) FROM items WHERE id BETWEEN %s AND %s
            UNION ALL SELECT 'affected',id,value,4+octet_length(value) FROM changed""",
        (*args, first, first + 99),
    )
    ack = time.monotonic_ns()
    result = cur.fetchall()
    before = sorted((key, val, n) for source, key, val, n in result if source == "before")
    affected = sorted((key, val, n) for source, key, val, n in result if source == "affected")
    assert before == [(key, rows[key], 512) for key in keys if key in rows]
    assert len(affected) == 100
    if operation == "delete":
        assert affected == before
        for key in keys:
            del rows[key]
    else:
        assert affected == [(key, value, 512) for key in keys]
        rows.update(dict.fromkeys(keys, value))

    old_size = sum(item[2] for item in before)
    new_size = 0 if operation == "delete" else sum(item[2] for item in affected)
    assert old_size + new_size == (MAX_CHANGE if operation == "update" else MAX_CHANGE // 2)
    live = sum(4 + len(v.encode()) for v in rows.values())
    assert live == (MAX_BYTES - 51200 if operation == "delete" else MAX_BYTES)
    assert len(rows) == (9900 if operation == "delete" else 10000)
    return ack, dict(
        operation=operation,
        rows=len(affected),
        old_bytes=old_size,
        new_bytes=new_size,
        live_rows=len(rows),
        live_bytes=live,
    )


def test_ltap_boundary(
    neon_env_builder: NeonEnvBuilder, target: tuple[Catalog, Publisher], test_output_dir: Path
) -> None:
    initial = [
        (key, "x" * (508 if key <= 100 else 1050 if key <= 9960 else 1049))
        for key in range(1, 10001)
    ]
    assert sum(4 + len(value.encode()) for _, value in initial) == MAX_BYTES
    run_online(neon_env_builder, target, test_output_dir, _seed_boundary, initial, _change)
