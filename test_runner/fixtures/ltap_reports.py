"""Shared PG17 report controls and execution assertions."""

from __future__ import annotations

from typing import TYPE_CHECKING

from fixtures.ltap_cache import TRACE, configure, engine_trace, trace
from fixtures.ltap_guard import REPORT, compare_notices
from fixtures.ltap_rc import table_scans

if TYPE_CHECKING:
    from psycopg2.extensions import cursor

    from fixtures.ltap import Rows

EDGE = [(-2147483648, 0), (-2, 66), (0, 192), (2147483647, 32)]
PARAM = REPORT.replace("GROUP BY", "WHERE fact.bucket >= $1 GROUP BY")


def _reference(reader: cursor, mode: str = "delta") -> None:
    configure(reader, mode)
    reader.execute("SET ltap.verify=on")
    reader.execute("SET ROLE analyst")


def _check(
    reader: cursor,
    rows: Rows,
    action: str,
    sql: str = REPORT,
    mode: str = "delta",
) -> dict[str, int]:
    reader.connection.notices.clear()
    reader.execute(sql)
    assert reader.description and [x.type_code for x in reader.description] == [23, 20]
    assert reader.fetchall() == rows
    assert not table_scans(reader)
    compare_notices(reader.connection.notices, rows)
    actual, stats = trace(reader, mode)
    assert actual == action, (reader.connection.notices, action)
    if mode != "join":
        assert stats["products"] == len(rows)
    return stats


def _native(reader: cursor, rows: Rows, sql: str = REPORT) -> None:
    reader.connection.notices.clear()
    reader.execute(sql)
    assert reader.fetchall() == rows
    assert not any(TRACE.search(n) or "LTAP bound" in n for n in reader.connection.notices)
    assert not table_scans(reader)


def _report(
    reader: cursor, rows: Rows, mode: str, action: str, sql: str = REPORT
) -> dict[str, int]:
    reader.connection.notices.clear()
    reader.execute(sql)
    assert reader.description and [field.type_code for field in reader.description] == [23, 20]
    assert reader.fetchall() == rows
    assert not table_scans(reader)
    compare_notices(reader.connection.notices, rows)
    actual, stats = trace(reader, mode)
    assert actual == action, reader.connection.notices
    engine = engine_trace(reader, mode)
    assert engine["join_rows"] == stats["products"]
    if mode != "duck_join":
        assert engine["join_rows"] == len(rows)
    return engine
