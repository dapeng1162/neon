"""Reuse only clean page groups during PG17 standby transaction replay."""

from __future__ import annotations

import os
from io import StringIO
from typing import TYPE_CHECKING

import psycopg2
import pytest
from fixtures.ltap import RC, Rows, catch_up
from fixtures.ltap_cache import configure, engine_trace, replicas, trace
from fixtures.ltap_guard import REPORT, compare_notices
from fixtures.ltap_reports import _check, _reference

if TYPE_CHECKING:
    from fixtures.neon_fixtures import NeonEnv
    from psycopg2.extensions import cursor

pytestmark = pytest.mark.skipif(os.getenv("LTAP_GUARD") != "1", reason="Private PG17 guard")

MODE = "duck_delta"


def _rows(monitor: cursor) -> Rows:
    monitor.execute(REPORT)
    return monitor.fetchall()


def _read(reader: cursor, rows: Rows, action: str, refreshed: int | None = None) -> dict[str, int]:
    stats = _check(reader, rows, action, mode=MODE)
    engine = engine_trace(reader, MODE)
    assert engine["fact_rows"] == stats["facts"] and engine["join_rows"] == len(rows)
    if refreshed is not None:
        assert stats["refreshed"] == refreshed < stats["groups"]
    return stats


def test_ltap_busy_commit(neon_simple_env: NeonEnv) -> None:
    primary, replica = replicas(neon_simple_env)
    with (
        primary.cursor() as writer,
        primary.cursor() as slow,
        replica.cursor() as reader,
        replica.cursor() as monitor,
    ):
        _reference(reader, MODE)
        initial = _rows(monitor)
        _read(reader, initial, "build")

        # The low XID is still pending, the other fact and the dimension
        # changes have committed. Each statement must see exactly its cut.
        slow.execute("BEGIN")
        slow.execute("UPDATE fact SET amount=84 WHERE id=1")
        writer.execute("UPDATE fact SET amount=89 WHERE id=32769")
        writer.execute("DELETE FROM weights WHERE bucket=1 AND weight=32")
        catch_up(writer, monitor)
        newer = _rows(monitor)
        assert newer != initial
        with replica.cursor() as cold:
            _reference(cold, MODE)
            _read(cold, newer, "bypass")
        assert _read(reader, newer, "pending_refresh", 2)["events"] >= 2
        assert _read(reader, newer, "pending_refresh", 2)["events"] == 0
        configure(reader, "delta")
        _check(reader, newer, "bypass")
        slow.execute("COMMIT")
        catch_up(writer, monitor)
        committed = _rows(monitor)
        assert committed != newer
        # C delta shares the image. The transaction completed without
        # another fact page event. Both previously observed groups matter.
        stats = _check(reader, committed, "refresh")
        assert stats["events"] == 0 and stats["refreshed"] == 2
        configure(reader, MODE)
        _read(reader, committed, "hit", 0)

        slow.execute("BEGIN")
        slow.execute("DELETE FROM fact WHERE id=2")
        slow.execute("SAVEPOINT inner_change")
        slow.execute("UPDATE fact SET bucket=4 WHERE id=32770")
        slow.execute("ROLLBACK TO inner_change")
        catch_up(writer, monitor)
        _read(reader, committed, "pending_refresh", 2)
        slow.execute("ROLLBACK")
        catch_up(writer, monitor)
        assert _read(reader, committed, "refresh", 2)["events"] == 0
        _read(reader, committed, "hit", 0)


def test_ltap_busy_move(neon_simple_env: NeonEnv) -> None:
    primary, replica = replicas(neon_simple_env, populate=False)
    with (
        primary.cursor() as writer,
        primary.cursor() as slow,
        replica.cursor() as reader,
        replica.cursor() as monitor,
    ):
        _reference(reader, MODE)
        writer.execute("INSERT INTO weights VALUES(1,1),(2,32)")
        writer.execute("INSERT INTO fact SELECT i,1,3 FROM generate_series(1,32768) i")
        catch_up(writer, monitor)
        before = [(1, 32768 * 3)]
        baseline = _read(reader, before, "build")
        assert baseline["groups"] == 2

        slow.execute("BEGIN")
        slow.execute("INSERT INTO warmup VALUES (-1)")
        writer.execute("INSERT INTO warmup VALUES (-2)")
        catch_up(writer, monitor)
        _read(reader, before, "pending_hit", 0)
        writer.copy_from(StringIO("".join(f"{i}\t1\t3\n" for i in range(32769, 65537))), "fact")
        catch_up(writer, monitor)
        grown = [(1, 65536 * 3)]
        stats = _read(reader, grown, "pending_refresh")
        assert stats["groups"] > baseline["groups"]
        # The old tail and all new groups require private reads each time.
        assert stats["refreshed"] == stats["groups"] - 1
        assert _read(reader, grown, "pending_refresh", stats["refreshed"])["events"] == 0
        slow.execute("COMMIT")
        catch_up(writer, monitor)
        _read(reader, grown, "refresh", stats["refreshed"])

        group = "(ctid::text::point)[0]::int / 128"
        slow.execute("BEGIN")
        slow.execute(f"SELECT DISTINCT {group} FROM fact WHERE id<=167")
        assert slow.fetchall() == [(0,)]
        slow.execute(f"UPDATE fact SET bucket=2 WHERE id<=167 RETURNING {group}")
        targets = {row[0] for row in slow.fetchall()}
        assert targets - {0}
        catch_up(writer, monitor)
        changed = len(targets | {0})
        _read(reader, grown, "pending_refresh", changed)
        slow.execute("COMMIT")
        catch_up(writer, monitor)
        moved = [(1, (65536 - 167) * 3), (2, 167 * 3 * 32)]
        assert _read(reader, moved, "refresh", changed)["events"] == 0
        _read(reader, moved, "hit", 0)


def test_ltap_busy_cursor(neon_simple_env: NeonEnv) -> None:
    primary, replica = replicas(neon_simple_env)
    with (
        primary.cursor() as writer,
        primary.cursor() as slow,
        replica.cursor() as reader,
        replica.cursor() as monitor,
    ):
        _reference(reader, MODE)
        original = _rows(monitor)
        _read(reader, original, "build")
        reader.execute(RC)
        reader.connection.notices.clear()
        reader.execute("DECLARE delayed NO SCROLL CURSOR FOR " + REPORT)
        writer.execute("DELETE FROM fact WHERE id=1")
        catch_up(writer, monitor)
        changed = _rows(monitor)
        assert changed != original
        reader.execute("FETCH ALL FROM delayed")
        assert reader.fetchall() == original
        compare_notices(reader.connection.notices, original)
        assert engine_trace(reader, MODE)["fact_rows"] == 65536
        action, stats = trace(reader, MODE)
        assert action == "pending_refresh" and stats["refreshed"] == 1
        reader.execute("COMMIT")
        assert _read(reader, changed, "refresh", 1)["events"] == 0

        slow.execute("BEGIN")
        slow.execute("DELETE FROM fact WHERE id=2")
        catch_up(writer, monitor)
        reader.execute("RESET ROLE")
        reader.execute("SET ltap.fail_refresh=on")
        reader.execute("SET ROLE analyst")
        with pytest.raises(psycopg2.Error, match="LTAP injected cache refresh failure"):
            reader.execute(REPORT)
        reader.execute("RESET ROLE")
        reader.execute("RESET ltap.fail_refresh")
        reader.execute("SET ROLE analyst")
        _read(reader, changed, "bypass")
        slow.execute("COMMIT")
        catch_up(writer, monitor)
        latest = _rows(monitor)
        assert latest != changed
        _read(reader, latest, "build")
        _read(reader, latest, "hit", 0)


def test_ltap_busy_overflow(neon_simple_env: NeonEnv) -> None:
    primary, replica = replicas(neon_simple_env, slots=16)
    with (
        primary.cursor() as writer,
        primary.cursor() as slow,
        replica.cursor() as reader,
        replica.cursor() as monitor,
    ):
        _reference(reader, MODE)
        original = _rows(monitor)
        _read(reader, original, "build")
        slow.execute("BEGIN")
        slow.execute("DELETE FROM fact WHERE id=1")
        catch_up(writer, monitor)
        _read(reader, original, "pending_refresh", 1)
        # Read frequently enough to cross more than a whole ring of
        # unrelated writes without losing the unresolved fact group.
        for _ in range(5):
            for _ in range(5):
                writer.execute("INSERT INTO warmup VALUES(-1)")
            catch_up(writer, monitor)
            assert _read(reader, original, "pending_refresh", 1)["events"] == 0

        writer.execute("DELETE FROM fact WHERE id BETWEEN 2 AND 101")
        catch_up(writer, monitor)
        changed = _rows(monitor)
        assert changed != original
        _read(reader, changed, "bypass")
        slow.execute("ROLLBACK")
        catch_up(writer, monitor)
        stats = _read(reader, changed, "overflow")
        assert stats["groups"] == stats["refreshed"]
        _read(reader, changed, "hit", 0)
