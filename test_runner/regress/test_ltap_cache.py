"""RC reports must remain identical to PostgreSQL across replay and portal lifetimes."""

from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor
from io import StringIO
from typing import TYPE_CHECKING

import psycopg2
import pytest
from fixtures.ltap import RC, Rows, catch_up
from fixtures.ltap_cache import TRACE, configure, replicas, trace
from fixtures.ltap_guard import REPORT, compare_notices
from fixtures.ltap_rc import table_scans
from fixtures.utils import query_scalar, wait_until

if TYPE_CHECKING:
    from fixtures.neon_fixtures import NeonEnv
    from psycopg2.extensions import cursor

pytestmark = pytest.mark.skipif(os.getenv("LTAP_GUARD") != "1", reason="Private PG17 guard")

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


def test_ltap_cache_report(neon_simple_env: NeonEnv) -> None:
    primary, replica = replicas(neon_simple_env, populate=False)
    with primary.cursor() as writer, replica.cursor() as reader, replica.cursor() as monitor:
        writer.execute("""INSERT INTO fact VALUES (1,-2147483648,0),(2,-2,1),(3,-2,1),
            (4,0,96),(5,2147483647,1),(6,7,3)""")
        writer.execute("""INSERT INTO weights VALUES (-2147483648,1),(-2,32),(-2,1),
            (0,2),(2147483647,32),(5,31)""")
        catch_up(writer, monitor)
        _reference(reader, "join")
        assert _check(reader, EDGE, "stream", mode="join")["products"] == 7
        configure(reader, "preagg")
        assert _check(reader, EDGE, "stream", mode="preagg")["facts"] == 6
        _native(reader, EDGE, REPORT.replace("amount", "abs(amount)"))
        reader.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        _native(reader, EDGE)
        reader.execute("COMMIT")
        configure(reader, "delta")
        plan = query_scalar(reader, "EXPLAIN (FORMAT JSON) " + REPORT)[0]["Plan"]
        assert plan["Custom Plan Provider"] == "LTAPReport"
        _check(reader, EDGE, "build")
        for kind in ("generic", "custom"):
            reader.execute(f"SET plan_cache_mode=force_{kind}_plan")
            reader.execute(f"PREPARE p_{kind}(int) AS " + PARAM)
            for arg, rows in (
                ("-2", EDGE[1:]),
                ("0", EDGE[2:]),
                ("NULL", []),
                ("-2147483648", EDGE),
            ):
                _check(reader, rows, "hit", f"EXECUTE p_{kind}({arg})")
            assert (
                query_scalar(
                    reader, f"SELECT {kind}_plans FROM pg_prepared_statements WHERE name='p_{kind}'"
                )
                == 4
            )
        with replica.cursor() as other:
            _reference(other)
            _check(other, EDGE, "build")
        writer.execute("REVOKE SELECT(amount) ON fact FROM analyst")
        catch_up(writer, monitor)
        reader.connection.notices.clear()
        with pytest.raises(psycopg2.errors.InsufficientPrivilege):
            reader.execute("EXECUTE p_generic(-2)")
        assert not any(TRACE.search(n) for n in reader.connection.notices)
        writer.execute("GRANT SELECT(amount) ON fact TO analyst")
        writer.execute("ALTER TABLE fact ENABLE ROW LEVEL SECURITY")
        writer.execute("CREATE POLICY nonnegative ON fact USING (bucket>=0)")
        catch_up(writer, monitor)
        _native(reader, EDGE[2:], "EXECUTE p_generic(-2)")
        writer.execute("ALTER TABLE fact DISABLE ROW LEVEL SECURITY")
        writer.execute("TRUNCATE fact")
        catch_up(writer, monitor)
        _check(reader, [], "build")
        writer.execute("INSERT INTO fact VALUES(7,-2,2)")
        catch_up(writer, monitor)
        _check(reader, [(-2, 66)], "refresh")
        writer.execute("ALTER TABLE fact DROP CONSTRAINT amounts")
        writer.execute("UPDATE fact SET amount=2147483647")
        catch_up(writer, monitor)
        with pytest.raises(psycopg2.errors.NumericValueOutOfRange):
            reader.execute(REPORT)


def test_ltap_cache_replay(neon_simple_env: NeonEnv) -> None:
    primary, replica = replicas(neon_simple_env)
    with (
        primary.cursor() as writer,
        primary.cursor() as slow,
        replica.cursor() as reader,
        replica.cursor() as monitor,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        _reference(reader)

        def expected() -> Rows:
            monitor.execute(REPORT)
            return monitor.fetchall()

        original = expected()
        stats = _check(reader, original, "build")
        assert stats["max_batch"] >= 4096 and stats["groups"] >= 3
        # A heap change can be replayed long before the owning transaction commits.
        slow.execute("BEGIN")
        slow.execute("UPDATE fact SET amount=84 WHERE id=1")
        slow.execute("DELETE FROM weights WHERE bucket=1 AND weight=32")
        writer.execute("UPDATE fact SET amount=89 WHERE id=32769")
        catch_up(writer, monitor)
        newer = expected()
        assert original != newer
        _check(reader, newer, "bypass")
        slow.execute("COMMIT")
        catch_up(writer, monitor)
        changed = expected()
        assert newer != changed
        stats = _check(reader, changed, "refresh")
        assert 2 == stats["refreshed"] < stats["groups"] and stats["events"] >= 2
        assert _check(reader, changed, "hit")["refreshed"] == 0
        slow.execute("BEGIN")
        slow.execute("DELETE FROM fact WHERE id=2")
        slow.execute("SAVEPOINT inner_change")
        slow.execute("UPDATE fact SET bucket=4 WHERE id=3")
        slow.execute("ROLLBACK TO inner_change")
        catch_up(writer, monitor)
        _check(reader, changed, "bypass")
        slow.execute("ROLLBACK")
        catch_up(writer, monitor)
        _check(reader, changed, "refresh")
        # A delayed snapshot cannot reuse data from a later commit.
        reader.execute("RESET ROLE")
        reader.execute("SET ltap.pause_before_choice=on")
        reader.execute("SET ROLE analyst")
        pid = reader.connection.get_backend_pid()

        def blocked() -> None:
            assert query_scalar(monitor, f"SELECT cardinality(pg_blocking_pids({pid}))") == 1

        monitor.execute("SELECT pg_advisory_lock(331101)")
        task = pool.submit(_check, reader, changed, "bypass")
        try:
            wait_until(blocked, interval=0.05)
            writer.execute("BEGIN")
            writer.execute("DELETE FROM fact WHERE id=4")
            writer.execute("UPDATE fact SET bucket=8 WHERE id=9")
            writer.execute("INSERT INTO weights VALUES(-1,32)")
            writer.execute("COMMIT")
            catch_up(writer, monitor)
            assert expected() != changed
        finally:
            monitor.execute("SELECT pg_advisory_unlock(331101)")
        task.result(timeout=10)
        reader.execute("RESET ROLE")
        reader.execute("RESET ltap.pause_before_choice")
        reader.execute("SET ltap.fail_refresh=on")
        reader.execute("SET ROLE analyst")
        with pytest.raises(psycopg2.Error, match="LTAP injected cache refresh failure"):
            reader.execute(REPORT)
        reader.execute("RESET ROLE")
        reader.execute("RESET ltap.fail_refresh")
        reader.execute("SET ROLE analyst")
        now = expected()
        _check(reader, now, "build")
        configure(reader, "arrow")
        _check(reader, now, "hit", mode="arrow")
        writer.execute("DELETE FROM fact WHERE id=10")
        catch_up(writer, monitor)
        stats = _check(reader, expected(), "rebuild", mode="arrow")
        assert stats["refreshed"] == stats["groups"]
        assert query_scalar(reader, "SELECT pg_backend_pid()") == pid


def test_ltap_cache_move(neon_simple_env: NeonEnv) -> None:
    primary, replica = replicas(neon_simple_env, populate=False)
    with primary.cursor() as writer, replica.cursor() as reader, replica.cursor() as monitor:
        _reference(reader)
        writer.execute("INSERT INTO weights VALUES(1,1),(2,32)")
        writer.execute("INSERT INTO fact VALUES (1,1,3)")
        catch_up(writer, monitor)
        _check(reader, [(1, 3)], "build")
        # COPY emits multi-insert WAL and extends the existing partial group.
        # Keep each interval below ring capacity, including PK index WAL.
        for start, end in ((2, 32768), (32769, 65536)):
            writer.copy_from(
                StringIO("".join(f"{i}\t1\t3\n" for i in range(start, end + 1))), "fact"
            )
            catch_up(writer, monitor)
            stats = _check(reader, [(1, 3 * end)], "refresh")
            assert stats["refreshed"] >= 2 and stats["events"] > 0
        assert stats["groups"] >= 3
        # Force tuple movement out of the old group. Assert the physical
        # premise on the writer, without passing any TIDs to the reader.
        group = "(ctid::text::point)[0]::int / 128"
        writer.execute(f"SELECT DISTINCT {group} FROM fact WHERE id<=167")
        assert writer.fetchall() == [(0,)]
        writer.execute(f"UPDATE fact SET bucket=2 WHERE id<=167 RETURNING {group}")
        targets = {row[0] for row in writer.fetchall()}
        assert targets - {0}
        catch_up(writer, monitor)
        moved = [(1, 3 * (65536 - 167)), (2, 3 * 167 * 32)]
        stats = _check(reader, moved, "refresh")
        assert stats["refreshed"] == len(targets | {0}) < stats["groups"]
        _check(reader, moved, "hit")
        old = query_scalar(writer, "SELECT pg_relation_filenode('fact')")
        writer.execute("VACUUM FULL fact")
        assert query_scalar(writer, "SELECT pg_relation_filenode('fact')") != old
        catch_up(writer, monitor)
        _check(reader, moved, "build")


def test_ltap_cache_portal(neon_simple_env: NeonEnv) -> None:
    primary, replica = replicas(neon_simple_env)
    with (
        primary.cursor() as writer,
        replica.cursor() as reader,
        replica.cursor() as other,
        replica.cursor() as monitor,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        configure(reader, "delta")
        reader.execute("SET ROLE analyst")
        _reference(other)
        monitor.execute(REPORT)
        old = monitor.fetchall()
        reader.execute(RC)
        reader.execute("DECLARE held NO SCROLL CURSOR FOR " + REPORT)
        reader.execute("FETCH 1 FROM held")
        assert reader.fetchall() == old[:1]
        assert trace(reader, "delta")[0] == "build"
        writer.execute("DELETE FROM fact WHERE id=2")
        catch_up(writer, monitor)
        monitor.execute(REPORT)
        new = monitor.fetchall()
        assert new != old
        _native(other, new)
        assert any("no available slot" in n for n in other.connection.notices)
        reader.execute("FETCH ALL FROM held")
        assert reader.fetchall() == old[1:]
        reader.execute("CLOSE held")
        reader.execute("COMMIT")
        _check(other, new, "build")
        reader.execute(RC)
        reader.execute("DECLARE held NO SCROLL CURSOR FOR " + REPORT)
        reader.execute("SET ROLE regular")
        with pytest.raises(psycopg2.errors.InsufficientPrivilege):
            reader.execute("FETCH ALL FROM held")
        reader.execute("ROLLBACK")
        reader.execute("RESET ROLE")
        reader.execute("SET ltap.fail_after_row=on")
        reader.execute("SET ROLE analyst")
        reader.execute(RC)
        reader.execute("DECLARE broken NO SCROLL CURSOR FOR " + REPORT)
        reader.execute("FETCH 1 FROM broken")
        assert reader.fetchall() == new[:1]
        with pytest.raises(psycopg2.Error, match="after one row"):
            reader.execute("FETCH ALL FROM broken")
        reader.execute("ROLLBACK")
        reader.execute("RESET ROLE")
        reader.execute("RESET ltap.fail_after_row")
        reader.execute("SET ltap.pause_after_scan=on")
        reader.execute("SET ROLE analyst")
        monitor.execute("SELECT pg_advisory_lock(331102)")
        pid = reader.connection.get_backend_pid()

        def blocked() -> None:
            assert query_scalar(monitor, f"SELECT cardinality(pg_blocking_pids({pid}))") == 1

        task = pool.submit(reader.execute, REPORT)
        try:
            wait_until(blocked, interval=0.05)
            reader.connection.cancel()
            with pytest.raises(psycopg2.errors.QueryCanceled):
                task.result(timeout=10)
        finally:
            monitor.execute("SELECT pg_advisory_unlock(331102)")
        _check(other, new, "hit")
        reader.execute("RESET ROLE")
        reader.execute("RESET ltap.pause_after_scan")
        _reference(reader)
        _check(reader, new, "hit")


def test_ltap_cache_overflow(neon_simple_env: NeonEnv) -> None:
    primary, replica = replicas(neon_simple_env, slots=16)
    with primary.cursor() as writer, replica.cursor() as reader, replica.cursor() as monitor:
        _reference(reader)
        monitor.execute(REPORT)
        original = monitor.fetchall()
        _check(reader, original, "build")
        writer.execute("DELETE FROM fact WHERE id BETWEEN 1 AND 100")
        catch_up(writer, monitor)
        monitor.execute(REPORT)
        changed = monitor.fetchall()
        assert original != changed
        stats = _check(reader, changed, "overflow")
        assert stats["groups"] == stats["refreshed"]
        _check(reader, changed, "hit")
        writer.execute("INSERT INTO weights SELECT i,1 FROM generate_series(33,524321) i")
        catch_up(writer, monitor)
        with pytest.raises(psycopg2.errors.ProgramLimitExceeded, match="weight group limit"):
            reader.execute(REPORT)
        writer.execute("DELETE FROM weights WHERE bucket>=33")
        catch_up(writer, monitor)
        _check(reader, changed, "overflow")


def _bypass(neon_simple_env: NeonEnv, tracking: bool, policy: str) -> None:
    primary, replica = replicas(neon_simple_env, tracking=tracking, policy=policy)
    with primary.cursor() as writer, replica.cursor() as reader, replica.cursor() as monitor:
        _reference(reader)
        monitor.execute(REPORT)
        original = monitor.fetchall()
        _check(reader, original, "bypass")
        writer.execute("DELETE FROM fact WHERE id=2")
        catch_up(writer, monitor)
        monitor.execute(REPORT)
        changed = monitor.fetchall()
        assert original != changed
        _check(reader, changed, "bypass")


def test_ltap_cache_off(neon_simple_env: NeonEnv) -> None:
    _bypass(neon_simple_env, False, "wait")


def test_ltap_cache_unsafe(neon_simple_env: NeonEnv) -> None:
    _bypass(neon_simple_env, True, "ignore")
