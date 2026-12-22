"""Cross-backend Arrow reuse and clean publication on a private PG17 standby."""

from __future__ import annotations

import os
import subprocess
from concurrent.futures import ThreadPoolExecutor
from io import StringIO
from pathlib import Path
from typing import TYPE_CHECKING

import psycopg2
import pytest
from fixtures.ltap import RC, Rows, catch_up
from fixtures.ltap_cache import configure, engine_trace, instance_trace, trace
from fixtures.ltap_guard import REPORT, compare_notices
from fixtures.ltap_rc import table_scans
from fixtures.ltap_reports import _native, _report
from fixtures.ltap_shared import replicas, shared_trace, warmup
from fixtures.utils import query_scalar, wait_until

if TYPE_CHECKING:
    from fixtures.neon_fixtures import NeonEnv
    from psycopg2.extensions import cursor

pytestmark = pytest.mark.skipif(os.getenv("LTAP_SHARED") != "1", reason="Private shared PG17 cache")
MODE = "duck_delta"
MEMORY = "SELECT size FROM pg_shmem_allocations WHERE name='LTAP shared Arrow'"


def _rows(monitor: cursor) -> Rows:
    monitor.execute(REPORT)
    return monitor.fetchall()


def _reservation(monitor: cursor, groups: int) -> int:
    assert int(query_scalar(monitor, "SHOW ltap.shared_groups")) == groups
    size = int(query_scalar(monitor, MEMORY))
    assert 0 < size - groups * 297984 <= 1024
    return size


def _idle(reader: cursor) -> None:
    reader.execute("RESET ROLE")
    reader.execute(
        """SELECT name FROM pg_backend_memory_contexts
           WHERE name IN ('LTAP Arrow columns','LTAP DuckDB inputs')"""
    )
    assert reader.fetchall() == []


def _read(
    reader: cursor,
    rows: Rows,
    action: str,
    *,
    mode: str = MODE,
    evicted: bool = False,
    saved: bool | None = None,
    fetch: bool = False,
) -> dict[str, int]:
    if fetch:
        reader.execute("FETCH ALL FROM held")
        assert reader.fetchall() == rows
        compare_notices(reader.connection.notices, rows)
        assert not table_scans(reader)
        engine = engine_trace(reader, mode)
    else:
        engine = _report(reader, rows, mode, action)
    actual, stats = trace(reader, mode)
    assert actual == action and engine["fact_rows"] == stats["facts"] and stats["facts"] > 0
    assert engine["weight_rows"] > 0 and engine["join_rows"] == stats["products"]
    instance = instance_trace(reader)
    assert instance["init_ns"] > 0
    assert instance["kept"] == instance["reused"] == instance["idle_bytes"] == 0
    shared = shared_trace(reader)
    assert shared["evicted"] == int(evicted)
    if saved is not None:
        assert shared["saved"] == int(saved)
    if action == "bypass":
        assert not shared["saved"]
        assert stats["refreshed"] == stats["groups"] == stats["batches"] == 0
        assert engine["fact_batches"] == (stats["facts"] + 32767) // 32768
    else:
        assert stats["groups"] == stats["batches"] == engine["fact_batches"] > 0
        if action in ("build", "overflow", "rebuild", "race"):
            assert stats["refreshed"] == stats["groups"]
        elif action in ("hit", "pending_hit"):
            assert stats["refreshed"] == stats["events"] == 0
        else:
            assert action in ("refresh", "pending_refresh")
            assert 0 < stats["refreshed"] < stats["groups"]
    return stats | shared


def _hold(reader: cursor, rows: Rows) -> None:
    reader.execute(RC)
    reader.connection.notices.clear()
    reader.execute("DECLARE held NO SCROLL CURSOR FOR " + REPORT)
    compare_notices(reader.connection.notices, rows)
    assert not shared_trace(reader)


def test_ltap_shared_sessions(neon_simple_env: NeonEnv) -> None:
    primary, replica = replicas(neon_simple_env, verify=True)
    with primary.cursor() as writer, replica.cursor() as monitor:
        before = _reservation(monitor, 8)
        original = _rows(monitor)
        with replica.cursor(user="analyst") as builder:
            first_pid = builder.connection.get_backend_pid()
            configure(builder, MODE)
            built = _read(builder, original, "build", saved=True)
            assert built["generation"] == 0 and built["facts"] == 65536

        def exited() -> None:
            assert not query_scalar(
                monitor, f"SELECT EXISTS (SELECT FROM pg_stat_activity WHERE pid={first_pid})"
            )

        wait_until(exited, interval=0.05)
        with replica.cursor(user="analyst") as reader, replica.cursor() as other:
            assert reader.connection.get_backend_pid() != first_pid
            configure(reader, MODE)
            assert _read(reader, original, "hit")["generation"] == 1
            configure(other, MODE)
            other.execute("SET ROLE analyst")
            _hold(reader, original)
            writer.execute("UPDATE fact SET amount=77 WHERE id=1")
            catch_up(writer, monitor)
            changed = _rows(monitor)
            assert changed != original
            fresh = _read(other, changed, "refresh", saved=True)
            assert fresh["events"] > 0 and fresh["refreshed"] == 1
            # DECLARE acquired an older snapshot. Never deliver the newer
            # column image to this portal or replace it with the old data.
            old = _read(reader, original, "bypass", fetch=True)
            assert old["generation"] == fresh["generation"] + 1
            reader.execute("COMMIT")
            assert _read(reader, changed, "hit")["generation"] == old["generation"]

            other.execute("SET ROLE peer")
            _read(other, changed, "build", evicted=True, saved=True)
            _read(other, changed, "hit")
            _read(reader, changed, "build", evicted=True, saved=True)
            other.execute("SET ROLE analyst")
            for mode in ("duck_reuse", "duck_reuse", "duck_preagg", "duck_join"):
                configure(other, mode)
                _read(other, changed, "hit", mode=mode)
            configure(other, "arrow")
            _native(other, changed)
            _idle(other)

            # No statement on reader between ACL replay and FETCH.
            _hold(reader, changed)
            writer.execute("REVOKE SELECT ON fact FROM analyst")
            catch_up(writer, monitor)
            assert not query_scalar(
                monitor, "SELECT has_table_privilege('analyst','fact','SELECT')"
            )
            with pytest.raises(psycopg2.errors.InsufficientPrivilege, match="table fact"):
                reader.execute("FETCH ALL FROM held")
            reader.execute("ROLLBACK")
            with pytest.raises(psycopg2.errors.InsufficientPrivilege, match="table fact"):
                reader.execute(REPORT)
            writer.execute("GRANT SELECT ON fact TO analyst")
            catch_up(writer, monitor)
            _read(reader, changed, "build", evicted=True, saved=True)
            writer.execute("ALTER TABLE fact ALTER COLUMN amount SET STATISTICS 37")
            catch_up(writer, monitor)
            _read(reader, changed, "build", evicted=True, saved=True)
            _read(reader, changed, "hit")
            assert _reservation(monitor, 8) == before

    replica.stop().start()
    warmup(primary, replica)
    with replica.cursor(user="analyst") as reader, replica.cursor() as monitor:
        assert _reservation(monitor, 8) == before
        configure(reader, MODE)
        assert _read(reader, changed, "build", saved=True)["generation"] == 0


def test_ltap_shared_pending(neon_simple_env: NeonEnv) -> None:
    primary, replica = replicas(neon_simple_env, verify=True)
    with (
        primary.cursor() as writer,
        primary.cursor() as slow,
        replica.cursor() as monitor,
        replica.cursor(user="analyst") as reader,
        replica.cursor(user="analyst") as peer,
    ):
        for r in (reader, peer):
            configure(r, MODE)
        original = _rows(monitor)
        _read(reader, original, "build", saved=True)
        slow.execute("BEGIN")
        slow.execute("UPDATE fact SET amount=84 WHERE id=1")
        writer.execute("UPDATE fact SET amount=89 WHERE id=32769")
        writer.execute("DELETE FROM weights WHERE bucket=1 AND weight=32")
        catch_up(writer, monitor)
        changed = _rows(monitor)
        assert original != changed
        first = _read(peer, changed, "pending_refresh", saved=True)
        assert first["refreshed"] == 2 and first["events"] >= 2
        second = _read(reader, changed, "pending_refresh")
        assert second["generation"] == first["generation"] + 1
        assert second["refreshed"] == 2 and second["events"] == 0
        slow.execute("COMMIT")
        catch_up(writer, monitor)
        committed = _rows(monitor)
        assert committed != changed
        # The commit itself carried no new fact-page reference.
        resolved = _read(peer, committed, "refresh", saved=True)
        assert resolved["refreshed"] == 2 and resolved["events"] == 0
        _read(reader, committed, "hit")

        slow.execute("BEGIN")
        slow.execute("DELETE FROM fact WHERE id=2")
        slow.execute("SAVEPOINT s")
        slow.execute("UPDATE fact SET bucket=4 WHERE id=32770")
        slow.execute("ROLLBACK TO s")
        catch_up(writer, monitor)
        assert _read(reader, committed, "pending_refresh", saved=True)["refreshed"] == 2
        slow.execute("ROLLBACK")
        catch_up(writer, monitor)
        resolved = _read(peer, committed, "refresh", saved=True)
        assert resolved["events"] == 0 and resolved["refreshed"] == 2
        _read(reader, committed, "hit")


def test_ltap_shared_race(neon_simple_env: NeonEnv) -> None:
    primary, replica = replicas(neon_simple_env, verify=True)
    with (
        primary.cursor() as writer,
        replica.cursor() as monitor,
        replica.cursor() as slow,
        replica.cursor() as fast,
        replica.cursor(user="analyst") as spare,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        for r in (slow, fast, spare):
            configure(r, MODE)
        pid = slow.connection.get_backend_pid()
        blocker = monitor.connection.get_backend_pid()

        def blocked() -> None:
            assert query_scalar(monitor, f"SELECT pg_blocking_pids({pid})") == [blocker]

        old = _rows(monitor)
        fast.execute("SET ROLE analyst")
        _read(fast, old, "build", saved=True)
        slow.execute("SET ltap.pause_before_copy=on")
        slow.execute("SET ROLE analyst")
        monitor.execute("SELECT pg_advisory_lock(331103)")
        first = pool.submit(_read, slow, old, "race", saved=False)
        try:
            wait_until(blocked, interval=0.05)
            writer.execute("UPDATE fact SET amount=67 WHERE id=1")
            catch_up(writer, monitor)
            new = _rows(monitor)
            assert old != new
            winner = _read(fast, new, "refresh", saved=True)
        finally:
            monitor.execute("SELECT pg_advisory_unlock(331103)")
        # No payload from the changed generation reached the old snapshot.
        lost = first.result(timeout=10)
        assert lost["generation"] == winner["generation"]
        assert _read(fast, new, "hit")["generation"] == winner["generation"] + 1

        slow.execute("RESET ROLE")
        slow.execute("RESET ltap.pause_before_copy")
        slow.execute("SET ltap.pause_before_publish=on")
        slow.execute("SET ROLE analyst")
        writer.execute("UPDATE fact SET amount=80 WHERE id=2")
        catch_up(writer, monitor)
        old = _rows(monitor)
        assert new != old
        monitor.execute("SELECT pg_advisory_lock(331104)")
        second = pool.submit(_read, slow, old, "refresh", saved=False)
        try:
            wait_until(blocked, interval=0.05)
            writer.execute("UPDATE fact SET amount=88 WHERE id=32769")
            catch_up(writer, monitor)
            new = _rows(monitor)
            assert old != new
            fast.execute("SET ROLE peer")
            winner = _read(fast, new, "build", evicted=True, saved=True)
        finally:
            monitor.execute("SELECT pg_advisory_unlock(331104)")
        # The loser completed an old image, but the peer now owns the slot.
        assert second.result(timeout=10)["generation"] == winner["generation"]
        generation = winner["generation"] + 1
        assert _read(fast, new, "hit")["generation"] == generation

        # Two transaction-owned slots cover the blocked publisher and a
        # held portal. A third query must run entirely in native PG.
        monitor.execute("SELECT pg_advisory_lock(331104)")
        canceled = pool.submit(slow.execute, REPORT)
        try:
            wait_until(blocked, interval=0.05)
            _hold(fast, new)
            _native(spare, new)
            assert any("no available slot" in n for n in spare.connection.notices)
            assert query_scalar(monitor, f"SELECT pg_cancel_backend({pid})")
            with pytest.raises(psycopg2.errors.QueryCanceled):
                canceled.result(timeout=10)
        finally:
            monitor.execute("SELECT pg_advisory_unlock(331104)")
        assert _read(fast, new, "hit", fetch=True)["generation"] == generation
        fast.execute("COMMIT")
        _idle(slow)
        slow.execute("RESET ltap.pause_before_publish")
        slow.execute("SET ltap.fail_refresh=on")
        slow.execute("SET ROLE analyst")
        with pytest.raises(psycopg2.Error, match="LTAP injected cache refresh failure"):
            slow.execute(REPORT)
        _idle(slow)
        assert slow.connection.get_backend_pid() == pid
        assert _read(fast, new, "hit")["generation"] == generation
        _read(spare, new, "build", evicted=True, saved=True)


def test_ltap_shared_resize(neon_simple_env: NeonEnv) -> None:
    primary, replica = replicas(neon_simple_env, verify=True)
    with (
        primary.cursor() as writer,
        replica.cursor() as monitor,
        replica.cursor(user="analyst") as r,
    ):
        configure(r, MODE)
        size = _reservation(monitor, 8)
        original = _rows(monitor)
        full = _read(r, original, "build", saved=True)
        file = "SELECT pg_relation_filenode('fact')"
        locator = query_scalar(writer, file)
        writer.execute("DELETE FROM fact WHERE id>32768")
        writer.execute("VACUUM (TRUNCATE TRUE) fact")
        assert query_scalar(writer, file) == locator
        catch_up(writer, monitor)
        shorter = _read(r, _rows(monitor), "rebuild", saved=True)
        assert shorter["facts"] == 32768 and shorter["groups"] < full["groups"]

        writer.copy_from(
            StringIO("".join(f"{i}\t{i % 32}\t{i % 97}\n" for i in range(32769, 65537))),
            "fact",
        )
        catch_up(writer, monitor)
        grown = _read(r, original, "refresh", saved=True)
        assert grown["facts"] == 65536 and grown["groups"] > shorter["groups"]
        assert grown["refreshed"] >= grown["groups"] - shorter["groups"] + 1
        writer.execute("VACUUM FULL fact")
        assert query_scalar(writer, file) != locator
        catch_up(writer, monitor)
        _read(r, original, "build", saved=True, evicted=True)
        _read(r, original, "hit")
        assert _reservation(monitor, 8) == size


def test_ltap_shared_overflow(neon_simple_env: NeonEnv) -> None:
    primary, replica = replicas(neon_simple_env, page_slots=16, verify=True)
    with (
        primary.cursor() as writer,
        primary.cursor() as slow,
        replica.cursor() as monitor,
        replica.cursor(user="analyst") as reader,
    ):
        configure(reader, MODE)
        old = _rows(monitor)
        _read(reader, old, "build", saved=True)
        slow.execute("BEGIN")
        slow.execute("UPDATE fact SET amount=71 WHERE id=1")
        writer.execute("""DO $$ BEGIN FOR i IN 1..64 LOOP
            INSERT INTO warmup VALUES(i); END LOOP; END $$""")
        catch_up(writer, monitor)
        _read(reader, old, "bypass")
        slow.execute("COMMIT")
        catch_up(writer, monitor)
        changed = _rows(monitor)
        assert changed != old
        _read(reader, changed, "overflow", saved=True)
        _read(reader, changed, "hit")


def test_ltap_shared_oversize(neon_simple_env: NeonEnv) -> None:
    primary, replica = replicas(neon_simple_env, groups=1, verify=True)
    with primary.cursor() as writer, replica.cursor() as monitor, replica.cursor() as reader:
        size = _reservation(monitor, 1)
        configure(reader, "duck_reuse")
        reader.execute("SET ROLE analyst")
        for _ in range(2):
            skipped = _read(reader, _rows(monitor), "bypass", mode="duck_reuse")
            assert skipped["generation"] == 0 and skipped["facts"] == 65536
        _idle(reader)
        reader.execute("SET ROLE analyst")
        writer.execute("TRUNCATE fact")
        writer.execute("INSERT INTO fact VALUES(1,1,1)")
        catch_up(writer, monitor)
        _read(reader, [(1, 528)], "build", mode="duck_reuse", saved=True)
        _read(reader, [(1, 528)], "hit", mode="duck_reuse")
        assert _reservation(monitor, 1) == size


def test_ltap_shared_settings(neon_simple_env: NeonEnv, test_output_dir: Path) -> None:
    _, replica = replicas(neon_simple_env, groups=None, verify=True)
    with replica.cursor() as monitor:
        assert query_scalar(monitor, "SHOW ltap.shared_groups") == "0"
        monitor.execute(MEMORY)
        assert monitor.fetchall() == []
        with pytest.raises(psycopg2.errors.CantChangeRuntimeParam):
            monitor.execute("SET ltap.shared_groups=8")
        rows = _rows(monitor)
        for _ in range(2):
            with replica.cursor(user="analyst") as r:
                configure(r, "duck_reuse")
                _report(r, rows, "duck_reuse", "build")
                assert instance_trace(r)["kept"] == 1 and not shared_trace(r)
                _report(r, rows, "duck_reuse", "hit")
                assert instance_trace(r)["reused"] == 1 and not shared_trace(r)

    pg = neon_simple_env.pg_distrib_dir / "v17/bin"
    data = test_output_dir / "startup"
    subprocess.run([pg / "initdb", "-D", data], check=True)
    for settings, message in (
        (["ltap.shared_groups=bad"], "invalid LTAP resource setting"),
        (["ltap.shared_groups=257"], "invalid LTAP resource setting"),
        (["ltap.shared_groups=-1"], "invalid LTAP resource setting"),
        (["ltap.share_groups=1"], "unknown LTAP startup setting"),
        (["ltap.shared_groups=1", "ltap.replica_reports=on"], "requires ltap.track_pages"),
        (["ltap.shared_groups=1", "ltap.track_pages=on"], "requires ltap.replica_reports"),
        (["ltap.pause_before_copy=bad"], "invalid LTAP boolean setting"),
        (["ltap.pause_before_publish=bad"], "invalid LTAP boolean setting"),
    ):
        probe = subprocess.run(
            [
                pg / "postgres",
                "-D",
                data,
                "-c",
                "shared_preload_libraries=ltap_replica",
                *(arg for setting in settings for arg in ("-c", setting)),
                "-C",
                "shared_memory_size",
            ],
            capture_output=True,
            text=True,
        )
        assert probe.returncode != 0 and message in probe.stderr, probe

    guard = Path(os.environ["LTAP_SHARED_GUARD"]) / "v17"
    probe = subprocess.run(
        [
            guard / "bin/postgres",
            "-D",
            data,
            "-c",
            "shared_preload_libraries=pg_duckdb",
            "-c",
            "ltap.shared_groups=8",
            "-C",
            "shared_memory_size",
        ],
        env={**os.environ, "LD_LIBRARY_PATH": str(guard / "lib")},
        capture_output=True,
        text=True,
    )
    assert probe.returncode != 0 and "ltap.shared_groups requires ltap_replica" in probe.stderr, (
        probe
    )
