"""Isolated PG17 standby with DuckDB loaded only on the first authorized report."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path
from typing import TYPE_CHECKING

import psycopg2
import pytest
from fixtures.ltap import RC, catch_up
from fixtures.ltap_cache import configure, engine_trace, instance_trace, trace
from fixtures.ltap_guard import REPORT, compare_notices, replica_settings, schema
from fixtures.ltap_rc import table_scans
from fixtures.ltap_reports import PARAM, _native, _reference, _report
from fixtures.utils import USE_LFC, query_scalar
from psycopg2.extensions import TRANSACTION_STATUS_INTRANS

if TYPE_CHECKING:
    from fixtures.ltap import Rows
    from fixtures.neon_fixtures import Endpoint, NeonEnv, NeonEnvBuilder
    from psycopg2.extensions import cursor

pytestmark = pytest.mark.skipif(os.getenv("LTAP_DEFERRED") != "1", reason="Private replica prefix")

EXPECTED = [(-1, 8), (1, 30), (2, 28)]
MODE = "duck_delta"


def _writer(env: NeonEnv, *, large: bool = False) -> Endpoint:
    assert USE_LFC
    primary = env.endpoints.create_start("main")
    primary.safe_psql_many(
        [
            "CREATE ROLE ltap_analytics NOLOGIN",
            "CREATE ROLE analyst LOGIN IN ROLE ltap_analytics",
            "CREATE ROLE limited LOGIN IN ROLE ltap_analytics",
            "CREATE ROLE regular LOGIN",
            *schema(),
            "GRANT SELECT ON fact, weights TO analyst, regular",
            "GRANT SELECT(bucket) ON fact TO limited",
            "GRANT SELECT ON weights TO limited",
            "CREATE TABLE warmup(i int)",
            "INSERT INTO fact VALUES (1,1,2),(2,1,3),(3,2,7),(4,-1,4)",
            "INSERT INTO weights VALUES (1,2),(1,4),(2,4),(-1,2)",
            f"""CREATE FUNCTION nested_report() RETURNS TABLE(k int, n bigint)
                LANGUAGE plpgsql AS $$ BEGIN
                    BEGIN
                        PERFORM 1/0;
                    EXCEPTION WHEN division_by_zero THEN NULL;
                    END;
                    RETURN QUERY EXECUTE '{REPORT}';
                END $$""",
        ]
    )
    if large:
        primary.safe_psql("INSERT INTO fact SELECT i,3,0 FROM generate_series(5,65536) i")
    return primary


def _reader(
    primary: Endpoint, *, enabled: bool = True, tracking: bool = False, slots: int | None = None
) -> Endpoint:
    env = primary.env
    settings = [s.replace("pg_duckdb", "ltap_replica") for s in replica_settings(env)]
    if enabled:
        settings.append("ltap.replica_reports=on")
    if tracking:
        settings.extend(["ltap.track_pages=on", "neon.running_xacts_overflow_policy=wait"])
    if slots is not None:
        # Collect same-snapshot controls without granting the reader SUSET.
        settings.extend([f"ltap.slots={slots}", "ltap.verify=on"])
    replica = env.endpoints.new_replica_start(primary, config_lines=settings)
    with primary.cursor() as writer, replica.cursor() as monitor:
        if tracking:
            writer.execute("""DO $$ BEGIN FOR i IN 1..1025 LOOP
                INSERT INTO warmup VALUES(i); COMMIT;
                END LOOP; END $$""")
        catch_up(writer, monitor)
        assert query_scalar(monitor, "SHOW ltap.replica_reports") == ("on" if enabled else "off")
        assert query_scalar(monitor, "SHOW ltap.track_pages") == ("on" if tracking else "off")
        if slots is not None:
            assert int(query_scalar(monitor, "SHOW ltap.slots")) == slots
        assert query_scalar(monitor, "SELECT pg_is_in_recovery()")
    return replica


def _mapped(pid: int, env: NeonEnv, loaded: bool) -> None:
    maps = Path(f"/proc/{pid}/maps").read_text()
    lib = (env.pg_distrib_dir / "v17/lib/postgresql").resolve()
    assert str(lib / "ltap_replica.so") in maps
    assert "pg_duckdb.so" not in maps
    for name in ("ltap_engine_v1.so", "libduckdb.so"):
        assert (name in maps) == loaded
        if loaded:
            assert str(lib / name) in maps


def test_ltap_deferred_report(neon_simple_env: NeonEnv) -> None:
    env = neon_simple_env
    primary = _writer(env, large=True)
    replica = _reader(primary, tracking=True)
    with primary.cursor() as writer, replica.cursor() as monitor, replica.cursor() as reader:
        pid = reader.connection.get_backend_pid()
        postmaster = int(Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[1])
        _mapped(postmaster, env, False)
        _mapped(monitor.connection.get_backend_pid(), env, False)
        _reference(reader, MODE)
        reader.execute("SET plan_cache_mode=force_generic_plan")
        reader.execute("PREPARE report(int) AS " + PARAM)
        sql = "EXECUTE report(-1)"
        plan = query_scalar(reader, "EXPLAIN (FORMAT JSON) " + sql)[0]["Plan"]
        assert plan["Custom Plan Provider"] == "LTAPReport"
        _native(reader, EXPECTED, "SELECT * FROM nested_report()")
        for mode in ("guard", "join", "preagg", "arrow", "delta"):
            reader.execute("SET ltap.report_mode=%s", (mode,))
            _native(reader, EXPECTED, sql)
        _mapped(pid, env, False)

        configure(reader, MODE)
        assert _report(reader, EXPECTED, MODE, "build", sql)["fact_rows"] == 65536
        _mapped(pid, env, True)
        _mapped(postmaster, env, False)
        _mapped(monitor.connection.get_backend_pid(), env, False)
        _report(reader, EXPECTED[1:], MODE, "hit", "EXECUTE report(1)")
        assert (
            query_scalar(
                reader, "SELECT generic_plans FROM pg_prepared_statements WHERE name='report'"
            )
            == 8
        )
        writer.execute("UPDATE fact SET amount=8 WHERE id=1")
        catch_up(writer, monitor)
        rows = [(-1, 8), (1, 66), (2, 28)]
        _report(reader, rows, MODE, "refresh")
        _, stats = trace(reader, MODE)
        assert stats["events"] > 0 and 0 < stats["refreshed"] < stats["groups"]
        configure(reader, "duck_reuse")
        _report(reader, rows, "duck_reuse", "hit")
        assert instance_trace(reader)["reused"] == 0
        _report(reader, rows, "duck_reuse", "hit")
        assert instance_trace(reader)["reused"] == 1

        reader.execute("RESET ROLE")
        reader.execute("SET duckdb.threads=1")
        reader.execute("SET ltap.pause_after_submit=on")
        reader.execute("SET statement_timeout='1500ms'")
        reader.execute("SET ROLE analyst")
        reader.connection.notices.clear()
        with pytest.raises(psycopg2.errors.QueryCanceled, match="statement timeout"):
            reader.execute(REPORT)
        assert any("LTAP interrupted DuckDB after submit" in n for n in reader.connection.notices)
        reader.execute("RESET ROLE")
        reader.execute("SET statement_timeout='60s'")
        reader.execute("RESET ltap.pause_after_submit")
        reader.execute("SET ROLE analyst")
        _report(reader, rows, "duck_reuse", "hit")
        assert instance_trace(reader)["reused"] == 0
        assert reader.connection.get_backend_pid() == pid


def test_ltap_deferred_policy(neon_simple_env: NeonEnv) -> None:
    env = neon_simple_env
    primary = _writer(env)
    disabled = _reader(primary, enabled=False)
    with disabled.cursor() as reader:
        _reference(reader, MODE)
        _native(reader, EXPECTED)
        _mapped(reader.connection.get_backend_pid(), env, False)
    replica = _reader(primary)
    with primary.cursor() as writer, replica.cursor() as monitor, replica.cursor() as reader:
        _reference(reader, MODE)
        for setting in (
            "duckdb.threads=1",
            "duckdb.max_memory='16MB'",
            "duckdb.async_threads=0",
            "duckdb.threads_for_postgres_scan=2",
            "duckdb.max_workers_per_postgres_scan=0",
            "duckdb.enable_external_access=on",
            "duckdb.allowed_directories='/tmp'",
            "duckdb.allow_community_extensions=on",
            "duckdb.allow_unsigned_extensions=on",
            "duckdb.autoinstall_known_extensions=on",
            "duckdb.autoload_known_extensions=on",
            "duckdb.max_temp_directory_size='1GB'",
        ):
            with pytest.raises(psycopg2.errors.InsufficientPrivilege):
                reader.execute(f"SET {setting}")
        for name in ("duckdb.worker_threads", "duckdb.memory_limit", "ltap.engine_path"):
            with pytest.raises(psycopg2.errors.InvalidName, match="reserved prefix"):
                reader.execute(f"SET {name}=1")
        for sql in (
            "SELECT duckdb.raw_query('SELECT 1')",
            "SELECT * FROM duckdb.query('SELECT 1')",
        ):
            with pytest.raises(psycopg2.errors.InvalidSchemaName):
                reader.execute(sql)
        reader.execute("SET ROLE regular")
        _native(reader, EXPECTED)
        reader.execute("SET ROLE limited")
        with pytest.raises(psycopg2.errors.InsufficientPrivilege, match="table fact"):
            reader.execute(REPORT)
        reader.execute("RESET ROLE")
        with pytest.raises(psycopg2.errors.InvalidParameterValue):
            reader.execute("SET duckdb.threads=5")
        reader.execute("SET duckdb.allow_unsigned_extensions=on")
        reader.execute("SET ROLE analyst")
        _native(reader, EXPECTED)
        reader.execute("RESET ROLE")
        reader.execute("RESET duckdb.allow_unsigned_extensions")
        reader.execute("SET ROLE analyst")
        writer.execute("CREATE FOREIGN DATA WRAPPER duckdb")
        catch_up(writer, monitor)
        _native(reader, EXPECTED)
        _mapped(reader.connection.get_backend_pid(), env, False)
        writer.execute("DROP FOREIGN DATA WRAPPER duckdb")
        catch_up(writer, monitor)

        pid = reader.connection.get_backend_pid()

        def declare(*, partial: bool = False) -> None:
            reader.execute(RC)
            reader.connection.notices.clear()
            reader.execute("DECLARE held NO SCROLL CURSOR FOR " + REPORT)
            compare_notices(reader.connection.notices, EXPECTED)
            if partial:
                reader.execute("FETCH 1 FROM held")
                assert reader.fetchall() == EXPECTED[:1]
                assert trace(reader, MODE)[0] == "bypass"

        def denied_fetch(message: str) -> None:
            # The reader must issue no intervening SQL. Even a privilege
            # diagnostic can consume invalidations and hide a stale ACL.
            with pytest.raises(psycopg2.errors.InsufficientPrivilege, match=message):
                reader.execute("FETCH ALL FROM held")
            reader.execute("ROLLBACK")
            assert reader.connection.get_backend_pid() == pid

        declare()
        writer.execute("REVOKE SELECT ON fact FROM analyst")
        catch_up(writer, monitor)
        assert not query_scalar(monitor, "SELECT has_table_privilege('analyst','fact','SELECT')")
        denied_fetch("table fact")
        _mapped(pid, env, False)

        # Both tables can be read with just the referenced columns.
        writer.execute("GRANT SELECT(bucket,amount) ON fact TO analyst")
        writer.execute("REVOKE SELECT ON weights FROM analyst")
        writer.execute("GRANT SELECT(bucket,weight) ON weights TO analyst")
        catch_up(writer, monitor)
        for table in ("fact", "weights"):
            assert not query_scalar(
                monitor, f"SELECT has_table_privilege('analyst','{table}','SELECT')"
            )
        _report(reader, EXPECTED, MODE, "bypass")
        assert reader.connection.get_backend_pid() == pid

        declare(partial=True)
        writer.execute("REVOKE ltap_analytics FROM analyst")
        catch_up(writer, monitor)
        assert not query_scalar(monitor, "SELECT pg_has_role('analyst','ltap_analytics','USAGE')")
        denied_fetch("LTAP execution role changed")
        _native(reader, EXPECTED)
        writer.execute("GRANT ltap_analytics TO analyst")
        catch_up(writer, monitor)
        _report(reader, EXPECTED, MODE, "bypass")

        declare(partial=True)
        writer.execute("REVOKE SELECT(weight) ON weights FROM analyst")
        catch_up(writer, monitor)
        assert query_scalar(
            monitor, "SELECT has_column_privilege('analyst','weights','bucket','SELECT')"
        )
        assert not query_scalar(
            monitor, "SELECT has_column_privilege('analyst','weights','weight','SELECT')"
        )
        denied_fetch("table weights")
        writer.execute("GRANT SELECT(weight) ON weights TO analyst")
        catch_up(writer, monitor)
        _report(reader, EXPECTED, MODE, "bypass")

        declare()
        writer.execute("CREATE FOREIGN DATA WRAPPER duckdb")
        catch_up(writer, monitor)
        assert query_scalar(
            monitor, "SELECT EXISTS (SELECT FROM pg_foreign_data_wrapper WHERE fdwname='duckdb')"
        )
        denied_fetch("LTAP execution role changed")
        writer.execute("DROP FOREIGN DATA WRAPPER duckdb")
        catch_up(writer, monitor)
        _report(reader, EXPECTED, MODE, "bypass")

        # Process ACL invalidations without replacing the data snapshot.
        writer.execute("GRANT SELECT(id) ON fact TO analyst")
        catch_up(writer, monitor)
        assert query_scalar(monitor, "SELECT has_column_privilege('analyst','fact','id','SELECT')")
        declare()
        writer.execute("UPDATE fact SET amount=8 WHERE id=1")
        writer.execute("REVOKE SELECT(id) ON fact FROM analyst")
        catch_up(writer, monitor)
        assert not query_scalar(
            monitor, "SELECT has_column_privilege('analyst','fact','id','SELECT')"
        )
        assert query_scalar(monitor, "SELECT amount FROM fact WHERE id=1") == 8
        reader.execute("FETCH ALL FROM held")
        assert reader.fetchall() == EXPECTED
        assert trace(reader, MODE)[0] == "bypass"
        reader.execute("COMMIT")
        _report(reader, [(-1, 8), (1, 66), (2, 28)], MODE, "bypass")
        assert reader.connection.get_backend_pid() == pid


def test_ltap_deferred_loader(
    neon_env_builder_local: NeonEnvBuilder, test_output_dir: Path
) -> None:
    # Only mutate the per-test copy, including the catalog fixture.
    builder = neon_env_builder_local
    pg = builder.pg_distrib_dir / "v17"
    lib = pg / "lib/postgresql"
    extensions = pg / "share/postgresql/extension"
    assert not (lib / "pg_duckdb.so").exists()
    assert not list(extensions.glob("pg_duckdb*"))
    needed = subprocess.check_output(["readelf", "-d", lib / "ltap_replica.so"], text=True)
    assert "NEEDED" in needed and "duckdb" not in needed
    module = lib / "ltap_engine_v1.so"
    library = lib / "libduckdb.so"
    alternate = test_output_dir / "alternate"
    alternate.mkdir()
    backup = alternate / module.name
    module.rename(backup)
    library.rename(alternate / library.name)
    env = builder.init_start()
    primary = _writer(env)
    replica = _reader(primary)
    with primary.cursor() as writer, replica.cursor() as monitor, replica.cursor() as reader:
        pid = reader.connection.get_backend_pid()
        reader.execute("SET dynamic_library_path=%s", (str(alternate),))
        _reference(reader, MODE)
        # PostgreSQL can find both files on its search path. The private
        # loader must use only its own installation directory.
        with pytest.raises(psycopg2.Error, match="cannot load LTAP DuckDB library"):
            reader.execute(REPORT)
        (alternate / library.name).rename(library)
        with pytest.raises(psycopg2.Error, match="cannot load LTAP engine"):
            reader.execute(REPORT)
        subprocess.run(
            ["cc", "-shared", "-fPIC", "-o", module, "-x", "c", "-"],
            input="const unsigned int ltap_engine_v1[] = {1, 0};",
            text=True,
            check=True,
        )
        with pytest.raises(psycopg2.Error, match="incompatible LTAP engine ABI"):
            reader.execute(REPORT)
        assert module.name not in Path(f"/proc/{pid}/maps").read_text()
        backup.replace(module)
        _report(reader, EXPECTED, MODE, "bypass")
        _mapped(pid, env, True)
        assert reader.connection.get_backend_pid() == pid

        # Simulate a registration arriving via replay without installing a
        # DuckDB API in this prefix.
        (extensions / "pg_duckdb.control").write_text("default_version='1'\n")
        (extensions / "pg_duckdb--1.sql").write_text("-- Registration only.\n")
        writer.execute("CREATE EXTENSION pg_duckdb")
        catch_up(writer, monitor)
        _native(reader, EXPECTED)

    # Ask PG to compute a runtime setting so the startup hooks actually run.
    data = test_output_dir / "startup"
    subprocess.run([pg / "bin/initdb", "-D", data], check=True)
    subprocess.run(
        [
            "cc",
            "-shared",
            "-fPIC",
            "-I",
            pg / "include/postgresql/server",
            "-o",
            lib / "pg_duckdb.so",
            "-x",
            "c",
            "-",
        ],
        input='#include "postgres.h"\n#include "fmgr.h"\nPG_MODULE_MAGIC;\n',
        text=True,
        check=True,
    )
    for name in ("ltap_replica,pg_duckdb", "pg_duckdb,ltap_replica"):
        probe = subprocess.run(
            [
                pg / "bin/postgres",
                "-D",
                data,
                "-c",
                f"shared_preload_libraries={name}",
                "-C",
                "shared_memory_size",
            ],
            capture_output=True,
            text=True,
        )
        assert probe.returncode != 0 and "cannot preload both" in probe.stderr, probe

    for setting, message in (
        ("ltap.slots=5", "invalid LTAP resource setting"),
        ("ltap.page_slots=65537", "invalid LTAP resource setting"),
        ("ltap.page_slots=15", "invalid LTAP resource setting"),
        ("duckdb.max_memoory=64MB", "unknown LTAP startup setting"),
        ("LtAp.slotz=1", "unknown LTAP startup setting"),
        ("DuCkDb.threads_extra=1", "unknown LTAP startup setting"),
        ("ltap.track_pages=invalid", "invalid LTAP boolean setting"),
        ("duckdb.enable_external_access=invalid", "invalid LTAP boolean setting"),
        ("duckdb.threads=5", "invalid LTAP resource setting"),
        ("duckdb.async_threads=1", "invalid LTAP resource setting"),
        ("duckdb.max_memory=513MB", "invalid LTAP resource setting"),
        ("duckdb.worker_threads=2", "without aliases"),
        ("duckdb.memory_limit=256MB", "without aliases"),
    ):
        probe = subprocess.run(
            [
                pg / "bin/postgres",
                "-D",
                data,
                "-c",
                "shared_preload_libraries=ltap_replica",
                "-c",
                setting,
                "-C",
                "shared_memory_size",
            ],
            capture_output=True,
            text=True,
        )
        assert probe.returncode != 0 and message in probe.stderr, probe


def _analysts(*readers: cursor) -> list[int]:
    pids = []
    for reader in readers:
        configure(reader, MODE)
        assert query_scalar(reader, "SHOW ltap.verify") == "on"
        pid = reader.connection.get_backend_pid()
        reader.execute("""SELECT pg_backend_pid(), session_user, current_user, rolsuper
                          FROM pg_roles WHERE rolname=current_user""")
        assert reader.fetchall() == [(pid, "analyst", "analyst", False)]
        pids.append(pid)
    assert len(set(pids)) == len(readers)
    return pids


def _owners(monitor: cursor, *pids: int) -> None:
    monitor.execute(
        """SELECT objid, pid, granted, mode FROM pg_locks
           WHERE locktype='advisory' AND database=0 AND classid=%s AND objsubid=3
           ORDER BY objid""",
        (0x4C544150,),
    )
    assert monitor.fetchall() == [
        (slot, pid, True, "ExclusiveLock") for slot, pid in enumerate(pids)
    ]


def _saturated(reader: cursor, rows: Rows) -> None:
    _native(reader, rows)
    # The sole notice must be the admission decision. Even a reference
    # or partial engine trace would indicate that the fallback ran too late.
    assert [n.partition(":")[2].strip() for n in reader.connection.notices] == [
        "LTAP native fallback: no available slot"
    ]


def _hold(reader: cursor) -> None:
    reader.execute(RC)
    reader.connection.notices.clear()
    reader.execute("DECLARE held NO SCROLL CURSOR FOR " + REPORT)
    compare_notices(reader.connection.notices, EXPECTED)
    assert len(reader.connection.notices) == len(EXPECTED)


def _execution(
    reader: cursor, action: str, rows: Rows, facts: int, *, fetch: str | None = None
) -> None:
    if fetch is None:
        engine = _report(reader, rows, MODE, action)
    else:
        # Preserve the reference emitted by DECLARE until FETCH runs the engine.
        reader.execute(f"FETCH {fetch} FROM held")
        assert reader.fetchall() == (rows[:1] if fetch == "1" else rows)
        compare_notices(reader.connection.notices, rows)
        assert not table_scans(reader)
        engine = engine_trace(reader, MODE)
    actual, stats = trace(reader, MODE)
    assert actual == action and stats["facts"] == facts
    assert stats["products"] == len(rows)
    assert engine == {
        "fact_rows": facts,
        "fact_batches": stats["groups"],
        "weight_rows": 4,
        "weight_batches": 1,
        "join_rows": len(rows),
    }
    instance = instance_trace(reader)
    assert instance["init_ns"] > 0 and not instance["reused"] and not instance["kept"]
    if action in ("pending_refresh", "refresh"):
        assert stats["refreshed"] == 1 < stats["groups"]
        if action == "pending_refresh":
            assert stats["events"] > 0
        else:
            assert stats["events"] == 0
    elif action == "build":
        assert stats["refreshed"] == stats["groups"] > 0
    else:
        assert action == "hit" and stats["refreshed"] == stats["events"] == 0


def test_ltap_deferred_slots(neon_simple_env: NeonEnv) -> None:
    replica = _reader(_writer(neon_simple_env), tracking=True, slots=1)
    with (
        replica.cursor() as monitor,
        replica.cursor(user="analyst") as holder,
        replica.cursor(user="analyst") as other,
    ):
        owner, peer = _analysts(holder, other)
        _execution(other, "build", EXPECTED, 4)
        _owners(monitor)
        _hold(holder)
        _owners(monitor, owner)
        _execution(holder, "build", EXPECTED, 4, fetch="1")
        _saturated(other, EXPECTED)
        _owners(monitor, owner)
        holder.execute("CLOSE held")
        assert holder.connection.get_transaction_status() == TRANSACTION_STATUS_INTRANS
        _owners(monitor)
        _execution(other, "hit", EXPECTED, 4)
        holder.execute("COMMIT")

        _hold(holder)
        _execution(holder, "hit", EXPECTED, 4, fetch="1")
        _owners(monitor, owner)
        holder.execute("SET LOCAL statement_timeout=0")
        with pytest.raises(
            psycopg2.errors.ObjectNotInPrerequisiteState, match="invalid LTAP execution context"
        ):
            holder.execute("FETCH ALL FROM held")
        holder.execute("ROLLBACK")
        _owners(monitor)
        _execution(other, "hit", EXPECTED, 4)
        assert other.connection.get_backend_pid() == peer


def test_ltap_deferred_sessions(neon_simple_env: NeonEnv) -> None:
    env = neon_simple_env
    primary = _writer(env, large=True)
    replica = _reader(primary, tracking=True, slots=2)
    with (
        primary.cursor() as writer,
        replica.cursor() as monitor,
        replica.cursor(user="analyst") as first,
        replica.cursor(user="analyst") as second,
        replica.cursor(user="analyst") as third,
    ):
        a, b, c = _analysts(first, second, third)
        for reader in (first, second):
            _execution(reader, "build", EXPECTED, 65536)
            _execution(reader, "hit", EXPECTED, 65536)
        _owners(monitor)
        _hold(first)
        _owners(monitor, a)
        _hold(second)
        _owners(monitor, a, b)
        _saturated(third, EXPECTED)
        _owners(monitor, a, b)

        writer.execute("DELETE FROM fact WHERE id=1")
        assert writer.rowcount == 1
        catch_up(writer, monitor)
        changed = [(-1, 8), (1, 18), (2, 28)]
        _saturated(third, changed)
        _mapped(c, env, False)
        _owners(monitor, a, b)
        for reader in (first, second):
            _execution(reader, "pending_refresh", EXPECTED, 65536, fetch="ALL")
        second.execute("CLOSE held")
        _owners(monitor, a)
        first.execute("CLOSE held")
        _owners(monitor)
        for reader in (first, second):
            reader.execute("COMMIT")
            _execution(reader, "refresh", changed, 65535)
            _execution(reader, "hit", changed, 65535)
        assert [r.connection.get_backend_pid() for r in (first, second, third)] == [a, b, c]
        _owners(monitor)
