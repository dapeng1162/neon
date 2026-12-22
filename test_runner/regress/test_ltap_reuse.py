"""A backend may retain a DuckDB instance, never a connection or borrowed input."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import psycopg2
import pytest
from fixtures.ltap import RC, catch_up
from fixtures.ltap_cache import configure, instance_trace, replicas
from fixtures.ltap_guard import REPORT, replica_settings, schema
from fixtures.ltap_reports import PARAM, _check, _native, _reference, _report
from fixtures.utils import USE_LFC, query_scalar

if TYPE_CHECKING:
    from fixtures.ltap import Rows
    from fixtures.neon_fixtures import NeonEnv
    from psycopg2.extensions import cursor

pytestmark = pytest.mark.skipif(os.getenv("LTAP_GUARD") != "1", reason="Private PG17 guard")

FACTS = "INSERT INTO fact VALUES (1,1,2),(2,1,3),(3,2,7),(4,-1,4)"
WEIGHTS = "INSERT INTO weights VALUES (1,2),(1,4),(2,4),(-1,2)"
INITIAL = [(-1, 8), (1, 30), (2, 28)]


def _reuse(reader: cursor, rows: Rows, action: str, reused: bool, sql: str = REPORT) -> None:
    _report(reader, rows, "duck_reuse", action, sql)
    instance = instance_trace(reader)
    assert instance["reused"] == int(reused) and instance["kept"] == 1
    assert (instance["init_ns"] == 0) == reused
    assert 0 <= instance["idle_bytes"] <= 8 * 1024**2


def test_ltap_reuse_report(neon_simple_env: NeonEnv) -> None:
    primary, replica = replicas(neon_simple_env, populate=False)
    with primary.cursor() as writer, replica.cursor() as reader, replica.cursor() as monitor:
        writer.execute(FACTS)
        writer.execute(WEIGHTS)
        writer.execute("GRANT ltap_analytics TO regular")
        catch_up(writer, monitor)
        _reference(reader, "duck_reuse")
        reader.execute("SET plan_cache_mode=force_generic_plan")
        reader.execute("PREPARE threshold(int) AS " + PARAM)
        _reuse(reader, INITIAL, "build", False)
        _reuse(reader, INITIAL[1:], "hit", True, "EXECUTE threshold(1)")
        _reuse(reader, [], "hit", True, "EXECUTE threshold(NULL)")
        assert (
            query_scalar(
                reader, "SELECT generic_plans FROM pg_prepared_statements WHERE name='threshold'"
            )
            == 2
        )

        writer.execute("UPDATE weights SET weight=6 WHERE bucket=1 AND weight=2")
        catch_up(writer, monitor)
        _reuse(reader, [(-1, 8), (1, 50), (2, 28)], "hit", True)
        writer.execute("UPDATE fact SET amount=8 WHERE id=1")
        catch_up(writer, monitor)
        rows = [(-1, 8), (1, 110), (2, 28)]
        _reuse(reader, rows, "refresh", True)
        with replica.cursor() as other:
            _reference(other, "duck_reuse")
            _reuse(other, rows, "build", False)
        _reuse(reader, rows, "hit", True)
        reader.execute("SET ROLE regular")
        _reuse(reader, rows, "build", False)
        reader.execute("SET ROLE analyst")
        _reuse(reader, rows, "build", False)

        for option in ("duckdb.threads=1", "duckdb.max_memory='128MB'"):
            reader.execute("RESET ROLE")
            reader.execute(f"SET {option}")
            reader.execute("SET ROLE analyst")
            _reuse(reader, rows, "hit", False)
            _reuse(reader, rows, "hit", True)

        for mode in ("duck_join", "duck_preagg", "duck_delta"):
            configure(reader, mode)
            _report(reader, rows, mode, "hit")
            fresh = instance_trace(reader)
            assert fresh["init_ns"] > 0
            assert fresh["reused"] == fresh["kept"] == fresh["idle_bytes"] == 0
            configure(reader, "duck_reuse")
            _reuse(reader, rows, "hit", False)

        configure(reader, "delta")
        _check(reader, rows, "hit")
        configure(reader, "duck_reuse")
        _reuse(reader, rows, "hit", False)

        reader.execute("RESET ROLE")
        reader.execute("SET ltap.fail_refresh=on")
        reader.execute("SET ROLE analyst")
        writer.execute("UPDATE fact SET amount=2 WHERE id=1")
        catch_up(writer, monitor)
        with pytest.raises(psycopg2.Error, match="LTAP injected cache refresh failure"):
            reader.execute(REPORT)
        reader.execute("RESET ROLE")
        reader.execute("RESET ltap.fail_refresh")
        reader.execute("SET ROLE analyst")
        _reuse(reader, [(-1, 8), (1, 50), (2, 28)], "build", False)


def test_ltap_reuse_lifetime(neon_simple_env: NeonEnv) -> None:
    assert USE_LFC
    env = neon_simple_env
    primary = env.endpoints.create_start("main")
    primary.safe_psql_many(
        [
            "CREATE ROLE ltap_analytics NOLOGIN",
            "CREATE ROLE analyst LOGIN IN ROLE ltap_analytics",
            *schema(),
            FACTS,
            WEIGHTS,
            "GRANT SELECT ON fact, weights TO analyst",
        ]
    )
    replica = env.endpoints.new_replica_start(
        primary, config_lines=[*replica_settings(env), "ltap.replica_reports=on"]
    )
    with primary.cursor() as writer, replica.cursor() as reader, replica.cursor() as monitor:
        catch_up(writer, monitor)
        pid = reader.connection.get_backend_pid()
        _reference(reader, "duck_reuse")
        _reuse(reader, INITIAL, "bypass", False)
        _reuse(reader, INITIAL, "bypass", True)
        reader.execute("SET ltap.report_mode=guard")
        _native(reader, INITIAL)
        configure(reader, "duck_reuse")
        _reuse(reader, INITIAL, "bypass", False)

        # Keep the caller unchanged but replace the authority underneath it.
        writer.execute("ALTER ROLE ltap_analytics RENAME TO former_group")
        writer.execute("CREATE ROLE ltap_analytics NOLOGIN")
        writer.execute("GRANT ltap_analytics TO analyst")
        catch_up(writer, monitor)
        _reuse(reader, INITIAL, "bypass", False)
        reader.execute(RC)
        _reuse(reader, INITIAL, "bypass", True)
        reader.execute("SAVEPOINT s")
        reader.execute("ROLLBACK TO s")
        reader.execute("COMMIT")
        _reuse(reader, INITIAL, "bypass", False)
        reader.execute(RC)
        _reuse(reader, INITIAL, "bypass", True)
        reader.execute("ROLLBACK")
        _reuse(reader, INITIAL, "bypass", False)

        with pytest.raises(psycopg2.errors.InsufficientPrivilege):
            reader.execute("SET ltap.pause_after_submit=on")
        reader.execute("RESET ROLE")
        reader.execute("SET duckdb.threads=1")
        reader.execute("SET ROLE analyst")
        _reuse(reader, INITIAL, "bypass", False)
        reader.execute("RESET ROLE")
        reader.execute("SET ltap.pause_after_submit=on")
        reader.execute("SET statement_timeout='1500ms'")
        reader.execute("SET ROLE analyst")
        reader.connection.notices.clear()
        with pytest.raises(psycopg2.errors.QueryCanceled, match="statement timeout"):
            reader.execute(REPORT)
        assert (
            sum("LTAP interrupted DuckDB after submit" in n for n in reader.connection.notices) == 1
        )
        reader.execute("RESET ROLE")
        reader.execute("RESET ltap.pause_after_submit")
        reader.execute("RESET statement_timeout")
        reader.execute("SET ROLE analyst")
        configure(reader, "duck_reuse")
        _reuse(reader, INITIAL, "bypass", False)
        _reuse(reader, INITIAL, "bypass", True)
        assert reader.connection.get_backend_pid() == pid

        # Exactly 16 full private batches. All 32 weights for each key
        # sum to 528. The negative fact key has no corresponding weight.
        writer.execute("TRUNCATE weights")
        writer.execute("INSERT INTO weights SELECT i/32,i%32+1 FROM generate_series(0,524287) i")
        assert writer.rowcount == 524288
        catch_up(writer, monitor)
        rows = [(1, 5 * 528), (2, 7 * 528)]
        delivered = _report(reader, rows, "duck_reuse", "bypass")
        assert delivered["weight_rows"] == 524288 and delivered["weight_batches"] == 16
        assert instance_trace(reader)["reused"] == 1
        writer.execute("INSERT INTO weights VALUES (16384,1)")
        catch_up(writer, monitor)
        with pytest.raises(
            psycopg2.errors.ProgramLimitExceeded, match="LTAP DuckDB input row limit exceeded"
        ) as error:
            reader.execute(REPORT)
        assert error.value.pgcode == "54000"
        writer.execute("DELETE FROM weights WHERE bucket=16384")
        catch_up(writer, monitor)
        _reuse(reader, rows, "bypass", False)
