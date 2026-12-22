"""Check replica-only Arrow execution without pg_duckdb SQL objects or writer preload."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import psycopg2
import pytest
from fixtures.ltap import RC, catch_up
from fixtures.ltap_cache import configure, engine_trace
from fixtures.ltap_guard import REPORT, replica_settings, schema
from fixtures.ltap_rc import require_replica
from fixtures.ltap_reports import PARAM, _native, _reference, _report
from fixtures.utils import USE_LFC, query_scalar

if TYPE_CHECKING:
    from fixtures.neon_fixtures import Endpoint, NeonEnv
    from psycopg2.extensions import cursor

pytestmark = pytest.mark.skipif(os.getenv("LTAP_GUARD") != "1", reason="Private PG17 guard")

EXPECTED = [(-1, 8), (1, 30), (2, 28)]
REGISTERED = "SELECT EXISTS (SELECT FROM pg_extension WHERE extname='pg_duckdb')"


def _writer(env: NeonEnv) -> Endpoint:
    assert USE_LFC
    primary = env.endpoints.create_start("main")
    primary.safe_psql_many(
        [
            "CREATE ROLE analyst LOGIN",
            "CREATE ROLE regular LOGIN",
            "CREATE ROLE limited LOGIN",
            *schema(),
            "INSERT INTO fact VALUES (1,1,2),(2,1,3),(3,2,7),(4,-1,4)",
            "INSERT INTO weights VALUES (1,2),(1,4),(2,4),(-1,2)",
            "GRANT SELECT ON fact, weights TO analyst, regular",
            "GRANT SELECT(bucket) ON fact TO limited",
            "GRANT SELECT ON weights TO limited",
        ]
    )
    with primary.cursor() as cur:
        assert not query_scalar(cur, REGISTERED)
        assert "pg_duckdb" not in query_scalar(cur, "SHOW shared_preload_libraries")
        assert query_scalar(cur, "SELECT current_setting('ltap.replica_reports',true)") is None
    return primary


def _group(primary: Endpoint) -> None:
    primary.safe_psql_many(
        [
            "CREATE ROLE ltap_analytics NOLOGIN",
            "GRANT ltap_analytics TO analyst, limited",
        ]
    )


def _replica(primary: Endpoint, *, enabled: bool = True, wrong_role: bool = False) -> Endpoint:
    env = primary.env
    settings = replica_settings(env)
    if wrong_role:
        settings = [line.replace("ltap_analytics", "other_group") for line in settings]
    if enabled:
        settings.append("ltap.replica_reports=on")
    replica = env.endpoints.new_replica_start(primary, config_lines=settings)
    with primary.cursor() as writer, replica.cursor() as monitor:
        catch_up(writer, monitor)
        require_replica(monitor, replica, 1024 * 1024)
        assert not query_scalar(monitor, REGISTERED)
        assert query_scalar(monitor, "SHOW ltap.replica_reports") == ("on" if enabled else "off")
    return replica


def _denied(cur: cursor, sql: str = REPORT) -> None:
    _native(cur, EXPECTED, sql)
    assert not engine_trace(cur, "guard")
    assert not any("LTAP reference" in line for line in cur.connection.notices)


def test_ltap_replica_engine(neon_simple_env: NeonEnv) -> None:
    primary = _writer(neon_simple_env)
    _group(primary)
    replica = _replica(primary)
    with replica.cursor() as reader:
        _reference(reader, "duck_delta")
        reader.execute("SET plan_cache_mode=force_generic_plan")
        reader.execute("PREPARE report(int) AS " + PARAM)
        execute = "EXECUTE report(-1)"
        for mode in (
            "duck_delta",
            "guard",
            "join",
            "preagg",
            "arrow",
            "delta",
            "duck_join",
            "duck_preagg",
        ):
            reader.execute("SET ltap.report_mode=%s", (mode,))
            reader.connection.notices.clear()
            plan = query_scalar(reader, "EXPLAIN (FORMAT JSON) " + REPORT)[0]["Plan"]
            assert not any("LTAP" in line for line in reader.connection.notices)
            if mode.startswith("duck_"):
                assert plan["Custom Plan Provider"] == "LTAPReport"
                assert _report(reader, EXPECTED, mode, "bypass", execute) == {
                    "fact_rows": 4,
                    "fact_batches": 1,
                    "weight_rows": 4,
                    "weight_batches": 1,
                    "join_rows": 6 if mode == "duck_join" else 3,
                }
            else:
                assert "Custom Plan Provider" not in plan
                _denied(reader, execute)
        assert (
            query_scalar(
                reader, "SELECT generic_plans FROM pg_prepared_statements WHERE name='report'"
            )
            == 8
        )

        # A later SET cannot redirect a portal to the general adapter.
        reader.execute(RC)
        reader.connection.notices.clear()
        reader.execute("DECLARE held NO SCROLL CURSOR FOR " + REPORT)
        reader.execute("SET ltap.report_mode=guard")
        reader.execute("FETCH 1 FROM held")
        assert reader.fetchall() == EXPECTED[:1]
        assert engine_trace(reader, "duck_preagg")["fact_rows"] == 4
        reader.execute("SET ROLE regular")
        with pytest.raises(
            psycopg2.errors.InsufficientPrivilege, match="LTAP execution role changed"
        ):
            reader.execute("FETCH ALL FROM held")
        reader.execute("ROLLBACK")

        reader.execute("SET duckdb.force_execution=on")
        reader.execute("SET ltap.report_mode=guard")
        _denied(reader)
        assert query_scalar(reader, "SELECT to_regnamespace('duckdb')") is None


def test_ltap_replica_opt_in(neon_simple_env: NeonEnv) -> None:
    primary = _writer(neon_simple_env)
    _group(primary)
    primary.safe_psql_many(["CREATE ROLE other_group NOLOGIN", "GRANT other_group TO analyst"])
    disabled = _replica(primary, enabled=False)
    with disabled.cursor() as reader:
        _reference(reader, "duck_delta")
        _denied(reader)
    wrong = _replica(primary, wrong_role=True)
    with wrong.cursor() as reader:
        _reference(reader, "duck_delta")
        _denied(reader)


def test_ltap_replica_policy(neon_simple_env: NeonEnv) -> None:
    primary = _writer(neon_simple_env)
    replica = _replica(primary)
    with primary.cursor() as writer, replica.cursor() as monitor, replica.cursor() as reader:
        configure(reader, "duck_delta")
        reader.execute("SET ltap.verify=on")
        assert query_scalar(reader, "SHOW is_superuser") == "on"
        _denied(reader)
        _group(primary)
        catch_up(writer, monitor)
        reader.execute("SET ROLE regular")
        _denied(reader)
        reader.execute("SET ROLE limited")
        with pytest.raises(psycopg2.errors.InsufficientPrivilege, match="table fact"):
            reader.execute(REPORT)
        assert not engine_trace(reader, "guard")
        reader.execute("SET ROLE analyst")
        _report(reader, EXPECTED, "duck_delta", "bypass")
        reader.execute(RC)
        reader.execute("DECLARE held NO SCROLL CURSOR FOR " + REPORT)
        writer.execute("REVOKE ltap_analytics FROM analyst")
        catch_up(writer, monitor)
        with pytest.raises(
            psycopg2.errors.InsufficientPrivilege, match="LTAP execution role changed"
        ):
            reader.execute("FETCH ALL FROM held")
        reader.execute("ROLLBACK")
        _denied(reader)
        writer.execute("GRANT ltap_analytics TO analyst")
        catch_up(writer, monitor)
        _report(reader, EXPECTED, "duck_delta", "bypass")

        reader.execute(RC)
        reader.execute("DECLARE held NO SCROLL CURSOR FOR " + REPORT)
        writer.execute("CREATE FOREIGN DATA WRAPPER duckdb")
        catch_up(writer, monitor)
        with pytest.raises(
            psycopg2.errors.InsufficientPrivilege, match="LTAP execution role changed"
        ):
            reader.execute("FETCH ALL FROM held")
        reader.execute("ROLLBACK")
        _denied(reader)
        writer.execute("DROP FOREIGN DATA WRAPPER duckdb")
        catch_up(writer, monitor)
        _report(reader, EXPECTED, "duck_delta", "bypass")

        # The replacement has the same name and members, but cannot
        # authorize a portal admitted by the previous group.
        reader.execute(RC)
        reader.execute("DECLARE held NO SCROLL CURSOR FOR " + REPORT)
        writer.execute("ALTER ROLE ltap_analytics RENAME TO original_group")
        _group(primary)
        catch_up(writer, monitor)
        with pytest.raises(
            psycopg2.errors.InsufficientPrivilege, match="LTAP execution role changed"
        ):
            reader.execute("FETCH ALL FROM held")
        reader.execute("ROLLBACK")
        _report(reader, EXPECTED, "duck_delta", "bypass")
        writer.execute("ALTER ROLE ltap_analytics LOGIN")
        catch_up(writer, monitor)
        _denied(reader)
        writer.execute("ALTER ROLE ltap_analytics NOLOGIN")
        catch_up(writer, monitor)
        _report(reader, EXPECTED, "duck_delta", "bypass")

        reader.execute("RESET ROLE")
        reader.execute("SET duckdb.threads=5")
        reader.execute("SET ROLE analyst")
        _denied(reader)
