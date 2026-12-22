"""Measure one uninterrupted ff30 retention interval on a disposable PG17 tenant."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any

import pytest
from fixtures.ltap_cache import configure, engine_trace, trace
from fixtures.ltap_guard import REPORT, replica_settings, schema
from fixtures.ltap_rc import require_replica, table_scans
from fixtures.utils import USE_LFC, query_scalar

from performance.test_ltap_engine_mix import (
    _mappings,
    _page_counters,
    _prompt_barrier,
    _visibility,
    _writer_state,
)
from performance.test_ltap_mix import NO_CACHE

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from fixtures.neon_fixtures import NeonEnv, PgBin
    from psycopg2.extensions import cursor

pytestmark = [
    pytest.mark.skipif(not os.getenv("LTAP_CAPACITY"), reason="Dedicated retention experiment"),
    pytest.mark.timeout(6000),
]

PREPARE_REPORT = "PREPARE ltap_capacity_report AS " + REPORT
EXECUTE_REPORT = "EXECUTE ltap_capacity_report"


def _us() -> int:
    return time.time_ns() // 1000


def _stats(cur: cursor) -> dict[str, Any]:
    cur.execute("SELECT pg_stat_clear_snapshot()")
    stats = query_scalar(
        cur,
        """
        SELECT row_to_json(s) FROM (
          SELECT relid::text AS oid, pg_relation_filenode(relid)::text AS file,
                 pg_relation_size(relid) AS heap_bytes, pg_indexes_size(relid) AS index_bytes,
                 n_tup_upd, n_tup_hot_upd, n_tup_newpage_upd, n_dead_tup,
                 vacuum_count, autovacuum_count, current_setting('autovacuum') AS autovacuum,
                 pg_current_wal_flush_lsn() AS flush_lsn
            FROM pg_stat_user_tables WHERE relid = 'public.pgbench_accounts'::regclass
        ) s""",
    )
    return dict(stats, **_page_counters(cur), at_us=_us())


def _balances(cur: cursor) -> dict[str, Any]:
    # A global balance can hide two compensating errors. Check every account.
    result: dict[str, Any] = query_scalar(
        cur,
        """
        WITH history AS (
          SELECT aid, count(*) AS n, sum(delta) AS total FROM pgbench_history GROUP BY aid
        )
        SELECT json_build_object(
          'rows', count(*), 'min', min(a.aid), 'max', max(a.aid),
          'history', coalesce(sum(h.n),0), 'delta', coalesce(sum(h.total),0),
          'balance', sum(a.abalance),
          'errors', count(*) FILTER (WHERE a.aid IS NULL OR
                                    a.abalance IS DISTINCT FROM coalesce(h.total,0)))
        FROM pgbench_accounts a FULL JOIN history h ON a.aid=h.aid""",
    )
    return result


def _sample(cur: cursor) -> dict[str, Any]:
    """Follow the same keys, including physical tuple placement, across cleanup and reuse."""
    start = _us()
    cur.execute("""
        WITH anchors AS MATERIALIZED (
          SELECT a.aid, (a.ctid::text::point)[0]::int AS blk,
                 (a.ctid::text::point)[1]::int AS off, a.xmin::text AS xmin
          FROM generate_series(0,2047) AS g(i)
          CROSS JOIN LATERAL (
             SELECT aid, ctid, xmin FROM pgbench_accounts
              WHERE aid = 1 + i*47 OFFSET 0
          ) a
        ), raw AS MATERIALIZED (
          SELECT *, get_raw_page('public.pgbench_accounts',blk) AS buf FROM anchors
        )
        SELECT aid, blk, off, xmin, h.lower, h.upper, t.len, t.old
        FROM raw CROSS JOIN LATERAL page_header(buf) h
        CROSS JOIN LATERAL (
           SELECT max(lp_len) FILTER (WHERE lp=off AND lp_flags=1 AND t_xmin::text=xmin) AS len,
                  count(*) FILTER (WHERE lp_flags=1 AND t_xmax <> '0'::xid) AS old
           FROM heap_page_items(buf)
        ) t ORDER BY aid""")
    pages = [
        dict(
            zip(
                ("aid", "block", "offset", "xmin", "lower", "upper", "length", "old"),
                row,
                strict=True,
            )
        )
        for row in cur.fetchall()
    ]
    return dict(start_us=start, end_us=_us(), pages=pages, stats=_stats(cur))


def _bench(
    pg_bin: PgBin,
    output: Path,
    dsn: str,
    name: str,
    seconds: int,
    during: Callable[[subprocess.Popen[bytes], float], None] | None = None,
) -> dict[str, Any]:
    if name == "init":
        flags = ["-i", "-s1", "-I", "dtGvp", "-F30"]
    else:
        duration = f"-T{seconds}" if name == "stream" else "-t625"
        flags = [
            "-N",
            "-n",
            "-c16",
            "-j4",
            "--random-seed=42",
            duration,
            "-l",
            f"--log-prefix={output / name}",
        ]
    command = [str(pg_bin.pg_bin_path / "pgbench"), *flags, dsn]
    base = output / f"pgbench_{name}"
    with (
        base.with_suffix(".stdout").open("wb") as out,
        base.with_suffix(".stderr").open("wb") as err,
    ):
        out.write(("# " + " ".join(command) + "\n\n").encode())
        out.flush()
        start = _us()
        begin = time.monotonic()
        proc = subprocess.Popen(command, env=pg_bin.env, stdout=out, stderr=err)
        try:
            if during is not None:
                during(proc, begin)
            proc.wait(timeout=max(1, begin + (seconds + 90 if during else 300) - time.monotonic()))
            if proc.returncode:
                raise subprocess.CalledProcessError(proc.returncode, command)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=10)
        return dict(
            pid=proc.pid,
            start_us=start,
            end_us=_us(),
            elapsed_us=round((time.monotonic() - begin) * 1e6),
        )


def test_ltap_capacity(neon_simple_env: NeonEnv, pg_bin: PgBin, test_output_dir: Path) -> None:
    seconds = int(os.environ["LTAP_CAPACITY"])
    assert USE_LFC and seconds in (30, 1800)
    buffers = os.environ["LTAP_CAPACITY_BUFFERS"]
    buffer_bytes = {"256MB": 256 << 20, "16GB": 16 << 30}[buffers]
    cuts = (5, 15) if seconds == 30 else (300, 900)
    env = neon_simple_env
    path = test_output_dir / "capacity.json"
    data: dict[str, Any] = dict(
        seconds=seconds,
        tenant=str(env.initial_tenant),
        timeline=str(env.initial_timeline),
        reports=[],
        points=[],
        mappings={},
        waits=[],
    )
    primary = env.endpoints.create_start(
        "main",
        config_lines=[
            f"shared_buffers={buffers}",
            "synchronous_commit=on",
            "autovacuum=on",
            *NO_CACHE,
        ],
    )
    primary.safe_psql_many(
        [
            "CREATE EXTENSION neon",
            "CREATE EXTENSION pageinspect",
            "CREATE ROLE ltap_analytics NOLOGIN",
            "CREATE ROLE analyst LOGIN IN ROLE ltap_analytics",
            *schema(),
            "INSERT INTO fact SELECT i,i%32,i%97 FROM generate_series(1,65536) i",
            "INSERT INTO weights SELECT i%32,i/32+1 FROM generate_series(0,1023) i",
            "VACUUM (ANALYZE) fact",
            "VACUUM (ANALYZE) weights",
            "GRANT SELECT ON fact,weights TO analyst",
            "CREATE TABLE warmup(i int)",
        ]
    )
    dsn = primary.connstr()
    data["dsn"] = dsn
    data["output_dir"] = str(test_output_dir)
    data["init"] = _bench(pg_bin, test_output_dir, dsn, "init", seconds)
    guard = replica_settings(env)
    guard[guard.index("shared_preload_libraries='neon,pg_duckdb'")] = (
        "shared_preload_libraries='neon,ltap_replica'"
    )
    replica = env.endpoints.new_replica_start(
        primary,
        config_lines=[
            "shared_buffers=32MB",
            "synchronous_commit=on",
            "neon.max_file_cache_size=256MB",
            "neon.file_cache_size_limit=256MB",
            "neon.running_xacts_overflow_policy=wait",
            *guard,
            "ltap.track_pages=on",
            "ltap.replica_reports=on",
        ],
    )
    expected = [0] * 32
    for i in range(1, 65537):
        expected[i % 32] += i % 97 * 528

    with (
        primary.cursor(options="-cstatement_timeout=900s") as writer,
        primary.cursor() as pending,
        replica.cursor(options="-cstatement_timeout=5s") as monitor,
        replica.cursor(user="analyst") as reader,
    ):

        def save() -> None:
            path.with_suffix(".tmp").write_text(json.dumps(data) + "\n")
            path.with_suffix(".tmp").replace(path)

        def barrier(phase: str) -> None:
            flush = query_scalar(writer, "SELECT pg_current_wal_flush_lsn()")
            item = _prompt_barrier(writer, monitor)
            data["waits"].append(
                dict(
                    item,
                    phase=phase,
                    flush_lsn=flush,
                    monitor_pid=monitor.connection.get_backend_pid(),
                    at_us=_us(),
                )
            )

        def report(phase: str) -> None:
            reader.connection.notices.clear()
            start = _us()
            reader.execute(EXECUTE_REPORT)
            rows = reader.fetchall()
            end = _us()
            assert reader.query == EXECUTE_REPORT.encode()
            action, stats = trace(reader, "duck_delta")
            metrics = engine_trace(reader, "duck_delta")
            assert rows == list(enumerate(expected)) and not table_scans(reader)
            # Keep real DuckDB bypasses and overflows. Replay counts these as
            # capacity failures without losing the later cleanup observations.
            data["reports"].append(
                dict(
                    phase=phase,
                    pid=reader.connection.get_backend_pid(),
                    query=EXECUTE_REPORT,
                    start_us=start,
                    end_us=end,
                    rows=rows,
                    action=action,
                    stats=stats,
                    engine=metrics,
                )
            )

        def observe(point: int) -> None:
            start = _us()
            state = _writer_state(pending, writer)
            assert (
                state["backend_xid"]
                == state["assigned_xid"]
                == state["snapshot_xmin"]
                == data["xid"]
            )
            visible = _visibility(monitor, _us(), pending=True)
            data["points"].append(
                dict(
                    point=point,
                    start_us=start,
                    writer=state,
                    visibility=visible,
                    stats=_stats(writer),
                )
            )

        def during(proc: subprocess.Popen[bytes], begin: float) -> None:
            # The report connection is used by this thread alone. Sampling
            # the two intermediate checkpoints cannot delay its schedule.
            with ThreadPoolExecutor(max_workers=1) as pool:
                job = None
                for slot in range(seconds * 2):
                    if slot in (2 * cuts[0], 2 * cuts[1]):
                        if job:
                            job.result(timeout=1)
                        time.sleep(max(0, begin + slot / 2 - time.monotonic()))
                        job = pool.submit(observe, slot // 2)
                    due = begin + slot / 2 + 0.25
                    time.sleep(max(0, due - time.monotonic()))
                    if job and job.done():
                        job.result()
                        job = None
                        save()
                    assert proc.poll() is None and time.monotonic() - due < 0.2
                    report("held")
                    if slot % 10 == 0:
                        if (
                            shutil.disk_usage(test_output_dir).free < 2 << 30
                            or sum(p.stat().st_size for p in test_output_dir.glob("stream.*"))
                            > 8 << 30
                        ):
                            raise RuntimeError("Capacity run exceeded disk budget")
                if job:
                    job.result(timeout=5)

        try:
            writer.execute("SET work_mem='128MB'")
            writer.execute("SET max_parallel_workers_per_gather=0")
            writer.execute("""DO $$ BEGIN FOR i IN 1..1025 LOOP
                INSERT INTO warmup VALUES(i); COMMIT; END LOOP; END $$""")
            barrier("init")
            require_replica(monitor, replica, 256 << 20)
            data["ports"] = dict(primary=primary.pg_port, replica=replica.pg_port)
            data["endpoints"] = {}
            for role, cur in (("primary", writer), ("replica", monitor)):
                identity = query_scalar(
                    cur,
                    """SELECT json_build_object(
                        'tenant',current_setting('neon.tenant_id'),
                        'timeline',current_setting('neon.timeline_id'),
                        'port',inet_server_port(),'recovery',pg_is_in_recovery())""",
                )
                data["endpoints"][role] = identity
                assert identity == dict(
                    tenant=data["tenant"],
                    timeline=data["timeline"],
                    port=data["ports"][role],
                    recovery=role == "replica",
                )
            configure(reader, "duck_delta")
            data["layout"] = query_scalar(
                writer,
                """
                SELECT json_build_array(current_setting('shared_buffers'),
                       pg_size_bytes(current_setting('neon.file_cache_size_limit')),
                       current_setting('synchronous_commit'),current_setting('fsync'),reloptions)
                FROM pg_class WHERE oid='public.pgbench_accounts'::regclass""",
            )
            assert data["layout"][0] == buffers
            data["replica"] = query_scalar(
                monitor,
                """
                SELECT json_build_array(current_setting('shared_buffers'),
                       pg_size_bytes(current_setting('neon.file_cache_size_limit')),
                       current_setting('transaction_isolation'),current_setting('ltap.track_pages'),
                       current_setting('ltap.replica_reports'))""",
            )
            reader_pid = reader.connection.get_backend_pid()
            monitor_pid = monitor.connection.get_backend_pid()
            data["mappings"]["before_plan"] = _mappings(reader_pid, monitor_pid)
            reader.execute(PREPARE_REPORT)
            data["explain"] = "EXPLAIN (FORMAT JSON) " + EXECUTE_REPORT
            data["plan"] = query_scalar(reader, data["explain"])[0]["Plan"]
            data["mappings"]["after_plan"] = _mappings(reader_pid, monitor_pid)
            assert data["plan"].get("Custom Plan Provider") == "LTAPReport"
            report("build")
            data["mappings"]["after_first"] = _mappings(reader_pid, monitor_pid)
            pending.execute("BEGIN")
            pending.execute("INSERT INTO warmup VALUES (-1)")
            data["writer_pid"] = pending.connection.get_backend_pid()
            data["xid"] = query_scalar(pending, "SELECT pg_current_xact_id()::text")
            data["writer_buffers"] = query_scalar(
                pending,
                """SELECT json_build_object(
                    'pid',pg_backend_pid(),'port',inet_server_port(),
                    'xid',pg_current_xact_id_if_assigned()::text,
                    'bytes',pg_size_bytes(current_setting('shared_buffers')))""",
            )
            assert data["writer_buffers"] == dict(
                pid=data["writer_pid"], port=primary.pg_port, xid=data["xid"], bytes=buffer_bytes
            )
            writer.execute("INSERT INTO warmup VALUES (-2)")
            barrier("pending")
            observe(0)
            report("pending")
            save()
            data["stream"] = _bench(pg_bin, test_output_dir, dsn, "stream", seconds, during)
            observe(seconds)
            save()
            data["full"] = _sample(writer)
            save()
            data["full"]["writer"] = _writer_state(pending, writer)
            data["commit_start_us"] = _us()
            pending.execute("COMMIT")
            data["commit_end_us"] = _us()
            assert pending.statusmessage == "COMMIT"
            barrier("resolved")
            data["both"] = _visibility(monitor, _us(), pending=False)
            data["released"] = _writer_state(pending, writer)
            report("resolved")
            data["prepared"] = query_scalar(
                reader,
                """SELECT row_to_json(p) FROM (
                    SELECT pg_backend_pid() AS pid, name, statement, generic_plans, custom_plans
                    FROM pg_prepared_statements WHERE name='ltap_capacity_report'
                ) p""",
            )
            # EXPLAIN EXECUTE also selects a generic plan on PG17.
            assert data["prepared"] == dict(
                pid=reader_pid,
                name="ltap_capacity_report",
                statement=PREPARE_REPORT,
                generic_plans=2 * seconds + 4,
                custom_plans=0,
            )
            save()
            data["before"] = _balances(writer)
            data["vacuum_start_us"] = _us()
            writer.execute("VACUUM (TRUNCATE FALSE) public.pgbench_accounts")
            data["vacuum_end_us"] = _us()
            data["vacuum"] = writer.statusmessage
            writer.execute("SELECT pg_stat_force_next_flush()")
            data["clean"] = _sample(writer)
            data["after"] = _balances(writer)
            save()
            data["reuse"] = _bench(pg_bin, test_output_dir, dsn, "reuse", seconds)
            data["reused"] = _sample(writer)
            data["final"] = _balances(writer)
        finally:
            save()
