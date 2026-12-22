"""Timed single-statement reports across independent PG17 replica backends."""

from __future__ import annotations

import json
import os
import time
from typing import TYPE_CHECKING, Any

import pytest
from fixtures.ltap import catch_up
from fixtures.ltap_cache import configure, engine_trace, instance_trace, trace
from fixtures.ltap_guard import REPORT
from fixtures.ltap_rc import table_scans
from fixtures.utils import query_scalar, wait_until

from performance.test_ltap_engine_mix import _mappings

if TYPE_CHECKING:
    from pathlib import Path

    from fixtures.neon_fixtures import NeonEnv
    from psycopg2.extensions import cursor

pytestmark = pytest.mark.skipif(
    os.getenv("LTAP_SHARED_BENCH") != "1", reason="dedicated shared Arrow measurements"
)

SESSION = """SELECT pg_backend_pid(),current_user,r.oid,d.oid,pg_is_in_recovery(),
    current_setting('neon.tenant_id'),current_setting('neon.timeline_id'),
    current_setting('transaction_isolation'),current_setting('shared_buffers'),
    pg_size_bytes(current_setting('neon.file_cache_size_limit')),
    current_setting('duckdb.threads'),current_setting('duckdb.max_memory'),
    current_setting('ltap.report_mode'),current_setting('ltap.slots'),
    current_setting('ltap.verify'),current_setting('ltap.shared_groups'),
    current_setting('ltap.page_slots'),current_setting('ltap.track_pages'),
    current_setting('ltap.replica_reports')
    FROM pg_roles r,pg_database d WHERE r.rolname=current_user AND d.datname=current_database()"""


def _read_counts(monitor: cursor, reader: cursor) -> tuple[int, int]:
    reader.execute("SELECT pg_stat_force_next_flush()")
    monitor.execute("""SELECT heap_blks_read,heap_blks_hit FROM pg_statio_user_tables
                       WHERE relid='public.fact'::regclass""")
    ((reads, hits),) = monitor.fetchall()
    return reads, hits


def _session(reader: cursor, monitor: cursor, mode: str) -> dict[str, Any]:
    configure(reader, mode)
    reader.execute(SESSION)
    # This postmaster setting is restricted to privileged observers.
    settings = (*reader.fetchall()[0], query_scalar(monitor, "SHOW shared_preload_libraries"))
    assert settings[14] == "off"
    pid = reader.connection.get_backend_pid()
    monitor_pid = monitor.connection.get_backend_pid()
    before = _mappings(pid, monitor_pid)
    plan = query_scalar(reader, "EXPLAIN (FORMAT JSON) " + REPORT)[0]["Plan"]
    after = _mappings(pid, monitor_pid)
    return dict(
        settings=settings,
        plan=plan,
        mappings=dict(before_plan=before, after_plan=after),
        ready_ns=time.monotonic_ns(),
    )


def _sample(
    reader: cursor, monitor: cursor, mode: str, phase: str, expected: list[int]
) -> dict[str, Any]:
    from fixtures.ltap_shared import shared_trace

    before = _read_counts(monitor, reader)
    reader.connection.notices.clear()
    start = time.monotonic_ns()
    reader.execute(REPORT)
    rows = reader.fetchall()
    end = time.monotonic_ns()
    assert rows == list(enumerate(expected))
    assert reader.description and [d.type_code for d in reader.description] == [23, 20]
    assert not table_scans(reader)
    notices = list(reader.connection.notices)
    assert not any("LTAP reference" in n or "LTAP bound" in n for n in notices)
    active = mode == "duck_delta"
    if not active:
        assert not any("LTAP" in n for n in notices)
    action, stats = trace(reader, mode) if active else ("native", {})
    instance = instance_trace(reader) if active else {}
    engine = engine_trace(reader, mode)
    shared = shared_trace(reader)
    after = _read_counts(monitor, reader)
    return dict(
        phase=phase,
        start_ns=start,
        end_ns=end,
        pid=reader.connection.get_backend_pid(),
        rows=rows,
        action=action,
        stats=stats,
        engine=engine,
        instance=instance,
        shared=shared,
        before=before,
        after=after,
        notices=notices,
    )


def test_ltap_shared(neon_simple_env: NeonEnv, test_output_dir: Path) -> None:
    from fixtures.ltap_shared import replicas

    env = neon_simple_env
    key = os.environ["LTAP_SHARED_ARM"]
    assert key in ("A", "B", "P", "S")
    mode = "duck_delta" if key in ("P", "S") else "guard"
    groups = 8 if key == "S" else 0
    primary, replica = replicas(env, groups=groups, page_slots=65536, verify=False)
    expected = [0] * 32
    for i in range(1, 65537):
        expected[i % 32] += i % 97 * 528
    data: dict[str, Any] = dict(
        arm=key,
        build=json.loads(os.environ["LTAP_SHARED_BUILD"]),
        tenant=str(env.initial_tenant),
        timeline=str(env.initial_timeline),
        sql=REPORT,
    )
    with primary.cursor() as writer, replica.cursor() as monitor:
        monitor_pid = monitor.connection.get_backend_pid()
        data["initial"] = str(catch_up(writer, monitor))
        data["heap_bytes"] = query_scalar(monitor, "SELECT pg_relation_size('public.fact')")
        data["reservation"] = query_scalar(
            monitor,
            "SELECT coalesce(sum(size),0)::bigint FROM pg_shmem_allocations WHERE name='LTAP shared Arrow'",
        )
        writer.execute("""SELECT current_setting('neon.tenant_id'),current_setting('neon.timeline_id'),
                             current_setting('shared_buffers'),pg_size_bytes(current_setting('neon.file_cache_size_limit')),
                             current_setting('synchronous_commit'),pg_is_in_recovery()""")
        data["primary"] = writer.fetchall()[0]
        with replica.cursor(user="analyst") as builder:
            builder_pid = builder.connection.get_backend_pid()
            first = _session(builder, monitor, mode)
            samples = [_sample(builder, monitor, mode, "first", expected)]
            first["mappings"]["after_first"] = _mappings(builder_pid, monitor_pid)

        def disconnected() -> int:
            count = query_scalar(
                monitor, f"SELECT count(*) FROM pg_stat_activity WHERE pid={builder_pid}"
            )
            assert count == 0
            return int(count)

        data["exit"] = dict(
            pid=builder_pid,
            remaining=wait_until(disconnected, interval=0.01),
            at_ns=time.monotonic_ns(),
        )
        with replica.cursor(user="analyst") as reader:
            reader_pid = reader.connection.get_backend_pid()
            assert reader_pid != builder_pid
            second = _session(reader, monitor, mode)
            samples.append(_sample(reader, monitor, mode, "independent", expected))
            second["mappings"]["after_first"] = _mappings(reader_pid, monitor_pid)
            for i in range(1, 4):
                samples.append(_sample(reader, monitor, mode, f"warm{i}", expected))
            writer.execute("SELECT id,bucket,amount,ctid::text FROM public.fact WHERE id=1")
            old = writer.fetchall()[0]
            begin = time.monotonic_ns()
            writer.execute(
                "UPDATE public.fact SET amount=amount+1 WHERE id=1 RETURNING id,bucket,amount,ctid::text"
            )
            ack = time.monotonic_ns()
            (new,) = writer.fetchall()
            target = catch_up(writer, monitor)
            data["change"] = dict(
                start_ns=begin,
                ack_ns=ack,
                target=str(target),
                old=old,
                new=new,
                replay=query_scalar(monitor, "SELECT pg_last_wal_replay_lsn()"),
                done_ns=time.monotonic_ns(),
            )
            expected[1] += 528
            samples.append(_sample(reader, monitor, mode, "changed", expected))
            second["final"] = _mappings(reader_pid, monitor_pid)
    data.update(sessions=[first, second], samples=samples)
    (test_output_dir / "shared.json").write_text(json.dumps(data, indent=2) + "\n")
