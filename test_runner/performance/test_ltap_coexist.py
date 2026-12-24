"""Timed publication and transaction streams. One new Neon tenant per arm."""

from __future__ import annotations

import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from typing import TYPE_CHECKING, Any

import pytest
from fixtures.common_types import Lsn
from fixtures.pageserver.utils import wait_for_last_record_lsn
from fixtures.utils import query_scalar

from performance.test_ltap_baseline_tp import INGEST_COUNTERS, _check_run
from performance.test_ltap_mix import NO_CACHE

if TYPE_CHECKING:
    from pathlib import Path

    from fixtures.ltap_coexist import Stream
    from fixtures.ltap_incremental import _EventCut
    from fixtures.neon_fixtures import NeonEnvBuilder, PgBin
    from fixtures.remote_storage import MockS3Server
    from mypy_boto3_s3 import S3Client
    from psycopg2.extensions import cursor

pytestmark = pytest.mark.skipif(
    os.getenv("LTAP_COEXIST") != "1", reason="dedicated coexistence matrix"
)

SETTINGS = """SELECT current_database(),oid,current_setting('neon.tenant_id'),
    current_setting('neon.timeline_id'),current_setting('shared_buffers'),
    current_setting('synchronous_commit'),current_setting('fsync'),
    pg_size_bytes(current_setting('neon.file_cache_size_limit')), current_setting('wal_level')
    FROM pg_database WHERE datname=current_database()"""
FLUSH = "SELECT pg_current_wal_flush_lsn()"
HISTORY = "SELECT count(*) FROM pgbench_history"
JOINT_CHECKPOINT = 8 << 20


def _anchor() -> tuple[int, int, int]:
    return time.time_ns(), time.monotonic_ns(), time.time_ns()


def _started(directory: Path, origin: int) -> tuple[tuple[int, int, int], str]:
    """Wait for evidence that this pgbench process has sampled its epoch shift."""
    while time.monotonic_ns() - origin < 1_000_000_000:
        for path in directory.glob("txn.*"):
            with path.open() as log:
                first = log.readline()
            if first.endswith("\n"):
                return _anchor(), first
        time.sleep(0.001)
    raise TimeoutError("no completed pgbench transaction during startup")


def _project(result: dict[str, Any]) -> None:
    """Use one offset for all timestamps compared with PG17's transaction log."""
    clock = result["clock"]
    anchors = clock["anchors"]
    lo = max(left - mono for left, mono, right in anchors)
    hi = min(right - mono for left, mono, right in anchors)
    assert lo <= hi, "wall clock stepped during pgbench startup"
    offset = clock["offset_us"] = (lo + hi) // 2000

    def project(record: dict[str, Any], *fields: str) -> None:
        for field in fields:
            key = field + "_us"
            record["wall_" + key] = record[key]
            record[key] = record[field + "_ns"] // 1000 + offset

    project(result, "origin")
    for event in result["events"]:
        project(event, "ack")
        if "attempts" in event:
            project(event, "done")
            for attempt in event["attempts"]:
                project(attempt, "start", "commit")
    if "reports" in result:
        reports = result["reports"]
        for sample in (reports["first"], reports["repeat"], *reports["samples"]):
            project(sample, "start", "inner_start", "inner_end", "end")


def _change(
    cur: cursor, index: int, due: int, publisher: Stream | None
) -> tuple[dict[str, Any], _EventCut | None]:
    scenario = ("append", "sparse", "hot")[index % 3]
    value = "ashbti"[index]
    keys = [
        list(range(6401 + index // 3 * 100, 6501 + index // 3 * 100)),
        list(range(1, 6401, 64)),
        list(range(1, 101)),
    ][index % 3]
    time.sleep(max(0, (due - time.monotonic_ns()) / 1e9))
    start = time.monotonic_ns()
    if scenario == "append":
        cur.execute(
            "INSERT INTO items SELECT unnest(%s),repeat(%s,240) RETURNING id,value", (keys, value)
        )
    else:
        cur.execute(
            "UPDATE items SET value=repeat(%s,240) WHERE id=ANY(%s) RETURNING id,value",
            (value, keys),
        )
    ack = time.monotonic_ns()
    wall = time.time_ns() // 1000
    if publisher and publisher.visibility:
        publisher.visibility.commits.append((ack, keys, value * 240))
    delta = sorted(cur.fetchall())
    assert delta == [(key, value * 240) for key in keys]
    event = dict(
        scenario=scenario,
        due_ns=due,
        start_ns=start,
        ack_ns=ack,
        ack_us=wall,
        delta=delta,
        flush=int(Lsn(query_scalar(cur, FLUSH))),
    )
    target = publisher.capture(event) if publisher else None
    if target:
        assert ack < target.captured.checked_ns < due + 2_000_000_000
    return event, target


def test_ltap_coexist(
    neon_env_builder: NeonEnvBuilder,
    pg_bin: PgBin,
    mock_s3_server: MockS3Server,
    mock_s3_client: S3Client,
    test_output_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from fixtures.ltap_coexist import Stream, traffic
    from fixtures.ltap_coexist_report import Reports, maintenance, prepare_inputs

    monkeypatch.setenv("AWS_REQUEST_CHECKSUM_CALCULATION", "WHEN_REQUIRED")
    monkeypatch.setenv("AWS_RESPONSE_CHECKSUM_VALIDATION", "WHEN_REQUIRED")
    mode = os.environ["LTAP_COEXIST_MODE"]
    profile = os.environ["LTAP_COEXIST_PROFILE"]
    phase4 = profile == "phase4"
    joint = phase4 or profile == "joint"
    assert mode in tuple("ABHIJ" if joint else "ABFPQRDLXY")
    seconds = 60 if joint else 42
    spacing = 8 if joint else 2
    tp = "postgres" if joint else "tp"
    conf = {"lsn_lease_length": "5m"}
    if joint:
        conf["checkpoint_distance"] = str(JOINT_CHECKPOINT)
    env = neon_env_builder.init_start(initial_tenant_conf=conf)
    ps = env.pageserver.http_client()
    tenant, timeline = env.initial_tenant, env.initial_timeline

    def checkpoint() -> dict[str, Any]:
        distance = ps.tenant_config(tenant).effective_config["checkpoint_distance"]
        assert distance == JOINT_CHECKPOINT
        return dict(tenant=str(tenant), checkpoint_distance=distance, at_ns=time.monotonic_ns())

    begin = time.monotonic_ns()
    primary = env.endpoints.create_start(
        "main",
        config_lines=[
            "shared_buffers=256MB",
            "synchronous_commit=on",
            "wal_level=logical",
            *NO_CACHE,
        ],
    )
    result: dict[str, Any] = dict(
        mode=mode,
        port=primary.pg_port,
        output_dir=str(test_output_dir),
        endpoints={},
        seconds=seconds,
        primary_ns=time.monotonic_ns() - begin,
        tenant=str(tenant),
        timeline=str(timeline),
        build=json.loads(os.environ["LTAP_COEXIST_BUILD"]),
    )
    if joint:
        result["checkpoints"] = [checkpoint()]
        prepare_inputs(primary)
        result["maintenance"] = [maintenance(primary)]
    else:
        primary.safe_psql("CREATE DATABASE tp")
    primary.safe_psql("""CREATE TABLE items(id integer PRIMARY KEY,value text NOT NULL)
                WITH (autovacuum_enabled=false,fillfactor=80);
            INSERT INTO items SELECT g,repeat('x',240) FROM generate_series(1,6400) g""")
    with ExitStack() as stack:
        source = stack.enter_context(primary.cursor())
        cur = stack.enter_context(primary.cursor(dbname=tp))
        for name, conn in [("source", source), ("workload", cur)]:
            conn.execute("SELECT inet_server_port(),pg_is_in_recovery(),current_user")
            result["endpoints"][name] = conn.fetchall()[0]
            assert result["endpoints"][name] == (primary.pg_port, False, "cloud_admin")
            conn.execute(SETTINGS)
            result[name] = conn.fetchall()[0]
            assert result[name][2:] == (
                str(tenant),
                str(timeline),
                "256MB",
                "on",
                "off",
                0,
                "logical",
            )
        assert (result["workload"][1] == result["source"][1]) == joint
        result["preload"] = query_scalar(source, "SHOW shared_preload_libraries")
        assert "ltap_replica" not in result["preload"] and "pg_duckdb" not in result["preload"]
        dsn = primary.connstr(dbname=tp)
        result["dsn"] = dsn
        pg_bin.run_capture(["pgbench", "-i", "-s1", "-I", "dtGvp", "-F30", dsn])
        result["layout"] = query_scalar(
            cur, "SELECT reloptions FROM pg_class WHERE oid='public.pgbench_accounts'::regclass"
        )
        assert result["layout"] == ["fillfactor=30"]
        cmd = ["pgbench", "-N", "-n", "-c4", "-j1", "--random-seed=42"]
        _check_run(pg_bin.run_capture([*cmd, "-t250", dsn]), 250)
        initial = query_scalar(cur, HISTORY)
        assert initial == 1000
        reports = None
        if joint:
            if mode in ("H", "J"):
                reports = Reports(stack, primary, result.setdefault("reports", {}), phase4=phase4)
            # Pass bootstrap's next-XID rounding before the first measured read.
            source.execute("""DO $$ BEGIN FOR i IN 1..1025 LOOP
                INSERT INTO warmup VALUES(i); COMMIT;
                END LOOP; END $$""")
            if reports:
                reports.bootstrap(source)
        stream = None
        if mode not in ("A", "B", "H"):
            begin = time.monotonic_ns()
            stream = Stream(
                stack,
                mode,
                primary,
                test_output_dir,
                mock_s3_server,
                mock_s3_client,
                monkeypatch,
                result.setdefault("publication", {}),
                phase4=phase4,
            )
            result["bootstrap_ns"] = time.monotonic_ns() - begin

        start_lsn = query_scalar(cur, FLUSH)
        start = Lsn(start_lsn)
        first = wait_for_last_record_lsn(ps, tenant, timeline, start)
        before = ps.get_metrics_values(INGEST_COUNTERS)
        first_bytes = traffic()
        # Independent queues prevent a slow upload or retry from delaying the next source commit.
        with ThreadPoolExecutor(1) as updates, ThreadPoolExecutor(3 if phase4 else 2) as consumers:
            if phase4:
                before_launch = _anchor()
                origin = before_launch[1]
                result.update(origin_ns=origin, origin_us=before_launch[2] // 1000)
                started = consumers.submit(_started, test_output_dir, origin)
            else:
                origin = time.monotonic_ns()
                result.update(origin_ns=origin, origin_us=time.time_ns() // 1000)
            changes = [
                updates.submit(
                    _change,
                    source,
                    i,
                    origin + (500 + spacing * 1000 * i) * 1_000_000,
                    stream if mode != "L" else None,
                )
                for i in range(6)
            ]

            def publish() -> None:
                if stream is not None:
                    try:
                        for i, change in enumerate(changes):
                            event, target = change.result()
                            stream.publish(event, target, inject=not joint and i == 1)
                    except Exception:
                        if stream.visibility:
                            stream.visibility.failed_ns = time.monotonic_ns()
                        raise

            publication = consumers.submit(publish)
            report_job = consumers.submit(reports.run, origin) if reports else None
            pg_bin.run_capture(
                [*cmd, f"-T{seconds}", "-l", f"--log-prefix={test_output_dir}/txn", dsn]
            )
            end_lsn = query_scalar(cur, FLUSH)
            end = Lsn(end_lsn)
            last = wait_for_last_record_lsn(ps, tenant, timeline, end)
            result.update(
                elapsed_ns=time.monotonic_ns() - origin,
                loopback_bytes=traffic() - first_bytes,
                counters=[before, ps.get_metrics_values(INGEST_COUNTERS)],
                flush_lsn=[start_lsn, end_lsn],
                flush=[int(start), int(end)],
                last_record=[int(first), int(last)],
                warmup=initial,
                transactions=query_scalar(cur, HISTORY) - initial,
            )
            (raw,) = test_output_dir.glob("txn.*")
            result["transaction_log"] = str(raw)
            publication.result()
            if report_job:
                report_job.result()
            result["events"] = [change.result()[0] for change in changes]
            if phase4:
                after_launch, first_line = started.result()
                result["clock"] = dict(anchors=[before_launch, after_launch], first_line=first_line)
                _project(result)
        if reports:
            reports.finish(source)
        if joint:
            result["maintenance"].append(maintenance(primary))
            result["checkpoints"].append(checkpoint())
        if stream:
            stream.finish()
        (test_output_dir / "coexist.json").write_text(json.dumps(result, indent=2) + "\n")
