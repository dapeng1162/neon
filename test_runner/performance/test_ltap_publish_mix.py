"""Overlap a single confirmed eight-page-group publication with the PG17 TP stream."""

from __future__ import annotations

import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from dataclasses import asdict
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import pytest
from fixtures.common_types import Lsn
from fixtures.ltap_incremental import advance, register
from fixtures.ltap_open_reader import native_reader
from fixtures.pageserver.utils import wait_for_last_record_lsn
from fixtures.utils import USE_LFC

from performance.test_ltap_baseline_tp import measure_tp

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from fixtures.benchmark_fixture import NeonBenchmarker
    from fixtures.neon_fixtures import NeonEnvBuilder, PgBin
    from fixtures.remote_storage import MockS3Server
    from mypy_boto3_s3 import S3Client

pytestmark = pytest.mark.skipif(
    os.getenv("LTAP_INCREMENTAL") != "1" or not os.getenv("LTAP_PUBLISH_MODE"),
    reason="dedicated LTAP publication comparison",
)


def _first_completion(directory: Path, deadline: int) -> None:
    # pgbench opens the file before running transactions. Wait for a complete
    # record, including any buffering delay, rather than guessing a start time.
    while time.monotonic_ns() < deadline:
        for path in directory.glob("txn.*"):
            with path.open() as log:
                if log.readline().endswith("\n"):
                    return
        time.sleep(0.002)
    raise TimeoutError("no pgbench completion observed")


def test_ltap_publish_mix(
    neon_env_builder: NeonEnvBuilder,
    pg_bin: PgBin,
    zenbenchmark: NeonBenchmarker,
    mock_s3_server: MockS3Server,
    mock_s3_client: S3Client,
    test_output_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    mode = os.environ["LTAP_PUBLISH_MODE"]
    assert mode in ("A", "B", "C", "I") and not USE_LFC
    env = neon_env_builder.init_start(initial_tenant_conf={"lsn_lease_length": "5m"})
    started = time.monotonic_ns()
    primary = env.endpoints.create_start(
        "main", config_lines=["shared_buffers=32MB", "synchronous_commit=on"]
    )
    report: dict[str, Any] = dict(
        mode=mode,
        tenant=str(env.initial_tenant),
        timeline=str(env.initial_timeline),
        primary_ns=time.monotonic_ns() - started,
        pages=8,
    )
    assert "pg_duckdb" not in primary.safe_psql_scalar("SHOW shared_preload_libraries")
    primary.safe_psql("""CREATE TABLE public.items (id integer PRIMARY KEY, value text NOT NULL)
        WITH (fillfactor=65,autovacuum_enabled=false);
        INSERT INTO public.items SELECT g,repeat('x',150) FROM generate_series(1,1500) g""")
    initial = [(i, "x" * 150) for i in range(1, 1501)]
    expected = [(1, "published"), *initial[1:]]
    assert primary.safe_psql("SELECT * FROM items ORDER BY id") == initial

    with ExitStack() as stack:
        if mode == "I":
            from fixtures.ltap_open import NAME
            from fixtures.ltap_open_catalog import test_catalog
            from fixtures.ltap_publish import Publisher

            monkeypatch.setenv("AWS_REQUEST_CHECKSUM_CALCULATION", "WHEN_REQUIRED")
            monkeypatch.setenv("AWS_RESPONSE_CHECKSUM_VALIDATION", "WHEN_REQUIRED")
            bucket = f"ltap-{uuid4().hex}"
            mock_s3_client.create_bucket(Bucket=bucket)
            catalog = stack.enter_context(test_catalog(test_output_dir, mock_s3_server, bucket))
            read = stack.enter_context(native_reader(catalog))
            reg = register(env, primary, 8)
            uuid = catalog.client.load_table(NAME).metadata.table_uuid
            writer = Publisher(catalog.client, uuid, reg.source, uuid4().hex)

        @contextmanager
        def concurrent_reads() -> Iterator[None]:
            # measure_tp enters here after pgbench initialization and warmup.
            # Drain that WAL before the timed advance and warm the real reader.
            if mode == "I":
                bootstrap = advance(env, reg, writer)
                assert bootstrap and not bootstrap.state.pending
                base = bootstrap.state
                assert len(base.files) > 3 and len(catalog.posts) == 1
                assert read("fresh") == (base.snapshot_id, initial)

            # Identical acknowledged business change in all four modes. Record
            # its flush position before the first measured pgbench transaction.
            with primary.cursor() as cur:
                assert cur.connection.autocommit
                cur.execute("""UPDATE public.items SET value='published' WHERE id=1
                    RETURNING id,value,ctid::text,pg_current_xact_id()::text""")
                ack_ns = time.monotonic_ns()
                ack_us = time.time_ns() // 1000
                ((key, value, tid, xid),) = cur.fetchall()
                assert (key, value) == expected[0] and tid.startswith("(0,")
                cur.execute("SELECT pg_current_wal_flush_lsn()")
                flush = Lsn(cur.fetchall()[0][0])
            report["update"] = dict(
                id=key,
                value=value,
                ctid=tid,
                xid=xid,
                flush=int(flush),
                ack_ns=ack_ns,
                ack_us=ack_us,
            )
            wait_for_last_record_lsn(
                env.pageserver.http_client(), env.initial_tenant, env.initial_timeline, flush
            )
            if mode != "I":
                yield
                return

            def publish() -> dict[str, Any]:
                _first_completion(test_output_dir, ack_ns + 30_000_000_000)
                start_us = time.time_ns() // 1000
                start_ns = time.monotonic_ns()
                version = advance(env, reg, writer)
                published_ns = time.monotonic_ns()
                assert version
                snapshot_id, rows = read("fresh")
                done_ns = time.monotonic_ns()
                end_us = time.time_ns() // 1000
                state = version.state
                assert snapshot_id == state.snapshot_id != base.snapshot_id
                assert rows == expected and len(catalog.posts) == 2
                assert base.lsn < int(flush) <= state.lsn and not state.pending
                assert version.changes["modified"] == version.changes["candidates"] == [0]
                assert version.groups.keys() == {0}
                assert base.files.keys() == state.files.keys()
                assert {g for g, path in base.files.items() if state.files[g] != path} == {0}
                return dict(
                    start_us=start_us,
                    end_us=end_us,
                    start_ns=start_ns,
                    published_ns=published_ns,
                    done_ns=done_ns,
                    posts=len(catalog.posts),
                    base=asdict(base),
                    state=asdict(state),
                    changes=version.changes,
                    snapshot_id=snapshot_id,
                    rows=rows,
                )

            with ThreadPoolExecutor(max_workers=1) as pool:
                job = pool.submit(publish)
                yield
                report["publication"] = job.result(timeout=30)

        measure_tp(primary, pg_bin, zenbenchmark, test_output_dir, concurrent_reads())
    assert primary.safe_psql("SELECT * FROM items ORDER BY id") == expected

    (log,) = test_output_dir.glob("txn.*")
    times = []
    for line in log.read_text().splitlines():
        _, _, _, _, sec, us = map(int, line.split())
        times.append(sec * 1_000_000 + us)
    first, last = min(times), max(times)
    report["bounds_us"] = [first, last]
    if mode == "I":
        event = report["publication"]
        overlap = max(0, min(last, event["end_us"]) - max(first, event["start_us"]))
        event["overlap_us"] = overlap
        event["coverage"] = (
            "full"
            if 0 < overlap == event["end_us"] - event["start_us"]
            else "partial"
            if overlap
            else "none"
        )
        event["visibility_ns"] = event["done_ns"] - report["update"]["ack_ns"]
    # Keep partial overlap evidence even when the coverage requirement fails.
    (test_output_dir / "mix.json").write_text(json.dumps(report, indent=2) + "\n")
    assert report["update"]["ack_us"] <= first
    if mode == "I":
        assert event["coverage"] == "full", (first, last, event["start_us"], event["end_us"])
        assert 0 < event["visibility_ns"] <= 30_000_000_000
