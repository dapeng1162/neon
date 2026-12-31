"""Serial on/off TP control with one sharded hot-page refresh per second."""

from __future__ import annotations

import json
import math
import os
import statistics
import time
from concurrent.futures import ProcessPoolExecutor
from contextlib import ExitStack
from multiprocessing import get_context
from typing import TYPE_CHECKING, Any

import pytest
from fixtures.common_types import Lsn
from fixtures.log_helper import log

if TYPE_CHECKING:
    from multiprocessing.connection import Connection
    from pathlib import Path

    from fixtures.ltap_service import Service
    from fixtures.neon_fixtures import Endpoint, NeonEnvBuilder

pytestmark = pytest.mark.skipif(os.getenv("LTAP_STORAGE_TP") != "1", reason="storage TP comparison")


def _client(dsn: str, ready: Connection) -> tuple[int, list[int]]:
    # Keep measurement independent of Arrow conversion and Python's GIL.
    from contextlib import closing

    import psycopg2

    with closing(psycopg2.connect(dsn)) as db, db.cursor() as client:
        db.autocommit = True
        start = time.monotonic() + 2
        ready.send(start)
        samples = []
        total = 0
        while (begin := time.monotonic()) < start + 10:
            client.execute("UPDATE tp SET v=v+1")
            end = time.monotonic()
            total += 1
            if begin >= start:
                samples.append(round((end - begin) * 1e6))
        return total, samples


def _cell(
    primary: Endpoint,
    path: Path,
    enabled: bool,
    publisher: Service | None = None,
    *,
    branch: str = "main",
    pooled: bool = False,
) -> dict[str, Any]:
    from fixtures.ltap_catalog import Catalog
    from fixtures.ltap_direct import Direct, seed

    if publisher is None:
        seed(primary)
    primary.safe_psql("CREATE TABLE tp(v bigint NOT NULL); INSERT INTO tp VALUES (0)")
    costs: list[dict[str, Any]] = []
    scheduled_us: list[int] = []
    backends: list[int] = []

    def sessions() -> list[int]:
        return [
            pid
            for (pid,) in primary.safe_psql(f"""
            SELECT pid FROM pg_stat_activity
            WHERE application_name='ltap-direct-{os.getpid()}' AND state='idle'
              AND xact_start IS NULL ORDER BY pid
        """)
        ]

    def advance(start: float) -> None:
        with primary.cursor() as writer:
            for tick in range(10):
                time.sleep(max(0, start + tick - time.monotonic()))
                writer.execute("UPDATE items SET value=%s WHERE id=0", (str(tick),))
                if enabled:
                    if publisher is None:
                        image, writes = catalog.refresh(worker, epoch)
                        assert image.stats["wal_scans"] == 4
                        metrics: dict[str, Any] = dict(puts=writes.objects, put_bytes=writes.size)
                    else:
                        store = publisher.catalog
                        store.calls.clear()
                        image = publisher.refresh()
                        removed, freed = store.collect()
                        assert removed == 1 and freed >= 1 and store.calls["DELETE"] == freed
                        assert store.calls["PUT"] == 2 and store.calls["GET"] > 0
                        assert image.stats["wal_scans"] == 1 and image.stats["reread_bytes"] == 0
                        metrics = dict(requests=dict(store.calls), freed=freed)
                    assert (0, str(tick)) in image.rows("items")
                    assert image.stats["pages"] == image.stats["modified"] == 1
                    writer.execute("SELECT pg_current_wal_flush_lsn()")
                    gap = int(Lsn(writer.fetchall()[0][0])) - image.cut
                    assert gap >= image.stats["backlog_bytes"] >= 0
                    costs.append(
                        dict(
                            image.stats,
                            **metrics,
                            cut=image.cut,
                            anchor=image.anchor,
                            expires_us=image.expires_us,
                            published_backlog_bytes=gap,
                        )
                    )
                # Include scheduling delay, validation, publication, and final checks.
                elapsed = time.monotonic() - (start + tick)
                scheduled_us.append(int(elapsed * 1e6))
                if enabled:
                    costs[-1]["scheduled_us"] = scheduled_us[-1]
                assert time.monotonic() < start + tick + 1, (
                    f"missed refresh deadline at tick {tick}, scheduled_us={scheduled_us}, "
                    f"last={costs[-1:]}"
                )

    ctx = get_context("spawn")
    with ExitStack() as resources:
        if publisher is None:
            worker = Direct(primary, branch)
            if pooled:
                worker = resources.enter_context(worker.sessions())
            catalog = Catalog(path, worker.source)
            epoch = catalog.claim()
            catalog.refresh(worker, epoch)
            if pooled:
                backends = sessions()
                assert len(backends) == 2
        receive, send = ctx.Pipe(duplex=False)
        with receive, send, ProcessPoolExecutor(max_workers=1, mp_context=ctx) as pool:
            job = pool.submit(_client, primary.connstr(), send)
            assert receive.poll(15)
            advance(receive.recv())
            total, samples = job.result(timeout=15)
        if pooled:
            assert sessions() == backends
    assert primary.safe_psql_scalar("SELECT v FROM tp") == total
    primary.safe_psql("DROP TABLE tp,items,peer")
    assert len(costs) == (10 if enabled else 0) and samples
    assert len(scheduled_us) == 10 and max(scheduled_us) < 1_000_000
    return dict(
        enabled=enabled,
        tps=len(samples) / 10,
        p99_us=sorted(samples)[math.ceil(0.99 * len(samples)) - 1],
        samples_us=samples,
        scheduled_us=scheduled_us,
        direct_backends=backends,
        costs=costs,
    )


def test_ltap_storage_tp(neon_env_builder: NeonEnvBuilder, test_output_dir: Path) -> None:
    neon_env_builder.num_pageservers = 2
    neon_env_builder.safekeepers_enable_fsync = True
    env = neon_env_builder.init_start(
        initial_tenant_shard_count=2,
        initial_tenant_shard_stripe_size=1,
        initial_tenant_conf={"lsn_lease_length": "5m"},
    )
    primary = env.endpoints.create_start("main", config_lines=["fsync=on", "synchronous_commit=on"])
    cells = []
    for i, enabled in enumerate((False, True, True, False, False, True)):
        cell = _cell(primary, test_output_dir / f"{i}.db", enabled)
        cells.append(cell)
        (test_output_dir / "storage-tp.json").write_text(json.dumps(cells))
        log.info("cell %s enabled=%s TPS=%s P99 us=%s", i, enabled, cell["tps"], cell["p99_us"])
    for metric, sign in (("tps", -1), ("p99_us", 1)):
        off, on = (
            statistics.median(c[metric] for c in cells if c["enabled"] == mode)
            for mode in (False, True)
        )
        change = sign * (on - off) / off
        log.info("%s off=%s on=%s regression=%s", metric, off, on, change)
        assert change <= 0.20
