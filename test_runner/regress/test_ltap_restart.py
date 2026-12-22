"""Independent catalog and object server crashes after Iceberg publication."""

from __future__ import annotations

import os
import signal
import subprocess
from contextlib import ExitStack, closing, contextmanager
from multiprocessing import get_context
from typing import TYPE_CHECKING

import boto3
import pytest
from botocore.config import Config
from fixtures.ltap_incremental import advance, register
from fixtures.ltap_open_reader import native_reader
from fixtures.ltap_source import _seed, _wait
from fixtures.utils import wait_until

if TYPE_CHECKING:
    from collections.abc import Iterator
    from multiprocessing.connection import Connection
    from pathlib import Path

    from fixtures.ltap_open_catalog import Catalog
    from fixtures.neon_fixtures import NeonEnvBuilder
    from fixtures.port_distributor import PortDistributor

pytestmark = pytest.mark.skipif(
    os.getenv("LTAP_RESTART") != "1", reason="requires disposable persistent object storage"
)

BUCKET = "ltap-restart"


def _serve(pipe: Connection, directory: Path, storage: dict[str, str], reopen: bool) -> None:
    from fixtures.ltap_open_catalog import catalog_service

    with catalog_service(directory, storage, BUCKET, reopen=reopen) as catalog:
        pipe.send(catalog.table_url)
        pipe.recv()


@contextmanager
def _catalog(
    directory: Path, storage: dict[str, str], reopen: bool
) -> Iterator[tuple[Catalog, int]]:
    from fixtures.ltap_open_catalog import PATH, Catalog
    from pyiceberg.catalog.rest import RestCatalog

    ctx = get_context("spawn")
    client, server = ctx.Pipe()
    child = ctx.Process(target=_serve, args=(server, directory, storage, reopen))
    child.start()
    server.close()
    try:
        assert child.pid and client.poll(30)
        url = client.recv()
        with closing(RestCatalog("test", uri=url.removesuffix(PATH), **storage)) as rest:
            yield Catalog(rest, url, storage), child.pid
        assert child.is_alive()
    finally:
        child.kill()
        child.join(10)
        client.close()
        assert child.exitcode == -signal.SIGKILL


@contextmanager
def _objects(
    directory: Path, ports: dict[str, int], create: bool
) -> Iterator[subprocess.Popen[bytes]]:
    args = [
        os.environ["LTAP_WEED"],
        "server",
        "-ip=127.0.0.1",
        "-ip.bind=127.0.0.1",
        "-dir=.",
        "-s3",
        "-s3.ip.bind=127.0.0.1",
        "-s3.iam=false",
        "-master.telemetry=false",
        "-master.electionTimeout=1s",
        "-volume.max=16",
        "-master.volumeSizeLimitMB=128",
        *[f"-{k}={v}" for k, v in ports.items()],
    ]
    with (directory / "service.log").open("ab") as log:
        proc = subprocess.Popen(
            args,
            cwd=directory,
            stdout=log,
            stderr=subprocess.STDOUT,
            env={"HOME": str(directory), "PATH": os.defpath},
        )
        try:
            s3 = boto3.client(
                "s3",
                endpoint_url=f"http://127.0.0.1:{ports['s3.port']}",
                region_name="us-east-1",
                aws_access_key_id="test",
                aws_secret_access_key="test",
                config=Config(connect_timeout=1, read_timeout=3, retries={"max_attempts": 0}),
            )

            def ready() -> None:
                assert proc.poll() is None
                buckets = {b["Name"] for b in s3.list_buckets()["Buckets"]}
                if create and BUCKET not in buckets:
                    s3.create_bucket(Bucket=BUCKET)
                s3.head_bucket(Bucket=BUCKET)

            wait_until(ready, timeout=35, interval=0.25)
            s3.close()
            yield proc
            assert proc.poll() is None
        finally:
            proc.kill()
            assert proc.wait(timeout=10) == -signal.SIGKILL


def test_ltap_restart(
    neon_env_builder: NeonEnvBuilder,
    port_distributor: PortDistributor,
    test_output_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import tomllib

    import pyarrow as pa
    from fixtures.ltap_open import NAME, SCHEMA
    from fixtures.ltap_open_catalog import WRITER_HEADER
    from fixtures.ltap_publish import Publisher
    from pyiceberg.catalog.rest import RestCatalog
    from pyiceberg.exceptions import CommitFailedException

    monkeypatch.setenv("AWS_REQUEST_CHECKSUM_CALCULATION", "WHEN_REQUIRED")
    monkeypatch.setenv("AWS_RESPONSE_CHECKSUM_VALIDATION", "WHEN_REQUIRED")
    neon_env_builder.num_safekeepers = 3
    neon_env_builder.safekeepers_enable_fsync = True
    env = neon_env_builder.init_start(initial_tenant_conf={"lsn_lease_length": "5m"})
    primary = _seed(env)
    assert primary.safe_psql(
        "SELECT current_setting('fsync'),current_setting('synchronous_commit')"
    ) == [("on", "on")]
    sks = tomllib.loads((env.repo_dir / "config").read_text())["safekeepers"]
    assert len(sks) == 3 and all(s["sync"] for s in sks)
    objects = test_output_dir / "objects"
    objects.mkdir()
    ports = {
        service + ext: port_distributor.get_port()
        for service in ("master", "volume", "filer", "s3")
        for ext in (".port", ".port.grpc")
    }
    storage = {
        "s3.endpoint": f"http://127.0.0.1:{ports['s3.port']}",
        "s3.region": "us-east-1",
        "s3.access-key-id": "test",
        "s3.secret-access-key": "test",
        "s3.session-token": "",
    }
    reg = register(env, primary)
    rows = [(i, "x" * 150) for i in range(1, 1501)]
    with primary.cursor(autocommit=False) as slow:
        slow.execute(
            "UPDATE items SET value='late' WHERE id=1 RETURNING pg_current_xact_id()::text"
        )
        xid = slow.fetchall()[0][0]
        primary.safe_psql("SELECT pg_logical_emit_message(true,'test','flush outstanding writer')")
        _wait(env, primary)
        with ExitStack() as store:
            original = store.enter_context(_objects(objects, ports, True))
            with _catalog(test_output_dir, storage, False) as (catalog, pid):
                uuid = catalog.client.load_table(NAME).metadata.table_uuid
                writer = Publisher(catalog.client, uuid, reg.source, "first")
                start = advance(env, reg, writer, verify=True)
                assert start and start.oracle == rows and start.state.pending == {xid: [0]}
                handoff = writer.rotate(start.state, "second")
                assert handoff.pending == start.state.pending and handoff.lsn == start.state.lsn
                # Even a handoff-only snapshot replaces the first file for CAS.
                assert handoff.files.keys() == start.state.files.keys()
                assert handoff.sizes == start.state.sizes
                assert [i for i, path in handoff.files.items() if path != start.state.files[i]] == [
                    0
                ]
                assert handoff.snapshot_id != start.state.snapshot_id
                del writer
            assert original.poll() is None
            with _catalog(test_output_dir, storage, True) as (reopened, new_pid):
                assert new_pid != pid
                assert Publisher(reopened.client, uuid, reg.source, "second").load() == handoff
                with native_reader(reopened) as read:
                    assert read("fresh") == (handoff.snapshot_id, rows)

                store.close()
                # The catalog must survive a separate crash of the object
                # service. No CREATE or data copy is allowed during restart.
                with _objects(objects, ports, False) as replacement:
                    assert replacement.pid != original.pid
                    os.kill(new_pid, 0)
                    url = reopened.table_url.split("/v1/", 1)[0]
                    with closing(RestCatalog("test", uri=url, **storage)) as client:
                        restored = Publisher(client, uuid, reg.source, "second")
                        assert restored.load() == handoff
                        with native_reader(reopened) as read:
                            assert read("fresh") == (handoff.snapshot_id, rows)
                        stale = {**storage, f"header.{WRITER_HEADER}": "first"}
                        with closing(RestCatalog("test", uri=url, **stale)) as old:
                            table = old.load_table(NAME)
                            assert table.metadata.current_snapshot_id == handoff.snapshot_id
                            with pytest.raises(CommitFailedException, match="fenced writer"):
                                table.append(
                                    pa.Table.from_pylist(
                                        [{"id": 1, "value": "stale"}], schema=SCHEMA.as_arrow()
                                    )
                                )
                        assert restored.load() == handoff
                        slow.connection.commit()
                        _wait(env, primary)
                        result = advance(env, reg, restored, verify=True)
                        rows[0] = (1, "late")
                        assert result and not result.state.pending and result.oracle == rows
                        assert result.changes["modified"] == [] and result.changes[
                            "candidates"
                        ] == [0]
                        assert restored.load() == result.state
                    del restored
                    primary.stop()
                    with native_reader(reopened) as read:
                        assert read("fresh") == (result.state.snapshot_id, rows)
