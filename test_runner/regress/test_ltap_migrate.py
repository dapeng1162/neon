"""Round-trip a v2 publisher while the initial image remains pinned."""

from __future__ import annotations

import json
import os
import platform
import subprocess
import sys
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

import pytest
from botocore.exceptions import ClientError
from fixtures.log_helper import log
from fixtures.utils import wait_until

if TYPE_CHECKING:
    from fixtures.ltap_direct import Image
    from fixtures.neon_fixtures import NeonEnvBuilder, VanillaPostgres
    from fixtures.port_distributor import PortDistributor

pytestmark = pytest.mark.skipif(os.getenv("LTAP_SERVICE") != "1", reason="LTAP service")


def _check_handoff_paths(directory: Path) -> None:
    driver = Path(__file__).resolve().parents[2] / "scripts" / "ltap_phase4.py"
    output = directory / "unexpected-run"
    dangling = directory / "dangling"
    dangling.symlink_to(directory / "absent")
    for path in (directory / "missing" / "handoff", dangling):
        result = subprocess.run(
            [sys.executable, str(driver), "--suite", "migrate"],
            env={
                **os.environ,
                "LTAP_MIGRATE_FILE": str(path),
                "NEON_BIN": str(directory),
                "TEST_OUTPUT": str(output),
            },
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert result.returncode == 2 and "LTAP_MIGRATE_FILE" in result.stderr
        assert not output.exists()


def _check_scanner_paths(directory: Path, neon_binpath: Path) -> None:
    from fixtures.ltap_incremental import scanner_path

    with pytest.MonkeyPatch.context() as env:
        env.delenv("LTAP_WAL", raising=False)
        assert scanner_path(neon_binpath) == neon_binpath / "ltap_wal"
        env.setenv("LTAP_WAL", "")
        assert scanner_path(neon_binpath) == neon_binpath / "ltap_wal"
        env.setenv("LTAP_WAL", "./scanner")
        assert scanner_path(neon_binpath) == Path.cwd() / "scanner"
        env.setenv("PATH", str(directory))
        env.setenv("LTAP_WAL", "scanner")
        with pytest.raises(FileNotFoundError):
            scanner_path(neon_binpath)
        (directory / "scanner").symlink_to(sys.executable)
        assert scanner_path(neon_binpath) == directory / "scanner"


@pytest.mark.timeout(360)
def test_ltap_migrate(
    neon_env_builder: NeonEnvBuilder,
    port_distributor: PortDistributor,
    test_output_dir: Path,
    vanilla_pg: VanillaPostgres,
) -> None:
    from fixtures.ltap_incremental import _timeline
    from fixtures.ltap_migrate import handoff, takeover
    from fixtures.ltap_objects import BUCKET
    from fixtures.ltap_service import Service, digest, service_env

    with service_env(neon_env_builder, port_distributor, test_output_dir, vanilla_pg) as (
        primary,
        first,
    ):
        store, worker = first.catalog, first.worker

        def keys(image: Image) -> set[str]:
            with store._locked() as (cur, _, _):
                return {ref[0] for ref in store._manifest(cur, image.cut)[1].values()}

        def compare(image: Image) -> None:
            assert image.source == worker.source
            for name in ("items", "peer"):
                rows = primary.safe_psql(f"SELECT id,value FROM public.{name} ORDER BY id")
                assert sorted(image.rows(name)) == rows

        def receipt() -> tuple[str, int, str, int, str]:
            with store._db() as cur:
                cur.execute("""
                    SELECT r.* FROM ltap_receipt r JOIN ltap_images i USING(cut, sha)
                    JOIN ltap_state s ON s.head = r.cut WHERE s.epoch=2
                """)
                (result,) = cur.fetchall()
                return result

        old = first.refresh()
        compare(old)
        assert first.epoch == 1
        with store._db() as cur:
            cur.execute(
                "CREATE TABLE ltap_receipt(arch text,pid int,scanner text,cut bigint,sha text)"
            )
        metadata = handoff(first)
        wrong = dict(metadata, registration="0" * 64)
        with pytest.raises(ValueError, match="wrong handoff registration"):
            takeover(wrong)
        # Use complete port lists so only the duplicate ID prevents catalog lookup.
        with pytest.raises(ValueError, match="invalid loopback endpoints"):
            takeover(dict(wrong, owners=[wrong["owners"][0]] * 2))
        with pytest.raises(ValueError, match="invalid loopback endpoints"):
            takeover(
                dict(
                    wrong,
                    members=[*wrong["members"], wrong["members"][0]],
                    ports=[
                        *wrong["ports"],
                        port_distributor.get_port(),
                        port_distributor.get_port(),
                    ],
                )
            )
        with store._locked() as (_, epoch, head):
            assert (epoch, head) == (1, old.cut)

        manual = os.environ.get("LTAP_MIGRATE_FILE")
        if not manual:
            with TemporaryDirectory(dir=test_output_dir) as private:
                _check_handoff_paths(Path(private).resolve())
                _check_scanner_paths(Path(private).resolve(), worker.env.neon_binpath)

        with store.pin(old.cut, ttl=280) as token:
            primary.safe_psql("""
                BEGIN;
                UPDATE items SET value='moved' WHERE id=0;
                UPDATE peer SET value='together' WHERE id=0;
                COMMIT
            """)
            assert _timeline(worker.env, "main") == worker.timeline
            if manual:
                path = Path(manual)
                # Publish a closed file without replacing any existing handoff.
                with TemporaryDirectory(dir=path.parent) as private:
                    temp = Path(private) / "handoff"
                    temp.write_text(json.dumps(metadata))
                    temp.chmod(0o600)
                    path.hardlink_to(temp)
                try:
                    result = wait_until(receipt, timeout=175, interval=1)
                finally:
                    path.unlink(missing_ok=True)
            else:
                path = test_output_dir / "handoff.json"
                path.write_text(json.dumps(metadata))
                pythonpath = [str(Path(__file__).resolve().parents[1]), *sys.path]
                subprocess.run(
                    [sys.executable, "-m", "fixtures.ltap_migrate", str(path)],
                    env={
                        **os.environ,
                        "NEON_BIN": str(worker.env.neon_binpath),
                        "PYTHONPATH": os.pathsep.join(pythonpath),
                    },
                    check=True,
                    timeout=100,
                )
                result = receipt()
            arch, pid, scanner, cut, checksum = result
            assert arch and pid > 0 and len(scanner) == 64
            if manual:
                assert arch != platform.machine()
            else:
                from fixtures.ltap_incremental import scanner_path

                assert arch == platform.machine() and pid != first.process.pid
                assert scanner == digest(scanner_path(worker.env.neon_binpath).read_bytes())
            assert _timeline(worker.env, "main") == worker.timeline
            moved = store.head()
            assert moved and moved.cut == cut and moved.parent == old.cut
            assert moved.stats["wal_scans"] == 1 and moved.stats["reread_bytes"] == 0
            assert moved.stats["pages"] == moved.stats["modified"] == 2
            assert (0, "moved") in moved.rows("items") and (0, "together") in moved.rows("peer")
            compare(moved)
            with pytest.raises(ValueError, match="fenced writer"):
                first.refresh()
            assert store.head() == moved
            assert store.pin_count() == 1 and store.collect() == (0, 0)
            assert store.read(token) == old

            with closing(Service(worker, store)) as returned:
                assert returned.epoch == 3
                primary.safe_psql("UPDATE items SET value='back' WHERE id=0")
                final = returned.refresh()
                assert final.parent == moved.cut and (0, "back") in final.rows("items")
                assert final.stats["wal_scans"] == final.stats["pages"] == 1
                compare(final)
                dead = (keys(old) | keys(moved)) - keys(final)
                assert dead
        assert store.pin_count() == 0 and store.collect() == (2, len(dead))
        with closing(store.client()) as client:
            for key in dead:
                with pytest.raises(ClientError) as error:
                    client.get_object(Bucket=BUCKET, Key=key)
                assert error.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
        assert store.head() == final and store.collect() == (0, 0)
        log.info(
            "migration %s -> %s -> %s epochs 1,2,3 cuts %s,%s,%s peer pid=%s scanner=%s manifest=%s retired=%s",
            platform.machine(),
            arch,
            platform.machine(),
            old.cut,
            moved.cut,
            final.cut,
            pid,
            scanner,
            checksum,
            len(dead),
        )
