"""Import a hybrid backup into a fresh writable Neon timeline."""

from __future__ import annotations

import os
import tarfile
from dataclasses import replace
from typing import TYPE_CHECKING
from unittest.mock import patch

import pytest
from fixtures.common_types import Lsn, TenantId, TimelineId
from fixtures.pageserver.utils import wait_for_last_record_lsn

if TYPE_CHECKING:
    from pathlib import Path

    from fixtures.neon_fixtures import NeonEnvBuilder, PgBin, VanillaPostgres
    from fixtures.port_distributor import PortDistributor

pytestmark = pytest.mark.skipif(os.getenv("LTAP_SERVICE") != "1", reason="LTAP service")


def test_ltap_restore(
    neon_env_builder: NeonEnvBuilder,
    pg_bin: PgBin,
    port_distributor: PortDistributor,
    test_output_dir: Path,
    vanilla_pg: VanillaPostgres,
) -> None:
    from fixtures import ltap_incremental as wal
    from fixtures import ltap_restore
    from fixtures.ltap_restore import reconstruct, retain
    from fixtures.ltap_service import service_env

    with service_env(
        neon_env_builder, port_distributor, test_output_dir, vanilla_pg, unsharded=True, count=256
    ) as (primary, service):
        env = primary.env
        primary.safe_psql(
            "CREATE INDEX item_key ON items(id); UPDATE items SET value='before' WHERE id=0"
        )
        image = service.refresh()
        expected = {
            name: primary.safe_psql(f"SELECT * FROM {name} ORDER BY id")
            for name in ("items", "peer")
        }
        primary.safe_psql("UPDATE items SET value='after' WHERE id=0; DELETE FROM peer")
        request = next(iter(service.worker._requests(None, image.cut, image.anchor).values()))
        request.update(start=image.stats["prev_lsn"], marker=None)
        assert wal._scan(env, request)["records"] == 1
        with pytest.raises(ValueError, match="missing WAL predecessor"):
            retain(pg_bin, service.worker, replace(image, stats={}), test_output_dir)

        # Fail after bytes have reached the destination, on both copy paths.
        copy = ltap_restore._copy

        def fail_late(
            src: tarfile.TarFile, dst: tarfile.TarFile, paths: set[str], *, strip: bool
        ) -> dict[str, str]:
            copy(src, dst, paths, strip=strip)
            assert dst.getmembers()
            raise OSError("interrupted backup")

        with (
            patch.object(ltap_restore, "_copy", fail_late),
            pytest.raises(OSError, match="interrupted backup"),
        ):
            retain(pg_bin, service.worker, image, test_output_dir)
        assert not list(test_output_dir.glob("*.tar"))
        assert not list(test_output_dir.glob(".ltap-*"))
        inventory = test_output_dir / "inventory.json"
        assert not inventory.exists()
        inventory.write_bytes(b"prior inventory")
        with pytest.raises(FileExistsError):
            retain(pg_bin, service.worker, image, test_output_dir)
        assert inventory.read_bytes() == b"prior inventory"
        assert not (test_output_dir / "remainder.tar").exists()
        inventory.unlink()
        retain(pg_bin, service.worker, image, test_output_dir)
        assert not (test_output_dir / "native.tar").exists()
        with tarfile.open(test_output_dir / "remainder.tar") as tar:
            assert not {
                f"base/{service.worker.database}/{rel}" for rel in service.worker.leaves.values()
            } & {x.removeprefix("./") for x in tar.getnames()}
        with service.catalog.pin(image.cut) as token:
            backup = service.catalog.read(token)
        data = {k: v for k, v in backup.groups.items() if k.endswith(".parquet")}
        block = next(iter(data))
        output = test_output_dir / "rebuilt.tar"
        for bad in (
            replace(backup, cut=image.cut + 8),
            replace(backup, source="other"),
            replace(backup, groups={k: v for k, v in data.items() if k != block}),
            replace(backup, groups={**data, block: b"corrupt"}),
        ):
            with pytest.raises(ValueError):
                reconstruct(test_output_dir, bad, output)
            assert not output.exists()
        physical = replace(backup, groups=data)
        with (
            patch.object(ltap_restore, "_copy", fail_late),
            pytest.raises(OSError, match="interrupted backup"),
        ):
            reconstruct(test_output_dir, physical, output)
        assert not output.exists()
        assert not list(test_output_dir.glob(".ltap-*"))
        reconstruct(test_output_dir, physical, output)
        original = output.stat().st_ino
        with pytest.raises(FileExistsError):
            reconstruct(test_output_dir, physical, output)
        assert output.stat().st_ino == original
        tenant, timeline = TenantId.generate(), TimelineId.generate()
        env.pageserver.tenant_create(tenant)
        env.neon_cli.timeline_import(
            tenant_id=tenant,
            timeline_id=timeline,
            new_branch_name="recovered",
            base_lsn=Lsn(image.cut),
            base_tarfile=output,
            pg_version=env.pg_version,
        )
        client = env.pageserver.http_client()
        wait_for_last_record_lsn(client, tenant, timeline, Lsn(image.cut))
        client.timeline_checkpoint(tenant, timeline, compact=False, wait_until_uploaded=True)
        restored = env.endpoints.create_start("recovered", tenant_id=tenant)
        for name, rows in expected.items():
            assert restored.safe_psql(f"SELECT * FROM {name} ORDER BY id") == rows
        assert restored.safe_psql("SET enable_seqscan=off; SELECT value FROM items WHERE id=0") == [
            ("before",)
        ]
        restored.safe_psql("UPDATE items SET value='independent' WHERE id=0")
        restored.stop()
        restored.start()
        assert restored.safe_psql("SELECT value FROM items WHERE id=0") == [("independent",)]
        assert primary.safe_psql("SELECT value FROM items WHERE id=0") == [("after",)]
