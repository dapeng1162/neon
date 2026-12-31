"""Serial resident publisher control against both off and four-scan SQLite."""

from __future__ import annotations

import json
import os
import statistics
from contextlib import closing
from typing import TYPE_CHECKING

import pytest
from fixtures.log_helper import log

from performance.test_ltap_storage import _cell

if TYPE_CHECKING:
    from pathlib import Path

    from fixtures.neon_fixtures import NeonEnvBuilder, VanillaPostgres
    from fixtures.port_distributor import PortDistributor

pytestmark = pytest.mark.skipif(os.getenv("LTAP_SERVICE_TP") != "1", reason="LTAP service TP")


def test_ltap_service_tp(
    neon_env_builder: NeonEnvBuilder,
    port_distributor: PortDistributor,
    test_output_dir: Path,
    vanilla_pg: VanillaPostgres,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from fixtures.ltap_direct import Direct, seed
    from fixtures.ltap_service import Service, Store, service_env

    with service_env(neon_env_builder, port_distributor, test_output_dir, vanilla_pg) as (
        primary,
        initial,
    ):
        initial.close()
        primary.safe_psql("DROP TABLE items,peer")
        cells = []
        for i, mode in enumerate(
            ("off", "sqlite", "service", "sqlite", "service", "off", "service", "off", "sqlite")
        ):
            path = test_output_dir / f"{i}.db"
            if mode == "service":
                seed(primary)
                worker = Direct(primary)
                vanilla_pg.safe_psql(f"CREATE DATABASE trial{i}")
                store = Store(
                    vanilla_pg.connstr(dbname=f"trial{i}"), initial.catalog.endpoint, worker.source
                )
                store.initialize()
                with closing(Service(worker, store)) as publisher:
                    publisher.refresh()
                    cell = _cell(primary, path, True, publisher)
            else:
                with monkeypatch.context() as control:
                    control.setenv("LTAP_WAL", os.environ["LTAP_WAL_CONTROL"])
                    cell = _cell(primary, path, mode == "sqlite")
            cells.append(dict(cell, mode=mode))
            (test_output_dir / "service-tp.json").write_text(json.dumps(cells))
            log.info("TP %s TPS %s P99 us %s", mode, cell["tps"], cell["p99_us"])
        changes = []
        for name, sign in (("tps", -1), ("p99_us", 1)):
            for baseline in ("off", "sqlite"):
                before, after = (
                    statistics.median(c[name] for c in cells if c["mode"] == arm)
                    for arm in (baseline, "service")
                )
                changes.append(sign * (after - before) / before)
                log.info("%s vs %s regression %s", name, baseline, changes[-1])
        assert max(changes) <= 0.20
