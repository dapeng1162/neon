"""Serial resident publisher control against both off and four-scan SQLite."""

from __future__ import annotations

import hashlib
import importlib
import json
import os
import statistics
from contextlib import ExitStack, closing
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest
from fixtures.common_types import Lsn
from fixtures.log_helper import log
from fixtures.neon_fixtures import tenant_get_shards, wait_for_last_flush_lsn

from performance.test_ltap_storage import _cell

if TYPE_CHECKING:
    from fixtures.neon_fixtures import NeonEnvBuilder, VanillaPostgres
    from fixtures.port_distributor import PortDistributor

pytestmark = pytest.mark.skipif(os.getenv("LTAP_SERVICE_TP") != "1", reason="LTAP service TP")

PRIOR_SHA = "df1ee8b79bf91a90ed55ddf5b7cb76c14d674a7bed68f513e7897a8a75ca165e"


def _rotation(profile: str, prior: bool) -> list[str]:
    if profile == "isolated":
        if prior:
            raise ValueError("the isolated control uses both SQLite writers")
        return (
            "off sqlite service pooled sqlite pooled service off service off pooled sqlite".split()
        )
    if profile not in ("cold", "reuse", "images"):
        raise ValueError(f"unknown TP profile {profile}")
    order = "off sqlite service prior sqlite prior service off service off prior sqlite".split()
    return [
        "pooled" if profile == "reuse" and mode == "sqlite" else mode
        for mode in order
        if prior or mode != "prior"
    ]


def _compare(cells: list[dict[str, Any]], order: list[str]) -> None:
    assert [cell["mode"] for cell in cells] == order
    changes = []
    for name, sign in (("tps", -1), ("p99_us", 1)):
        medians = {}
        for arm in dict.fromkeys(order):
            values = [c[name] for c in cells if c["mode"] == arm]
            assert len(values) == 3
            medians[arm] = statistics.median(values)
        comparisons = [("service", arm) for arm in medians if arm != "service"]
        if "pooled" in medians and "sqlite" in medians:
            comparisons.append(("pooled", "sqlite"))
        for candidate, baseline in comparisons:
            changes.append(sign * (medians[candidate] - medians[baseline]) / medians[baseline])
            log.info("%s %s vs %s regression %s", candidate, name, baseline, changes[-1])
    assert max(changes) <= 0.20


def test_ltap_service_tp(
    neon_env_builder: NeonEnvBuilder,
    port_distributor: PortDistributor,
    test_output_dir: Path,
    vanilla_pg: VanillaPostgres,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from fixtures import ltap_service
    from fixtures.ltap_direct import Direct, seed

    from performance.ltap_tp_history import History

    profile = os.getenv("LTAP_TP_PROFILE", "cold")
    prior = os.getenv("LTAP_TP_PRIOR", "0")
    if prior not in ("0", "1"):
        raise ValueError("LTAP_TP_PRIOR must be 0 or 1")
    order = _rotation(profile, prior == "1")
    publishers = {"service": ltap_service}
    if prior == "1":
        # The supervised worker must also be able to import the frozen module on spawn.
        source = Path(ltap_service.__file__).with_name("pre_review.py")
        assert hashlib.sha256(source.read_bytes()).hexdigest() == PRIOR_SHA
        publishers["prior"] = importlib.import_module("fixtures.pre_review")
        assert publishers["prior"].__file__ == str(source)

    with ltap_service.service_env(
        neon_env_builder, port_distributor, test_output_dir, vanilla_pg, images=profile == "images"
    ) as (main, initial):
        initial.close()
        main.safe_psql("DROP TABLE items,peer")
        env = main.env
        ancestor = None
        history = None
        if profile == "isolated":
            ancestor = wait_for_last_flush_lsn(env, main, env.initial_tenant, env.initial_timeline)
        else:
            history = History(main, images=profile == "images")

        cells: list[dict[str, Any]] = []
        for i, mode in enumerate(order):
            path = test_output_dir / f"{i}.db"
            with ExitStack() as resources:
                primary, branch, timeline = main, "main", env.initial_timeline
                if ancestor is not None:
                    branch = f"trial{i}"
                    timeline = env.create_branch(
                        branch, ancestor_branch_name="main", ancestor_start_lsn=ancestor
                    )
                    assert timeline != env.initial_timeline
                    assert all(c["timeline"] != str(timeline) for c in cells)
                    shards = tenant_get_shards(env, env.initial_tenant)
                    assert len(shards) == 2
                    for shard, server in shards:
                        detail = server.http_client().timeline_detail(shard, timeline)
                        assert detail["ancestor_timeline_id"] == str(env.initial_timeline)
                        assert Lsn(detail["ancestor_lsn"]) == ancestor
                    primary = env.endpoints.create_start(
                        branch, config_lines=["fsync=on", "synchronous_commit=on"]
                    )
                    resources.callback(primary.stop_and_destroy)
                    assert primary.safe_psql_scalar("SHOW neon.timeline_id") == str(timeline)
                if history is not None:
                    history.before()
                if mode in publishers:
                    api = publishers[mode]
                    seed(primary)
                    worker = Direct(primary, branch)
                    vanilla_pg.safe_psql(f"CREATE DATABASE trial{i}")
                    store = api.Store(
                        vanilla_pg.connstr(dbname=f"trial{i}"),
                        initial.catalog.endpoint,
                        worker.source,
                    )
                    store.initialize()
                    with closing(api.Service(worker, store)) as publisher:
                        publisher.refresh()
                        cell = _cell(primary, path, True, publisher)
                else:
                    with monkeypatch.context() as control:
                        control.setenv("LTAP_WAL", os.environ["LTAP_WAL_CONTROL"])
                        cell = _cell(
                            primary, path, mode != "off", branch=branch, pooled=mode == "pooled"
                        )
                cell.update(mode=mode, profile=profile, timeline=str(timeline))
                if ancestor is not None:
                    cell["ancestor_lsn"] = int(ancestor)
                if history is not None:
                    history.record(cell)
                cells.append(cell)
                (test_output_dir / "service-tp.json").write_text(json.dumps(cells))
                log.info("TP %s TPS %s P99 us %s", mode, cell["tps"], cell["p99_us"])
        if history is not None:
            history.check()
        _compare(cells, order)
