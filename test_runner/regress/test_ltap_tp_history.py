"""Prove TP history coverage and reject incomplete or regressed comparisons."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING, Any

import pytest
from fixtures.common_types import Lsn
from fixtures.pageserver.utils import wait_for_last_record_lsn
from test_ltap_direct import _control

if TYPE_CHECKING:
    from fixtures.ltap_direct import Image
    from fixtures.neon_fixtures import NeonEnvBuilder

pytestmark = pytest.mark.skipif(os.getenv("LTAP_PHASE4") != "1", reason="LTAP physical history")


def test_ltap_tp_history(neon_env_builder: NeonEnvBuilder) -> None:
    from fixtures.ltap_direct import Direct, seed
    from fixtures.ltap_service import IMAGE_SETTINGS
    from performance.ltap_tp_history import History
    from performance.test_ltap_service_tp import _compare, _rotation

    order = "off sqlite service pooled sqlite pooled service off service off pooled sqlite".split()
    assert _rotation("isolated", False) == order
    cells: list[dict[str, Any]] = [dict(mode=mode, tps=100, p99_us=100) for mode in order]
    with pytest.raises(AssertionError):
        _compare([c for c in cells if c["mode"] != "sqlite"], order)
    for candidate in ("pooled", "service"):
        for metric, limit, excess in (("tps", 80, 79), ("p99_us", 120, 121)):
            trial = [c.copy() for c in cells]
            for value in (limit, excess):
                for cell in trial:
                    if cell["mode"] == candidate:
                        cell[metric] = value
                if value == limit:
                    _compare(trial, order)
                else:
                    with pytest.raises(AssertionError):
                        _compare(trial, order)

    neon_env_builder.num_pageservers = 2
    neon_env_builder.safekeepers_enable_fsync = True
    env = neon_env_builder.init_start(
        initial_tenant_shard_count=2,
        initial_tenant_shard_stripe_size=1,
        initial_tenant_conf={"lsn_lease_length": "5m", **IMAGE_SETTINGS},
    )
    primary = env.endpoints.create_start("main", config_lines=["fsync=on", "synchronous_commit=on"])
    seed(primary)
    worker = Direct(primary)
    history = History(primary, images=True)

    def record(image: Image) -> dict[str, int]:
        tick = dict(image.stats, cut=image.cut, anchor=image.anchor, expires_us=image.expires_us)
        history.record({"costs": [tick]})
        return tick

    history.before()
    first = worker.refresh()
    assert "clog_image_lsn" not in record(first)
    with pytest.raises(AssertionError, match="no new CLOG image"):
        history.check()

    # Force maintenance only on this disposable functional timeline. The TP
    # experiment must find an image produced by ordinary background work.
    marker = Lsn(
        primary.safe_psql_scalar("SELECT pg_logical_emit_message(false,'ltap','image',true)")
    )
    assert int(marker) > first.cut
    with history.server.http_client() as http:
        wait_for_last_record_lsn(http, history.shard, history.timeline, marker)
        http.timeline_checkpoint(history.shard, history.timeline, compact=False)
        http.timeline_compact(
            history.shard,
            history.timeline,
            force_l0_compaction=True,
            force_repartition=True,
            force_image_layer_creation=True,
        )

    history.before()
    primary.safe_psql("UPDATE items SET value='new' WHERE id=0")
    second = worker.refresh(first)
    tick = record(second)
    history.check()
    assert first.cut < tick["clog_image_lsn"] <= second.cut
    assert (0, "v0") in first.rows("items") and (0, "new") in second.rows("items")
    _control(worker, first)
    _control(worker, second)
