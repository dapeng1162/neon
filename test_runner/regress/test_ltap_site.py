"""Manual two-host gate. Use a new PG database and a dedicated S3 bucket."""

from __future__ import annotations

import os
from contextlib import closing
from typing import TYPE_CHECKING

import pytest
from fixtures.log_helper import log
from fixtures.utils import wait_until

if TYPE_CHECKING:
    from fixtures.neon_fixtures import NeonEnvBuilder

pytestmark = pytest.mark.skipif(os.getenv("LTAP_SITE") != "1", reason="requires second host")


@pytest.mark.timeout(480)
def test_ltap_site(neon_env_builder: NeonEnvBuilder) -> None:
    from fixtures.ltap_direct import Direct, seed
    from fixtures.ltap_service import Service, Store

    neon_env_builder.num_pageservers = 2
    neon_env_builder.safekeepers_enable_fsync = True
    env = neon_env_builder.init_start(
        initial_tenant_shard_count=2,
        initial_tenant_shard_stripe_size=1,
        initial_tenant_conf={"lsn_lease_length": "10m"},
    )
    primary = env.endpoints.create_start("main", config_lines=["fsync=on", "synchronous_commit=on"])
    seed(primary)
    worker = Direct(primary)
    store = Store(os.environ["LTAP_SITE_DSN"], os.environ["LTAP_SITE_S3"], worker.source)
    store.initialize()

    def expect(stage: str) -> None:
        with store._db() as cur:
            cur.execute("SELECT stage FROM ltap_witness")
            assert cur.fetchall() == [(stage,)]

    def signal(stage: str) -> None:
        with store._db() as cur:
            cur.execute("UPDATE ltap_witness SET stage=%s", (stage,))

    with closing(Service(worker, store)) as first:
        old = first.refresh()
        with store._locked() as (cur, _, _):
            cur.execute(
                "CREATE TABLE ltap_witness(stage text); INSERT INTO ltap_witness VALUES('ready')"
            )
        wait_until(lambda: expect("pinned"), timeout=150, interval=1)
        assert store.pin_count() == 1
        primary.safe_psql("UPDATE items SET value='remote' WHERE id=0")
        with pytest.raises(ValueError, match="fenced writer"):
            first.refresh()
        with closing(Service(worker, store)) as replacement:
            assert replacement.epoch == first.epoch + 2
            new = replacement.refresh()
            assert new.parent == old.cut and (0, "remote") in new.rows("items")
            assert store.collect() == (0, 0)
            signal("held")
            wait_until(lambda: expect("released"), timeout=150, interval=1)
            assert store.pin_count() == 0
            dead = set(old.groups.values()) - set(new.groups.values())
            assert len(dead) == 1
            assert store.collect() == (1, len(dead))
            assert store.head() == new
            with (
                store.pin(new.cut, ttl=0) as expired,
                pytest.raises(ValueError, match="expired pin"),
            ):
                store.read(expired)
            signal("collected")
            log.info(
                "site epochs %s -> %s cuts %s -> %s calls %s",
                first.epoch,
                replacement.epoch,
                old.cut,
                new.cut,
                store.calls,
            )
