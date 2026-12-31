"""Local publication, PG role checks and historical branch isolation."""

from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from multiprocessing import get_context
from typing import TYPE_CHECKING

import pytest
from fixtures.common_types import Lsn
from psycopg2.errors import InsufficientPrivilege

if TYPE_CHECKING:
    from pathlib import Path

    from fixtures.ltap_catalog import Catalog
    from fixtures.ltap_direct import Direct, Image
    from fixtures.neon_fixtures import NeonEnvBuilder

pytestmark = pytest.mark.skipif(os.getenv("LTAP_PHASE4") != "1", reason="LTAP storage")


@pytest.fixture
def storage(neon_env_builder: NeonEnvBuilder, test_output_dir: Path) -> tuple[Direct, Catalog]:
    from fixtures.ltap_catalog import Catalog
    from fixtures.ltap_direct import Direct, seed

    neon_env_builder.num_pageservers = 2
    neon_env_builder.safekeepers_enable_fsync = True
    env = neon_env_builder.init_start(
        initial_tenant_shard_count=2,
        initial_tenant_shard_stripe_size=1,
        initial_tenant_conf={"lsn_lease_length": "5m"},
    )
    primary = env.endpoints.create_start("main", config_lines=["fsync=on", "synchronous_commit=on"])
    seed(primary)
    worker = Direct(primary)
    return worker, Catalog(test_output_dir / "catalog.db", worker.source)


def _crash(catalog: Catalog, epoch: int, image: Image, before: bool) -> None:
    def cut(_: Image) -> None:
        if before:
            os._exit(41)

    catalog.publish(image, epoch, cut)
    os._exit(42)


def test_ltap_catalog(storage: tuple[Direct, Catalog]) -> None:
    from fixtures.ltap_catalog import Catalog, Writes

    worker, catalog = storage
    first = catalog.claim()
    base, initial = catalog.refresh(worker, first)
    assert base.stats["pages"] == 4 and initial.objects >= 4
    worker.primary.safe_psql("UPDATE items SET value='hot' WHERE id=0")
    next_image = worker.refresh(base)
    assert next_image.stats["pages"] == 1
    assert next_image.stats["objects"] == 2
    assert (0, "hot") in next_image.rows("items")
    other = Catalog(catalog.path, worker.source)
    epoch = other.claim()
    with pytest.raises(ValueError, match="fenced writer"):
        catalog.publish(next_image, first, worker.check)
    with catalog.pin(base.cut) as token:
        for before, code in [(True, 41), (False, 42)]:
            worker.check(next_image)
            proc = get_context("spawn").Process(
                target=_crash, args=(other, epoch, next_image, before)
            )
            proc.start()
            try:
                proc.join(15)
                assert proc.exitcode == code
            finally:
                if proc.is_alive():
                    proc.kill()
                    proc.join()
                proc.close()
            recovered = Catalog(catalog.path, worker.source)
            assert recovered.head() == (base if before else next_image)
        assert recovered.publish(next_image, epoch, worker.check) == Writes(0, 0)
        with pytest.raises(ValueError, match="conflicting retry"):
            recovered.publish(replace(next_image, stats={}), epoch, worker.check)
        with pytest.raises(ValueError, match="stale parent"):
            recovered.publish(replace(next_image, cut=next_image.cut + 8), epoch, worker.check)
        with ThreadPoolExecutor(max_workers=1) as pool:
            assert pool.submit(other.collect).result(timeout=10) == (0, 0)
            assert catalog.read(token) == base
            assert catalog.head() == next_image
    with pytest.raises(ValueError, match="expired pin"):
        catalog.read(token)
    with other.pin(base.cut, ttl_ns=1) as expired:
        # The original Arrow batch is still referenced by the identical peer leaf.
        assert len(set(base.groups.values()) - set(next_image.groups.values())) == 1
        assert catalog.collect() == (1, 1)
        with pytest.raises(ValueError, match="expired pin"):
            other.read(expired)
    with pytest.raises(ValueError, match="expired snapshot"), other.pin(base.cut):
        pytest.fail("collected snapshot admitted")
    assert catalog.head() == next_image
    assert catalog.collect() == (0, 0)


def test_ltap_consumers(storage: tuple[Direct, Catalog]) -> None:
    import duckdb
    from fixtures.ltap_consumers import ANALYSIS, NATIVE, REPORT, Result, query

    worker, catalog = storage
    primary = worker.primary
    role = "report_reader"
    primary.safe_psql("CREATE ROLE report_reader LOGIN")
    epoch = catalog.claim()
    with pytest.raises(InsufficientPrivilege):
        query(worker, catalog, epoch, role)
    assert catalog.head() is None
    primary.safe_psql("GRANT SELECT ON items,peer TO report_reader")
    base, _ = catalog.refresh(worker, epoch)
    primary.safe_psql("""
        BEGIN;
        INSERT INTO items VALUES (0,'duplicate'), (0,'duplicate'), (0,'é'), (0,'汉');
        UPDATE peer SET value='changed' WHERE id=0;
        COMMIT
    """)
    report, analysis = query(worker, catalog, epoch, role)
    assert report.cut and report.cut > base.cut
    assert report == Result("report", primary.safe_psql(REPORT, user=role), report.cut)
    assert analysis == Result("analysis", primary.safe_psql(ANALYSIS, user=role), report.cut)
    assert analysis.rows.count((0, "duplicate", "changed")) == 2
    assert query(worker, catalog, epoch, role, fallback=True) == [
        Result("postgres", primary.safe_psql(NATIVE, user=role))
    ]
    with pytest.raises(duckdb.InterruptException):
        query(worker, catalog, epoch, role, cancel=True)
    with pytest.raises(duckdb.OutOfMemoryException):
        query(worker, catalog, epoch, role, memory=1024)

    def revoke() -> None:
        primary.safe_psql("REVOKE SELECT ON peer FROM report_reader")

    with pytest.raises(InsufficientPrivilege):
        query(worker, catalog, epoch, role, before_delivery=revoke)
    with pytest.raises(InsufficientPrivilege):
        query(worker, catalog, epoch, role)
    primary.safe_psql(
        "GRANT SELECT ON peer TO report_reader; ALTER TABLE items ENABLE ROW LEVEL SECURITY"
    )
    with pytest.raises(ValueError, match="identity|source"):
        query(worker, catalog, epoch, role)


def test_ltap_branch(storage: tuple[Direct, Catalog]) -> None:
    from fixtures.ltap_catalog import Catalog
    from fixtures.ltap_direct import Direct

    worker, catalog = storage
    env = worker.primary.env
    base, _ = catalog.refresh(worker, catalog.claim())
    worker.primary.safe_psql("UPDATE items SET value='future' WHERE id=0")
    future = worker.refresh(base)
    assert (0, "future") in future.rows("items")
    env.create_branch("historical", ancestor_branch_name="main", ancestor_start_lsn=Lsn(base.cut))
    restored = env.endpoints.create_start("historical")
    try:
        child = Direct(restored, "historical")
        with pytest.raises(ValueError, match="registration"):
            child.refresh(base)
        with pytest.raises(ValueError, match="generation"):
            Catalog(catalog.path, child.source)
        independent = Catalog(catalog.path.with_name("child.db"), child.source)
        epoch = independent.claim()
        old, _ = independent.refresh(child, epoch)
        assert sorted(old.rows("items")) == sorted(base.rows("items"))
        restored.safe_psql("UPDATE items SET value='child' WHERE id=0")
        changed, _ = independent.refresh(child, epoch)
        assert (0, "child") in changed.rows("items")
        assert (0, "future") in worker.refresh(future).rows("items")
    finally:
        restored.stop_and_destroy()
