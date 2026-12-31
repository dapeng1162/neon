"""Compare pagestream reads to immutable Static PG17 at the same cut."""

from __future__ import annotations

import os
from dataclasses import replace
from typing import TYPE_CHECKING

import pytest
from fixtures.common_types import Lsn
from fixtures.log_helper import log
from fixtures.ltap_incremental import _checkpoint

if TYPE_CHECKING:
    from pathlib import Path

    from fixtures.ltap_direct import Direct, Image
    from fixtures.neon_fixtures import Endpoint, NeonEnvBuilder

pytestmark = pytest.mark.skipif(os.getenv("LTAP_PHASE4") != "1", reason="LTAP storage reader")


def _start(builder: NeonEnvBuilder) -> Endpoint:
    builder.num_pageservers = 2
    builder.safekeepers_enable_fsync = True
    env = builder.init_start(
        initial_tenant_shard_count=2,
        initial_tenant_shard_stripe_size=1,
        initial_tenant_conf={"lsn_lease_length": "5m"},
    )
    return env.endpoints.create_start("main", config_lines=["fsync=on", "synchronous_commit=on"])


def _control(reader: Direct, image: Image) -> None:
    ep = reader.env.endpoints.create_start(reader.branch, lsn=Lsn(image.cut))
    try:
        with ep.cursor(autocommit=False) as cur:
            cur.connection.set_session(isolation_level="REPEATABLE READ", readonly=True)
            _checkpoint(cur, image.cut)
            for name in ("items", "peer"):
                cur.execute(f"SELECT id,value FROM public.{name}")
                assert sorted(cur.fetchall()) == sorted(image.rows(name))
    finally:
        ep.stop_and_destroy()


def _layers(reader: Direct, image: Image) -> dict[str, bytes]:
    from fixtures.ltap_codec import decode
    from fixtures.ltap_pagestream import owner

    layers = records = 0
    results = {}
    for leaf, size in image.sizes.items():
        rel = reader.leaves[leaf]
        for b in range(size):
            shard, ps = reader.shards[owner(rel, b)]
            http = ps.http_client()
            key = f"00{1663:08X}{reader.database:08X}{rel:08X}00{b:08X}"
            response = http.get(
                f"http://localhost:{http.port}/v1/tenant/{shard}/timeline/{reader.timeline}/getpage",
                params={"key": key, "lsn": str(Lsn(image.cut))},
                timeout=5,
            )
            response.raise_for_status()
            data = response.json()
            path = f"{leaf}/{b}.parquet"
            assert bytes(data["page"]) == decode(image.groups[path], f"{image.source}/{leaf}", b)
            results[path] = bytes(data["page"])
            records += len(data["records"])
            layers += data["layers_visited"]
    log.info(
        "LSM enumeration requests=%s layers=%s records=%s WAL stats=%s",
        len(results),
        layers,
        records,
        image.stats,
    )
    return results


def test_ltap_direct(neon_env_builder: NeonEnvBuilder) -> None:
    from fixtures.ltap_direct import Direct, seed
    from fixtures.ltap_pagestream import owner

    primary = _start(neon_env_builder)
    seed(primary, 512)
    primary.safe_psql("INSERT INTO items VALUES(0,'v0'),(0,'v0')")
    reader = Direct(primary)
    endpoints = reader.env.endpoints.num_instances
    first = reader.refresh()
    assert reader.env.endpoints.num_instances == endpoints
    assert first.stats["shards"] == 2 and first.stats["batch"] > 1 and first.stats["workers"] > 1
    assert first.stats["segments"] > 0 and first.rows("items").count((0, "v0")) == 3
    _control(reader, first)
    before = _layers(reader, first)

    # Pick opposite owners by physical address even when OID allocation changes.
    ((rel, block),) = primary.safe_psql(
        "SELECT pg_relation_filenode(tableoid),(ctid::text::point)[0]::int FROM items WHERE id=1"
    )
    first_shard = owner(rel, block)
    peers = primary.safe_psql(
        "SELECT id,pg_relation_filenode(tableoid),(ctid::text::point)[0]::int FROM peer_hi ORDER BY id"
    )
    target = next(k for k, rel, b in peers if owner(rel, b) != first_shard)
    endpoints = reader.env.endpoints.num_instances
    with primary.cursor(autocommit=False) as writer:
        writer.execute(
            "UPDATE items SET value='sent' WHERE id=1; UPDATE peer SET value='received' WHERE id=%s",
            (target,),
        )
        writer.execute("SELECT pg_logical_emit_message(false,'ltap','flush',true)")
        old = reader.refresh(first, between=writer.connection.commit)
    assert (1, "v1") in old.rows("items") and (target, f"v{target}") in old.rows("peer")
    assert any(old.pending.values()) and old.stats["modified"] == 2
    fresh = reader.refresh(old)
    assert reader.env.endpoints.num_instances == endpoints
    assert fresh.stats["shards"] == old.stats["shards"] == 2
    assert not any(fresh.pending.values())
    assert fresh.stats["modified"] == 0 and fresh.stats["pages"] == 2
    assert (1, "sent") in fresh.rows("items") and (target, "received") in fresh.rows("peer")
    held = _layers(reader, old)
    assert sum(before[k] != v for k, v in held.items()) == 2
    assert _layers(reader, fresh) == held
    _control(reader, old)
    _control(reader, fresh)
    with primary.cursor(autocommit=False) as writer:
        writer.execute("DELETE FROM items WHERE id=1")
        writer.execute("SELECT pg_logical_emit_message(false,'ltap','flush',true)")
        pending = reader.refresh(fresh)
        writer.connection.rollback()
    aborted = reader.refresh(pending)
    assert any(pending.pending.values()) and not any(aborted.pending.values())
    assert aborted.stats["modified"] == 0 and aborted.stats["pages"] == 1
    assert sorted(aborted.rows("items")) == sorted(fresh.rows("items"))
    primary.safe_psql(
        "DO $$ BEGIN FOR i IN 1..8 LOOP UPDATE items SET value='hot'||i WHERE id=1; END LOOP; END $$"
    )
    hot = reader.refresh(aborted)
    assert hot.stats["pages"] == hot.stats["modified"] == 1
    assert (1, "hot8") in hot.rows("items")
    assert sum(hot.groups[k] is not v for k, v in aborted.groups.items()) == 2
    assert hot.stats["wal_bytes"] * 3 == hot.stats["reread_bytes"] * 4
    primary.safe_psql("DELETE FROM items WHERE id>=25000")
    removed = reader.refresh(hot)
    assert all(k < 25000 for k, _ in removed.rows("items"))
    _control(reader, removed)


def test_ltap_direct_failures(neon_env_builder: NeonEnvBuilder) -> None:
    from fixtures.ltap_direct import Direct, seed

    primary = _start(neon_env_builder)
    seed(primary)
    reader = Direct(primary)
    first = reader.refresh()
    with pytest.raises(ValueError, match="lease expired"):
        reader.check(replace(first, expires_us=0))
    with pytest.raises(ValueError, match="inventory"):
        reader.refresh(replace(first, groups={}))
    with pytest.raises(ValueError, match="invalid WAL interval"):
        reader.refresh(replace(first, cut=first.cut - 8))
    leaf = next(iter(first.sizes))
    past_eof = {**first.pending, leaf: {str(reader.oldest): [first.sizes[leaf]]}}
    with pytest.raises(ValueError, match="past EOF"):
        reader.refresh(replace(first, pending=past_eof))
    primary.safe_psql("DELETE FROM items WHERE id<25000")
    primary.safe_psql("VACUUM (TRUNCATE TRUE) items_lo")
    assert primary.safe_psql_scalar("SELECT pg_relation_size('items_lo')") == 0
    primary.safe_psql("INSERT INTO items VALUES (0,'after truncate')")
    assert primary.safe_psql_scalar("SELECT pg_relation_size('items_lo')") == 8192
    with pytest.raises(ValueError, match="heap truncated"):
        reader.refresh(first)
    reader = Direct(primary)
    first = reader.refresh()
    primary.safe_psql("TRUNCATE items_lo")
    with pytest.raises(ValueError, match="identity changed"):
        reader.refresh(first)
    reader = Direct(primary)
    second = reader.refresh()
    primary.safe_psql("VACUUM FULL items_hi")
    with pytest.raises(ValueError, match="identity changed"):
        reader.refresh(second)
    reader = Direct(primary)
    third = reader.refresh()
    primary.safe_psql(
        "DROP TABLE peer_hi; CREATE TABLE peer_hi PARTITION OF peer FOR VALUES FROM (25000) TO (MAXVALUE)"
    )
    with pytest.raises(ValueError, match="identity changed"):
        reader.refresh(third)
    reader = Direct(primary)
    fourth = reader.refresh()
    primary.safe_psql("UPDATE items SET value=repeat('x',6000)")
    with pytest.raises(ValueError, match="compressed"):
        reader.refresh(fourth)
    primary.safe_psql("ALTER TABLE items ENABLE ROW LEVEL SECURITY")
    with pytest.raises(ValueError, match="partition identity"):
        reader.refresh(fourth)


def test_ltap_direct_sessions(neon_env_builder: NeonEnvBuilder, test_output_dir: Path) -> None:
    from unittest.mock import patch

    import psycopg2
    from fixtures.ltap_catalog import Catalog
    from fixtures.ltap_direct import Direct, seed
    from fixtures.utils import wait_until

    primary = _start(neon_env_builder)
    seed(primary)
    reader = Direct(primary)
    catalog = Catalog(test_output_dir / "catalog.db", reader.source)
    epoch = catalog.claim()

    def backends() -> set[int]:
        rows = primary.safe_psql(f"""
            SELECT pid, state, xact_start,
                   EXISTS (SELECT FROM pg_locks l WHERE l.pid=a.pid AND l.granted)
            FROM pg_stat_activity a WHERE application_name='ltap-direct-{os.getpid()}'
        """)
        assert all(row[1:] == ("idle", None, False) for row in rows), rows
        return {row[0] for row in rows}

    def drained() -> None:
        assert not backends()

    with reader.sessions() as pooled:
        assert pooled.primary is primary and pooled.source == reader.source
        first, _ = catalog.refresh(pooled, epoch)
        original = backends()
        assert len(original) == 2
        primary.safe_psql("UPDATE items SET value='changed' WHERE id=0")
        with (
            patch.object(pooled, "_identity", wraps=pooled._identity) as identity,
            patch.object(pooled, "_bounds", wraps=pooled._bounds) as bounds,
        ):
            second, _ = catalog.refresh(pooled, epoch)
            assert identity.call_count == 4 and bounds.call_count >= 4
        assert second.parent == first.cut and (0, "changed") in second.rows("items")
        assert second.stats["wal_scans"] == 4 and backends() == original
        with pooled._locked() as outer, pooled._locked() as inner:
            assert outer.connection.get_backend_pid() != inner.connection.get_backend_pid()
        assert len(backends()) == 3
    wait_until(drained)
    with pytest.raises(RuntimeError, match="closed"):
        pooled.check(second)

    with reader.sessions() as pooled:
        pooled.check(second)
        (pid,) = backends()
        assert primary.safe_psql_scalar(f"SELECT pg_terminate_backend({pid},5000)")
        with pytest.raises(psycopg2.Error):
            catalog.refresh(pooled, epoch)
        with pytest.raises(RuntimeError, match="closed"):
            catalog.refresh(pooled, epoch)
        assert catalog.head() == second
        wait_until(drained)

    with reader.sessions() as pooled:
        with pytest.raises(ValueError, match="fenced writer"):
            catalog.refresh(pooled, epoch + 1)
        with pytest.raises(RuntimeError, match="closed"):
            pooled.check(second)
        assert catalog.head() == second
        wait_until(drained)

    with Direct(primary, resume=reader.source).sessions() as pooled:
        third, _ = catalog.refresh(pooled, epoch)
        assert third.parent == second.cut
        primary.safe_psql("ALTER TABLE items ENABLE ROW LEVEL SECURITY")
        with pytest.raises(ValueError, match="partition identity"):
            catalog.refresh(pooled, epoch)
        with pytest.raises(RuntimeError, match="closed"):
            pooled.check(third)
        assert catalog.head() == third
        wait_until(drained)
