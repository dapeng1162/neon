"""Verify multi-heap WAL dispatch against independent streams at the same cut."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING, Any

import pytest
from fixtures import ltap_incremental as wal
from fixtures.log_helper import log
from fixtures.utils import wait_until

if TYPE_CHECKING:
    from fixtures.ltap_direct import Image
    from fixtures.neon_fixtures import NeonEnv, NeonEnvBuilder

pytestmark = pytest.mark.skipif(os.getenv("LTAP_PHASE4") != "1", reason="LTAP storage reader")


def test_ltap_batch(neon_env_builder: NeonEnvBuilder, monkeypatch: pytest.MonkeyPatch) -> None:
    from fixtures.ltap_direct import Direct, _predecessor, seed

    neon_env_builder.num_pageservers = 2
    neon_env_builder.safekeepers_enable_fsync = True
    env = neon_env_builder.init_start(
        initial_tenant_shard_count=2,
        initial_tenant_shard_stripe_size=1,
        initial_tenant_conf={"lsn_lease_length": "5m"},
    )
    primary = env.endpoints.create_start("main", config_lines=["fsync=on", "synchronous_commit=on"])
    seed(primary)
    reader = Direct(primary)
    logfile = reader.env.safekeepers[0].logfile
    streams = 0

    def observed() -> None:
        starts = [
            line
            for line in logfile.read_text().splitlines()
            if "starting streaming from " in line and 'appname=Some("ltap_wal")' in line
        ]
        assert len(starts) == streams

    scan = wal._scan

    def checked(env: NeonEnv, request: dict[str, Any] | list[dict[str, Any]]) -> dict[str, Any]:
        nonlocal streams
        assert isinstance(request, list) and len(request) == 4
        actual = scan(env, request)
        streams += 1
        wait_until(observed)
        expected = {str(q["relfilenode"]): scan(env, q) for q in request}
        streams += 4
        wait_until(observed)
        assert all("prev_lsn" not in delta for delta in expected.values())
        prev = _predecessor(actual, request[0]["start"], request[0]["end"])
        assert actual == {rel: dict(delta, prev_lsn=prev) for rel, delta in expected.items()}
        log.info(
            "WAL batch matches four controls, Safekeeper streams=%d deltas=%s", streams, actual
        )
        return actual

    monkeypatch.setattr(wal, "_scan", checked)

    def refresh(previous: Image | None = None) -> Image:
        before = streams
        image = reader.refresh(previous, batch=True)
        assert streams == before + 5
        assert image.stats["wal_scans"] == 1 and image.stats["reread_bytes"] == 0
        assert image.stats["wal_bytes"] == image.cut - wal._normalized(image.parent or reader.start)
        assert image.stats["records"] > 0
        assert (image.parent or reader.start) <= image.stats["prev_lsn"] < image.cut
        assert image.stats["prev_lsn"] % 8 == 0
        for name in ("items", "peer"):
            assert sorted(image.rows(name)) == primary.safe_psql(
                f"SELECT id,value FROM public.{name} ORDER BY id"
            )
        return image

    for bad in ({}, {"prev_lsn": 16}, {"prev_lsn": 9}, {"prev_lsn": 0}, {"prev_lsn": 24}):
        with pytest.raises(ValueError, match="invalid WAL predecessor"):
            _predecessor({"1": {"prev_lsn": 8}, "2": bad}, 8, 24)
    for pos in (0, 9, 24):
        with pytest.raises(ValueError, match="invalid WAL predecessor"):
            _predecessor({"1": {"prev_lsn": pos}}, 8, 24)

    first = refresh()
    batch = list(reader._requests(None, first.cut, first.anchor).values())
    for wrong in ([], batch + batch[:1]):
        with pytest.raises(ValueError, match="invalid batch size"):
            scan(reader.env, wrong)
    with pytest.raises(ValueError, match="duplicate heap"):
        scan(reader.env, [batch[0], batch[0]])
    for key, replacement in {
        "port": 1,
        "tenant": "0" * 32,
        "timeline": "0" * 32,
        "system_id": 0,
        "database": 0,
        "start": 0,
        "end": 0,
        "oldest": 0,
        "next": 0,
        "marker": None,
    }.items():
        with pytest.raises(ValueError, match="inconsistent batch"):
            scan(reader.env, [*batch[:-1], {**batch[-1], key: replacement}])
    with pytest.raises(ValueError, match="invalid pending state"):
        scan(reader.env, [*batch[:-1], {**batch[-1], "pending": {str(reader.oldest): []}}])

    with primary.cursor(autocommit=False) as writer:
        writer.execute(
            "UPDATE items SET value='changed' WHERE id=1;"
            "DELETE FROM peer WHERE id=25001;"
            "SELECT pg_logical_emit_message(false,'ltap','flush',true)"
        )
        pending = refresh(first)
        assert sum(bool(p) for p in pending.pending.values()) == pending.stats["modified"] == 2
        writer.connection.commit()
        committed = refresh(pending)
        assert committed.stats["modified"] == 0 and committed.stats["pages"] == 2
        assert not any(committed.pending.values())
        writer.execute(
            "DELETE FROM items WHERE id=25001;"
            "SELECT pg_logical_emit_message(false,'ltap','flush',true)"
        )
        pending = refresh(committed)
        assert any(pending.pending.values())
        writer.connection.rollback()
        aborted = refresh(pending)
        assert aborted.stats["modified"] == 0 and aborted.stats["pages"] == 1
        assert not any(aborted.pending.values())

    # A truncate on the last leaf must invalidate the entire interval.
    primary.safe_psql("DELETE FROM peer_hi")
    primary.safe_psql("VACUUM (TRUNCATE TRUE) peer_hi")
    assert primary.safe_psql_scalar("SELECT pg_relation_size('peer_hi')") == 0
    primary.safe_psql("INSERT INTO peer VALUES (25000,'regrown')")
    with pytest.raises(ValueError, match="heap truncated"):
        reader.refresh(aborted, batch=True)
    streams += 1
    wait_until(observed)
