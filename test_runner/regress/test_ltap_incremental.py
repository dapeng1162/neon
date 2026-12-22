"""Physical changes through an actual Static Compute into DuckDB over Iceberg."""

from __future__ import annotations

import os
from dataclasses import replace
from typing import TYPE_CHECKING
from uuid import uuid4

import psycopg2
import pytest
from fixtures import ltap_source
from fixtures.ltap_incremental import Publication, advance, register
from fixtures.ltap_open_reader import native_reader
from fixtures.ltap_source import _seed, _wait

if TYPE_CHECKING:
    from pathlib import Path

    from fixtures.ltap_open_catalog import Catalog
    from fixtures.ltap_publish import Publisher
    from fixtures.neon_fixtures import NeonEnvBuilder
    from fixtures.remote_storage import MockS3Server
    from mypy_boto3_s3 import S3Client
    from psycopg2.extensions import cursor

pytestmark = pytest.mark.skipif(
    os.getenv("LTAP_INCREMENTAL") != "1", reason="requires the LTAP incremental dependencies"
)


target = ltap_source.target


def test_ltap_pending(neon_env_builder: NeonEnvBuilder, target: tuple[Catalog, Publisher]) -> None:
    env = neon_env_builder.init_start(initial_tenant_conf={"lsn_lease_length": "5m"})
    primary = _seed(env)
    catalog, unbound = target
    with primary.cursor(autocommit=False) as a, primary.cursor(autocommit=False) as b:
        a.execute("UPDATE items SET value='prior' WHERE id=1")
        with pytest.raises(psycopg2.errors.LockNotAvailable):
            register(env, primary)
        a.connection.rollback()
        reg = register(env, primary)
        writer = replace(unbound, source=reg.source)
        a.execute(
            "UPDATE items SET value='first' WHERE id=1 RETURNING pg_current_xact_id()::text,ctid"
        )
        xid_a, tid_a = a.fetchall()[0]
        b.execute(
            "UPDATE items SET value='second' WHERE id=2 RETURNING pg_current_xact_id()::text,ctid"
        )
        xid_b, tid_b = b.fetchall()[0]
        assert tid_a.startswith("(0,") and tid_b.startswith("(0,")
        primary.safe_psql("SELECT pg_logical_emit_message(true,'test','flush outstanding writers')")
        _wait(env, primary)
        first = advance(env, reg, writer, verify=True)
        assert first and first.state.pending == {xid_a: [0], xid_b: [0]}
        rows = [(i, "x" * 150) for i in range(1, 1501)]
        assert first.oracle == rows and len(first.state.files) > 3
        with native_reader(catalog) as read:
            assert read("fresh") == (first.state.snapshot_id, rows)
            a.connection.commit()
            rows[0] = (1, "first")
            _wait(env, primary)
            second = advance(env, reg, replace(writer), verify=True)
            assert second and second.state.pending == {xid_b: [0]}
            assert second.changes["modified"] == [] and second.changes["candidates"] == [0]
            assert second.oracle == rows
            assert second.state.sizes[0] < sum(first.state.sizes.values())
            assert len(second.plans) == 1 and second.groups.keys() == {0}
            assert all(second.state.files[g] == p for g, p in first.state.files.items() if g != 0)
            assert read("fresh") == (second.state.snapshot_id, rows)
            b.connection.rollback()
            primary.safe_psql("SELECT pg_logical_emit_message(true,'test','flush abort')")
            _wait(env, primary)
            third = advance(env, reg, writer, verify=True)
            assert third and not third.state.pending and third.oracle == rows
            assert read("fresh") == (third.state.snapshot_id, rows)


def test_ltap_physical(neon_env_builder: NeonEnvBuilder, target: tuple[Catalog, Publisher]) -> None:
    env = neon_env_builder.init_start(initial_tenant_conf={"lsn_lease_length": "5m"})
    primary = _seed(env, fillfactor=100)
    catalog, unbound = target
    reg = register(env, primary)
    writer = replace(unbound, source=reg.source)
    rows = dict.fromkeys(range(1, 1501), "x" * 150)
    with native_reader(catalog) as read:

        def check() -> Publication:
            _wait(env, primary)
            version = advance(env, reg, writer, verify=True)
            assert version and version.oracle == sorted(rows.items())
            assert read("fresh") == (version.state.snapshot_id, version.oracle)
            return version

        check()
        with primary.cursor() as cur:
            # Include long and short WAL page headers in the same interval.
            cur.execute("SELECT pg_logical_emit_message(true,'test',repeat('s',17*1024*1024))")
            cur.execute("BEGIN")
            cur.execute("SAVEPOINT nested")
            cur.execute("DELETE FROM items WHERE id=101")
            cur.execute("ROLLBACK TO nested")
            cur.execute("UPDATE items SET value='prepared' WHERE id=100")
            cur.execute("PREPARE TRANSACTION 'ltap_commit'")
            cur.execute("BEGIN")
            cur.execute("DELETE FROM items WHERE id=1200")
            cur.execute("PREPARE TRANSACTION 'ltap_abort'")
            held = check()
            assert held.changes["wal_bytes"] > (1 << 24)
            assert len(held.state.pending) == 2
            cur.execute("COMMIT PREPARED 'ltap_commit'")
            cur.execute("ROLLBACK PREPARED 'ltap_abort'")
            rows[100] = "prepared"
            resolved = check()
            assert not resolved.state.pending and not resolved.changes["modified"]

            cur.execute("SELECT ctid FROM items WHERE id=1")
            assert cur.fetchall()[0][0].startswith("(0,")
            # Only this non-HOT key update may contribute the two blocks.
            cur.execute("UPDATE items SET id=5000,value=repeat('m',1800) WHERE id=1 RETURNING ctid")
            block = int(cur.fetchall()[0][0].split(",")[0][1:])
            assert block >= reg.pages
            del rows[1]
            rows[5000] = "m" * 1800
            changed = check()
            assert {0, block} == set(changed.changes["modified"])
            assert not changed.state.pending
            payload = "".join(uuid4().hex for _ in range(512))
            cur.execute("UPDATE items SET value=%s WHERE id=900", (payload,))
            rows[900] = payload
            toasted = check()
            assert len(toasted.groups) < len(toasted.state.files)
            cur.execute("BEGIN")
            cur.execute("SELECT id FROM items WHERE id=50 FOR SHARE")
            with primary.cursor(autocommit=False) as other:
                other.execute("SELECT id FROM items WHERE id=50 FOR SHARE")
                other.connection.commit()
            cur.execute("COMMIT")
            cur.execute("VACUUM (FREEZE, TRUNCATE FALSE) items")
            cur.execute("DELETE FROM items WHERE id=900")
            del rows[900]
            frozen = check()
            assert not frozen.state.pending


def test_ltap_fencing(
    neon_env_builder: NeonEnvBuilder,
    target: tuple[Catalog, Publisher],
    mock_s3_server: MockS3Server,
    mock_s3_client: S3Client,
    test_output_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from datetime import UTC, datetime

    from fixtures import ltap_incremental
    from fixtures.ltap_open import NAME
    from fixtures.ltap_open_catalog import test_catalog

    env = neon_env_builder.init_start(initial_tenant_conf={"lsn_lease_length": "5m"})
    primary = _seed(env)
    catalog, unbound = target
    reg = register(env, primary)
    writer = replace(unbound, source=reg.source)

    wrong = replace(reg, marker=(reg.marker[0], uuid4().hex))
    with pytest.raises(ValueError, match="wrong registration marker"):
        advance(env, wrong, replace(unbound, source=wrong.source))
    assert writer.load() is None
    first = advance(env, reg, writer, verify=True)
    assert first and first.oracle
    primary.safe_psql("UPDATE items SET value='discard' WHERE id=7")

    _wait(env, primary)

    def revoke() -> None:
        patch.setattr(ltap_incremental, "_lease", lambda *_: datetime.fromtimestamp(0, UTC))

    with monkeypatch.context() as patch, pytest.raises(ValueError, match="lost cut lease"):
        advance(env, reg, writer, before_commit=revoke)
    assert writer.load() == first.state

    # A start inside a record is invalid even if the end is committed.
    with pytest.raises(ValueError, match="invalid WAL interval"):
        ltap_incremental._decode(
            env,
            reg,
            replace(first.state, lsn=first.state.lsn + 8),
            ltap_incremental._cut(env, reg, first.state.lsn + 8),
            first.state.anchor,
        )
    assert writer.load() == first.state

    primary.safe_psql(
        "TRUNCATE items; INSERT INTO items SELECT g,repeat('z',200) FROM generate_series(1,2000) g"
    )
    _wait(env, primary)
    with pytest.raises(ValueError, match="heap identity changed"):
        advance(env, reg, writer)
    assert writer.load() == first.state
    bucket = f"ltap-{uuid4().hex}"
    mock_s3_client.create_bucket(Bucket=bucket)
    directory = test_output_dir / "rebuilt"
    directory.mkdir()
    with test_catalog(directory, mock_s3_server, bucket) as new_catalog:
        uuid = new_catalog.client.load_table(NAME).metadata.table_uuid
        assert uuid != writer.table_uuid
        new = register(env, primary)
        rebuilt = replace(unbound, catalog=new_catalog.client, table_uuid=uuid, source=new.source)
        restored = advance(env, new, rebuilt, verify=True)
        assert restored and restored.oracle == [(g, "z" * 200) for g in range(1, 2001)]
        with native_reader(new_catalog) as read:
            assert read("fresh") == (restored.state.snapshot_id, restored.oracle)
        primary.safe_psql("VACUUM FULL items")
        _wait(env, primary)
        with pytest.raises(ValueError, match="heap identity changed"):
            advance(env, new, rebuilt)
        assert rebuilt.load() == restored.state
        # Fast ADD COLUMN keeps the rewritten file but changes the schema.
        before = primary.safe_psql_scalar("SELECT pg_relation_filenode('items')")
        primary.safe_psql("ALTER TABLE items ADD COLUMN new_column integer DEFAULT 42")
        assert primary.safe_psql_scalar("SELECT pg_relation_filenode('items')") == before
        _wait(env, primary)
        with pytest.raises(ValueError, match="unsupported heap"):
            advance(env, new, rebuilt)
        primary.stop()
        primary.start()
        with pytest.raises(ValueError, match="generation or history"):
            advance(env, new, rebuilt)
        assert rebuilt.load() == restored.state
    # The old HTTP server and SQLAlchemy engine are gone. Recover the
    # second UUID from its SQLite catalog using the same object store.
    with test_catalog(directory, mock_s3_server, bucket, reopen=True) as restarted:
        assert replace(rebuilt, catalog=restarted.client).load() == restored.state
        with native_reader(restarted) as read:
            assert read("fresh") == (restored.state.snapshot_id, restored.oracle)
    with native_reader(catalog) as read:
        assert read("fresh") == (first.state.snapshot_id, first.oracle)


def test_ltap_online(
    neon_env_builder: NeonEnvBuilder, target: tuple[Catalog, Publisher], test_output_dir: Path
) -> None:
    import time

    from fixtures.ltap_online import run_online

    def update(cur: cursor, rows: dict[int, str], version: int) -> tuple[int, dict[str, int | str]]:
        value = f"revision {version}"
        cur.execute("UPDATE items SET value=%s WHERE id BETWEEN 1 AND 100", (value,))
        ack = time.monotonic_ns()
        assert cur.rowcount == 100
        rows.update(dict.fromkeys(range(1, 101), value))
        return ack, {"operation": "update", "rows": cur.rowcount}

    initial = [(i, "x" * 150) for i in range(1, 1501)]
    run_online(neon_env_builder, target, test_output_dir, _seed, initial, update)
