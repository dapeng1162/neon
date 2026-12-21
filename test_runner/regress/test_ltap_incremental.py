"""Physical changes through an actual Static Compute into DuckDB over Iceberg."""

from __future__ import annotations

import os
from dataclasses import replace
from typing import TYPE_CHECKING
from uuid import uuid4

import psycopg2
import pytest
from fixtures.common_types import Lsn
from fixtures.ltap_incremental import Publication, advance, reference_rows, register
from fixtures.ltap_open_reader import native_reader
from fixtures.neon_fixtures import wait_for_last_flush_lsn

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from fixtures.ltap_open_catalog import Catalog
    from fixtures.ltap_publish import Publisher
    from fixtures.neon_fixtures import Endpoint, NeonEnv, NeonEnvBuilder
    from fixtures.remote_storage import MockS3Server
    from mypy_boto3_s3 import S3Client

pytestmark = pytest.mark.skipif(
    os.getenv("LTAP_INCREMENTAL") != "1", reason="requires the LTAP incremental dependencies"
)


@pytest.fixture
def target(
    mock_s3_server: MockS3Server,
    mock_s3_client: S3Client,
    test_output_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[tuple[Catalog, Publisher]]:
    monkeypatch.setenv("AWS_REQUEST_CHECKSUM_CALCULATION", "WHEN_REQUIRED")
    monkeypatch.setenv("AWS_RESPONSE_CHECKSUM_VALIDATION", "WHEN_REQUIRED")
    from fixtures.ltap_open import NAME
    from fixtures.ltap_open_catalog import test_catalog
    from fixtures.ltap_publish import Publisher

    bucket = f"ltap-{uuid4().hex}"
    mock_s3_client.create_bucket(Bucket=bucket)
    with test_catalog(test_output_dir, mock_s3_server, bucket) as catalog:
        table_uuid = catalog.client.load_table(NAME).metadata.table_uuid
        yield catalog, Publisher(catalog.client, table_uuid, "unbound", uuid4().hex)


def _seed(env: NeonEnv, *, fillfactor: int = 65) -> Endpoint:
    primary = env.endpoints.create_start(
        "main", config_lines=["fsync=on", "synchronous_commit=on", "max_prepared_transactions=16"]
    )
    primary.safe_psql(f"""CREATE TABLE public.items (id integer PRIMARY KEY, value text NOT NULL)
        WITH (fillfactor={fillfactor},autovacuum_enabled=false);
        INSERT INTO public.items SELECT g,repeat('x',150) FROM generate_series(1,1500) g""")
    return primary


def _wait(env: NeonEnv, primary: Endpoint) -> None:
    # Only the deterministic differential tests synchronize here. Supplying
    # the flush position explicitly avoids a test helper CHECKPOINT.
    pos = Lsn(primary.safe_psql_scalar("SELECT pg_current_wal_flush_lsn()"))
    wait_for_last_flush_lsn(
        env, primary, env.initial_tenant, env.initial_timeline, last_flush_lsn=pos
    )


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
    import json
    import time
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event, Lock

    from fixtures.ltap import VisibilityProbe

    neon_env_builder.num_safekeepers = 3
    neon_env_builder.safekeepers_enable_fsync = True
    env = neon_env_builder.init_start(initial_tenant_conf={"lsn_lease_length": "5m"})
    primary = _seed(env)
    assert primary.safe_psql(
        "SELECT current_setting('fsync'),current_setting('synchronous_commit')"
    ) == [("on", "on")]
    catalog, unbound = target
    reg = register(env, primary, 32)
    writer = replace(unbound, source=reg.source)
    first = advance(env, reg, writer)
    assert first
    initial = [(i, "x" * 150) for i in range(1, 1501)]
    probe = VisibilityProbe("items", initial)
    lock = Lock()
    started = Event()
    count = 12
    observations: list[dict[str, int]] = []
    rows = dict(initial)

    def change(version: int) -> None:
        # Vary ordinary business data. No progress row, heartbeat or
        # supplemental flush is available to the publisher.
        value = f"revision {version}"
        with primary.cursor() as cur, lock:
            cur.execute("UPDATE items SET value=%s WHERE id BETWEEN 1 AND 100", (value,))
            ack = time.monotonic_ns()
            assert cur.rowcount == 100
            rows.update(dict.fromkeys(range(1, 101), value))
            probe.commit(version, sorted(rows.items()), ack)
            started.set()

    def workload() -> None:
        for version in range(1, count + 1):
            if version > 1:
                time.sleep(1)
            change(version)

    def fail() -> None:
        raise TimeoutError("staged batch interrupted")

    def report() -> None:
        with lock:
            data = probe.report(time.monotonic_ns())
            data["publications"] = observations
            (test_output_dir / "visibility.json").write_text(json.dumps(data, indent=2))

    try:
        with native_reader(catalog) as long, native_reader(catalog) as read:
            assert long("open") == read("fresh") == (first.state.snapshot_id, initial)

            previous = first.state

            def drain(limit: int) -> None:
                nonlocal previous
                deadline = time.monotonic() + 30
                while probe.visible < limit:
                    if time.monotonic() > deadline:
                        raise TimeoutError("external query deadline")
                    begin = time.monotonic_ns()
                    result = advance(env, reg, writer)
                    if result is None:
                        time.sleep(0.1)
                        continue
                    snapshot, actual = read("fresh")
                    with lock:
                        finished = time.monotonic_ns()
                        assert snapshot == result.state.snapshot_id
                        version = 0 if actual == initial else int(actual[0][1].split()[1])
                        probe.observe(version, actual, finished)
                        observations.append(
                            {
                                "lsn": result.state.lsn,
                                "snapshot": snapshot,
                                "version": version,
                                "elapsed_ns": finished - begin,
                                "groups": len(result.groups),
                                "wal_bytes": result.changes["wal_bytes"],
                                "parquet_bytes": sum(
                                    result.state.sizes[g]
                                    for g, path in result.state.files.items()
                                    if previous.files.get(g) != path
                                ),
                            }
                        )
                    previous = result.state
                    report()

            with ThreadPoolExecutor(max_workers=1) as pool:
                job = pool.submit(workload)
                assert started.wait(5)
                # The first cut may still be the registration cut. Wait for
                # the first real advance without adding any source writes.
                with pytest.raises(TimeoutError, match="staged batch interrupted"):
                    deadline = time.monotonic() + 10
                    while time.monotonic() < deadline:
                        if advance(env, reg, writer, before_commit=fail) is not None:
                            pytest.fail("injected failure did not reach the commit")
                        time.sleep(0.05)
                assert writer.load() == first.state
                assert read("fresh") == (first.state.snapshot_id, initial)
                drain(count)
                job.result()
            assert any(0 < item["version"] < count for item in observations)
            assert long("close") == (first.state.snapshot_id, initial)
            time.sleep(1)
            change(count + 1)
            idle = time.monotonic() + 60
            drain(count + 1)
            probe.require_complete(time.monotonic_ns())
            time.sleep(max(0, idle - time.monotonic()))
            last = writer.load()
            assert last and read("fresh") == (last.snapshot_id, sorted(rows.items()))
        # Reopen every measured cut separately, outside the timed path.
        assert reference_rows(env, first.state.lsn) == initial
        for sample in observations:
            assert reference_rows(env, sample["lsn"]) == probe.expected[sample["version"]]
        env.stop()
        with native_reader(catalog) as fresh:
            assert fresh("fresh") == (last.snapshot_id, sorted(rows.items()))
    finally:
        report()
    probe.require_complete(time.monotonic_ns())
