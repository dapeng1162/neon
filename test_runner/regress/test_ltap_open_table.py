"""End-to-end Iceberg V2 publication on a disposable Neon primary."""

from __future__ import annotations

import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Event
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest
import requests
from fixtures.ltap import LIMIT_NS, Rows, VisibilityProbe
from fixtures.ltap_open_reader import external_reader

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from fixtures.ltap_open import Publisher
    from fixtures.ltap_open_catalog import Catalog
    from fixtures.neon_fixtures import Endpoint, NeonEnv
    from fixtures.remote_storage import MockS3Server
    from mypy_boto3_s3 import S3Client

pytestmark = pytest.mark.skipif(
    os.getenv("LTAP_PROTOTYPES") != "1", reason="requires the LTAP prototype dependencies"
)

INITIAL: Rows = [(i, f"item-{i}") for i in range(300)]


@pytest.fixture
def publication(
    neon_simple_env: NeonEnv,
    mock_s3_server: MockS3Server,
    mock_s3_client: S3Client,
    test_output_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[tuple[Endpoint, Publisher, Catalog]]:
    # Moto 5.0.6 stores the AWS SDK's optional chunk checksum trailers as data.
    monkeypatch.setenv("AWS_REQUEST_CHECKSUM_CALCULATION", "WHEN_REQUIRED")
    monkeypatch.setenv("AWS_RESPONSE_CHECKSUM_VALIDATION", "WHEN_REQUIRED")
    from fixtures.ltap_open import NAME, Publisher, source_snapshot
    from fixtures.ltap_open_catalog import test_catalog

    primary = neon_simple_env.endpoints.create_start("main")
    primary.safe_psql_many(
        [
            "CREATE TABLE items(id integer PRIMARY KEY, value text NOT NULL)",
            "CREATE TABLE item_progress(version bigint NOT NULL)",
            "INSERT INTO item_progress VALUES(0)",
            "INSERT INTO items SELECT i, 'item-' || i FROM generate_series(0,299) i",
        ]
    )
    bucket = f"ltap-{uuid4().hex}"
    mock_s3_client.create_bucket(Bucket=bucket)
    with source_snapshot(primary.connstr()) as (_, source, initial):
        assert initial == 0
    with test_catalog(test_output_dir, mock_s3_server, bucket) as catalog:
        table = catalog.client.load_table(NAME)
        publisher = Publisher(primary.connstr(), catalog.client, table.metadata.table_uuid, source)
        yield primary, publisher, catalog


def _commit(primary: Endpoint, sql: str) -> int:
    with primary.cursor(autocommit=False) as writer:
        writer.execute(sql)
        writer.execute("UPDATE item_progress SET version = version + 1")
        writer.connection.commit()
        return time.monotonic_ns()


def _check_file(catalog: Catalog, rows: int) -> None:
    import pyarrow.parquet as pq
    from fixtures.ltap_open import NAME

    table = catalog.client.load_table(NAME)
    (file,) = table.inspect.files().to_pylist()
    assert file["record_count"] == rows and file["content"] == 0
    with table.io.new_input(file["file_path"]).open() as stream:
        metadata = pq.read_metadata(stream)
    schema = metadata.schema.to_arrow_schema()
    assert schema.names == ["id", "value"]
    assert [column.metadata[b"PARQUET:field_id"] for column in schema] == [b"1", b"2"]
    assert metadata.num_rows == rows
    if rows > 128:
        assert metadata.num_row_groups > 1


def _history(catalog: Catalog, versions: list[int]) -> None:
    from fixtures.ltap_open import NAME, SCHEMA

    table = catalog.client.load_table(NAME)
    assert table.schema() == SCHEMA and table.metadata.format_version == 2
    assert table.properties["commit.retry.num-retries"] == "0"
    snapshots = table.metadata.snapshots
    assert [int(s.summary["ltap.version"]) for s in snapshots if s.summary] == versions
    assert len(snapshots) == len(versions)
    parent = None
    for index, snapshot in enumerate(snapshots):
        assert snapshot.parent_snapshot_id == parent
        assert snapshot.summary and snapshot.summary["ltap.source"]
        requirements = catalog.posts[index]
        assert {
            "type": "assert-ref-snapshot-id",
            "ref": "main",
            "snapshot-id": parent,
        } in requirements
        assert {"type": "assert-table-uuid", "uuid": str(table.metadata.table_uuid)} in requirements
        parent = snapshot.snapshot_id


def test_ltap_open_retry(publication: tuple[Endpoint, Publisher, Catalog]) -> None:
    from fixtures.ltap_open import NAME, source_snapshot
    from pyiceberg.exceptions import CommitFailedException

    primary, publisher, catalog = publication
    assert publisher.publish() == 0
    _history(catalog, [0])
    _check_file(catalog, 300)

    # Corrupt only the client's copy. Unknown progress must never be treated
    # as an empty destination or a safe reason to overwrite the current head.
    table = catalog.client.load_table(NAME)
    head = table.current_snapshot()
    assert head and head.summary
    properties = head.summary.additional_properties
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(catalog.client, "load_table", lambda name: table)
        del properties["ltap.version"]
        with pytest.raises(ValueError, match="unknown destination history"):
            publisher.publish()
        for invalid in ("-1", "1.5", ""):
            properties["ltap.version"] = invalid
            with pytest.raises(ValueError, match="unknown destination history"):
                publisher.publish()
        properties["ltap.version"] = "0"
        del properties["ltap.source"]
        with pytest.raises(ValueError, match="unknown destination history"):
            publisher.publish()
    assert publisher.publish() == 0
    assert len(catalog.posts) == 1

    # A child that exits on an HTTP error must identify the failed command.
    with (
        pytest.raises(RuntimeError, match=r"DuckDB reader failed during fresh .*exitcode=1"),
        external_reader(catalog.table_url + "/missing", catalog.storage) as read,
    ):
        read("fresh")

    def interrupted() -> None:
        raise InterruptedError("publication interrupted")

    # A cursor alone stabilizes its own scan, even at READ COMMITTED.
    # Advance both tables after reading progress but before opening the scan.
    with source_snapshot(primary.connstr()) as (source, _, version):
        assert version == 0
        _commit(primary, "UPDATE items SET value = 'v1' WHERE id < 100")
        with source.cursor(name="before_commit") as scan:
            scan.execute("SELECT id, value FROM public.items ORDER BY id")
            assert scan.fetchall() == INITIAL
        with source.cursor() as progress:
            progress.execute("SELECT version FROM public.item_progress")
            assert progress.fetchall() == [(0,)]

    with pytest.raises(InterruptedError):
        publisher.publish(after_upload=interrupted)
    assert len(catalog.posts) == 1
    with external_reader(catalog.table_url, catalog.storage) as read:
        assert read("open") == (0, INITIAL)
        catalog.lose_response = True
        with pytest.raises(requests.ConnectionError):
            publisher.publish()
        assert not catalog.lose_response
        assert publisher.publish() == 1
        assert read("close") == (0, INITIAL)
        assert read("fresh") == (1, [(i, "v1") for i in range(100)] + INITIAL[100:])
        assert len(catalog.posts) == 2

        _commit(primary, "UPDATE items SET value = 'v2' WHERE id < 100")

        def newer_commit() -> None:
            _commit(primary, "UPDATE items SET value = 'v3' WHERE id < 100")
            assert publisher.publish() == 3

        with pytest.raises(CommitFailedException):
            publisher.publish(after_upload=newer_commit)
        assert len(catalog.posts) == 4
        assert catalog.posts[-1] == catalog.posts[-2]
        assert publisher.publish() == 3
        _history(catalog, [0, 1, 3])
        assert read("fresh") == (3, [(i, "v3") for i in range(100)] + INITIAL[100:])

        # A zero-row replacement must remove all live files of the prior version.
        for upper in (100, 200, 300):
            _commit(primary, f"DELETE FROM items WHERE id < {upper}")
        assert publisher.publish() == 6
        assert read("fresh") == (6, [])
        _check_file(catalog, 0)
        _commit(primary, "INSERT INTO items VALUES (7, 'restored'), (8, 'again')")
        assert publisher.publish() == 7
        _check_file(catalog, 2)

    with pytest.raises(ValueError, match="identity"):
        replace(publisher, source="unknown").publish()
    with pytest.raises(ValueError, match="incompatible"):
        replace(publisher, table_uuid=uuid4()).publish()
    primary.safe_psql("UPDATE item_progress SET version = 2")
    with pytest.raises(ValueError, match="regressed"):
        publisher.publish()
    primary.safe_psql("ALTER TABLE items ADD COLUMN extra integer DEFAULT 7")
    with pytest.raises(ValueError, match="schema"):
        publisher.publish()
    assert len(catalog.posts) == 6

    # Each publication is synchronous. No scheduler or PG connection survives.
    primary.stop()
    with external_reader(catalog.table_url, catalog.storage) as read:
        assert read("fresh") == (7, [(7, "restored"), (8, "again")])


def test_ltap_open_table(
    publication: tuple[Endpoint, Publisher, Catalog], test_output_dir: Path
) -> None:
    primary, publisher, catalog = publication
    probe = VisibilityProbe("items", INITIAL)
    exporting, resume, observed_first, stop = Event(), Event(), Event(), Event()

    def during_export() -> None:
        if not exporting.is_set():
            exporting.set()
            assert resume.wait(15), "second transaction did not commit during export"

    def publish_online() -> None:
        while not stop.wait(0.25):
            version = publisher.publish(after_first_batch=during_export)
            if version == 1:
                assert observed_first.wait(15), "first replacement was never observed"

    bootstrap_start = time.monotonic_ns()
    assert publisher.publish() == 0
    with (
        external_reader(catalog.table_url, catalog.storage) as long_read,
        external_reader(catalog.table_url, catalog.storage) as fresh,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        assert fresh("fresh") == long_read("open") == (0, INITIAL)
        bootstrap_ns = time.monotonic_ns() - bootstrap_start
        worker = pool.submit(publish_online)
        observations: list[tuple[int, int]] = []

        def poll() -> None:
            if worker.done():
                worker.result()
                pytest.fail("publisher stopped early")
            try:
                version, rows = fresh("fresh")
            except Exception:
                probe.unavailable(time.monotonic_ns())
                raise
            completed = time.monotonic_ns()
            probe.observe(version, rows, completed)
            observations.append((version, completed))

        def wait_visible(version: int) -> None:
            deadline = probe.samples[version - 1].acknowledged_ns + LIMIT_NS
            while probe.visible < version:
                poll()
                assert observations[-1][1] <= deadline
                if probe.visible < version:
                    time.sleep(0.1)

        def write(sql: str, expected: Rows) -> int:
            if probe.samples:
                earliest = probe.samples[-1].acknowledged_ns + 1_000_000_000
                time.sleep(max(0, earliest - time.monotonic_ns()) / 1e9)
            ack = _commit(primary, sql)
            probe.commit(len(probe.samples) + 1, expected, ack)
            return ack

        try:
            first = INITIAL[:200] + [(i, "first") for i in range(200, 300)]
            second = INITIAL[:200] + [(i, "second") for i in range(200, 300)]
            appended = [*second, (300, "extra"), (301, "new")]
            write("UPDATE items SET value = 'first' WHERE id >= 200", first)
            assert exporting.wait(10)
            poll()
            assert probe.visible == 0
            # Change the still unread batches while the server cursor is open.
            write("UPDATE items SET value = 'second' WHERE id >= 200", second)
            resume.set()
            wait_visible(1)
            assert long_read("close") == (0, INITIAL)
            observed_first.set()
            wait_visible(2)
            write("INSERT INTO items VALUES(300,'extra'),(301,'new')", appended)
            wait_visible(3)
            idle_start = write("DELETE FROM items WHERE id < 2", appended[2:])
            wait_visible(4)
            idle_end = idle_start + 60_000_000_000
            while (remaining := idle_end - time.monotonic_ns()) > 0:
                time.sleep(min(remaining / 1e9, 2))
                poll()
            probe.require_complete(time.monotonic_ns())
            assert not probe.outages
        finally:
            stop.set()
            resume.set()
            observed_first.set()
            report = probe.report(time.monotonic_ns())
            report.update(bootstrap_ns=bootstrap_ns, observations=observations)
            (test_output_dir / "visibility.json").write_text(json.dumps(report, indent=2))
        # Propagate a background failure only if the main assertions succeeded.
        worker.result(timeout=15)

    # The publisher has stopped using the shared REST session.
    assert len(catalog.posts) == 5
    _history(catalog, [0, 1, 2, 3, 4])
