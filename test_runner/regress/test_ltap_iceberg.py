"""Single-table snapshot, page-group publication and recovery controls."""

from __future__ import annotations

import hashlib
import json
import os
from contextlib import closing
from dataclasses import replace
from multiprocessing import get_context
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest
import requests
from fixtures.ltap_open_reader import native_reader

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path
    from uuid import UUID

    from fixtures.ltap_open_catalog import Catalog
    from fixtures.ltap_publish import Publisher, State
    from fixtures.remote_storage import MockS3Server
    from mypy_boto3_s3 import S3Client

pytestmark = pytest.mark.skipif(
    os.getenv("LTAP_INCREMENTAL") != "1", reason="requires the LTAP incremental dependencies"
)


@pytest.fixture
def destination(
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
        yield catalog, Publisher(catalog.client, table_uuid, "source-a", "writer-a")


def test_ltap_iceberg_native(destination: tuple[Catalog, Publisher]) -> None:
    from fixtures.ltap_open import NAME

    catalog, publisher = destination
    assert publisher.load() is None
    original = [(0, "a"), (1, "b"), (2, "c")]
    initial = publisher.publish(None, 4, {}, {}, anchor=41)
    with native_reader(catalog) as long, native_reader(catalog) as read:
        assert read("fresh") == (initial.snapshot_id, [])
        first = publisher.publish(initial, 8, {}, {0: original[:2], 1: original[2:]}, anchor=42)
        assert long("open") == read("fresh") == (first.snapshot_id, original)
        second = publisher.publish(first, 16, {"42": [33]}, {1: [(2, "d")]}, anchor=43)
        assert first.files[0] == second.files[0]
        assert first.files[1] != second.files[1]
        io = catalog.client.load_table(NAME).io
        assert second.sizes == {g: len(io.new_input(p)) for g, p in second.files.items()}
        assert 0 < second.sizes[1] < sum(first.sizes.values())
        assert read("fresh") == (second.snapshot_id, [(0, "a"), (1, "b"), (2, "d")])
        assert long("close") == (first.snapshot_id, original)
        # Drop all visible rows, then recover while an unresolved transaction
        # changes state only. A zero-row file must not escape the overwrite.
        empty = publisher.publish(second, 24, second.pending, {0: [], 1: []}, anchor=44)
        assert read("fresh") == (empty.snapshot_id, [])
        resolved = publisher.publish(empty, 32, {}, {}, anchor=45)
        assert resolved.snapshot_id != empty.snapshot_id
        assert resolved.pending == {}
        assert read("fresh") == (resolved.snapshot_id, [])
        restored = publisher.publish(resolved, 40, {}, {0: [(5, "again")]}, anchor=45)
        assert read("fresh") == (restored.snapshot_id, [(5, "again")])
        assert read("fresh") == (restored.snapshot_id, [(5, "again")])
    with native_reader(catalog) as read:
        assert read("fresh") == (restored.snapshot_id, [(5, "again")])


def _crash(uri: str, storage: dict[str, str], table_uuid: UUID, base: State, stage: str) -> None:
    from fixtures.ltap_publish import Publisher
    from pyiceberg.catalog.rest import RestCatalog

    def terminate() -> None:
        os._exit(71)

    publisher = Publisher(
        RestCatalog("test", uri=uri, **storage), table_uuid, "source-a", "writer-a"
    )
    publisher.publish(
        base,
        16,
        {"43": [32]},
        {1: [(2, "b")]},
        anchor=44,
        before_upload=terminate if stage == "before_upload" else None,
        after_upload=terminate if stage == "after_upload" else None,
        after_commit=terminate if stage == "after_commit" else None,
    )


def test_ltap_iceberg_recovery(
    destination: tuple[Catalog, Publisher], monkeypatch: pytest.MonkeyPatch
) -> None:
    import pyarrow as pa
    from fixtures.ltap_open import NAME, SCHEMA
    from fixtures.ltap_open_catalog import WRITER_HEADER
    from pyiceberg.catalog.rest import RestCatalog
    from pyiceberg.exceptions import CommitFailedException

    catalog, publisher = destination
    first = publisher.publish(None, 8, {"42": [0]}, {0: [(1, "a")]}, anchor=43)
    assert len(catalog.posts) == 1
    assert {"type": "assert-table-uuid", "uuid": str(publisher.table_uuid)} in catalog.posts[0]
    assert {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": None} in catalog.posts[
        0
    ]

    for stage in ("before_upload", "after_upload", "after_commit"):
        child = get_context("spawn").Process(
            target=_crash,
            args=(
                catalog.table_url.split("/v1/")[0],
                catalog.storage,
                publisher.table_uuid,
                first,
                stage,
            ),
        )
        child.start()
        try:
            child.join(25)
            assert child.exitcode == 71
        finally:
            if child.is_alive():
                child.kill()
                child.join()
            child.close()
        second = replace(publisher).load()
        assert second is not None
        if stage == "after_commit":
            assert second.lsn == 16 and second.pending == {"43": [32]}
            assert first.files[0] == second.files[0]
            assert len(catalog.posts) == 2
        else:
            assert second == first and len(catalog.posts) == 1

    catalog.lose_response = True
    with pytest.raises(requests.ConnectionError):
        publisher.publish(second, 24, {}, {1: [(2, "c")]}, anchor=45)
    third = publisher.load()
    assert third and third.lsn == 24 and not third.pending
    assert len(catalog.posts) == 3
    with pytest.raises(ValueError, match="stale base"):
        publisher.publish(second, 24, {}, {1: [(2, "c")]}, anchor=45)
    assert len(catalog.posts) == 3
    with pytest.raises(ValueError, match="regressed"):
        publisher.publish(third, 16, {}, {}, anchor=45)
    with pytest.raises(ValueError, match="incompatible state"):
        replace(publisher, source="replaced-source").load()

    def race() -> None:
        publisher.publish(third, 32, {}, {}, anchor=46)

    with pytest.raises(CommitFailedException):
        publisher.publish(third, 40, {}, {0: [(1, "bad")]}, anchor=47, after_upload=race)
    assert len(catalog.posts) == 5 and catalog.posts[-1] == catalog.posts[-2]
    winner = publisher.load()
    assert winner and winner.lsn == 32

    def takeover() -> None:
        publisher.rotate(winner, "writer-b")

    with pytest.raises(CommitFailedException, match="fenced writer"):
        publisher.publish(winner, 40, {}, {0: [(1, "bad")]}, anchor=47, after_upload=takeover)
    assert len(catalog.posts) == 7 and catalog.posts[-1] == catalog.posts[-2]
    assert {
        "type": "assert-ref-snapshot-id",
        "ref": "main",
        "snapshot-id": winner.snapshot_id,
    } in catalog.posts[-1]
    with pytest.raises(ValueError, match="fenced"):
        publisher.load()
    active = replace(publisher, epoch="writer-b")
    fourth = active.load()
    assert fourth and fourth.lsn == winner.lsn and fourth.snapshot_id != winner.snapshot_id
    with pytest.raises(ValueError, match="handoff"):
        active.rotate(fourth, "writer-a")

    # Bypass Publisher completely. A raw stale client may read the new main
    # ref and send valid CAS requirements, but cannot use its old token.
    stale = {**catalog.client.properties, f"header.{WRITER_HEADER}": publisher.epoch}
    with closing(RestCatalog("test", **stale)) as client:
        refreshed = client.load_table(NAME)
        with pytest.raises(CommitFailedException, match="fenced writer"):
            refreshed.append(
                pa.Table.from_pylist([{"id": 3, "value": "bad"}], schema=SCHEMA.as_arrow())
            )
    assert {
        "type": "assert-ref-snapshot-id",
        "ref": "main",
        "snapshot-id": fourth.snapshot_id,
    } in catalog.posts[-1]
    assert active.load() == fourth
    with native_reader(catalog) as read:
        assert read("fresh") == (fourth.snapshot_id, [(1, "a"), (2, "c")])

    table = catalog.client.load_table(NAME)
    head = table.current_snapshot()
    assert head and head.summary
    assert len(table.snapshots()) == 5
    path = head.summary["ltap.state"]
    with table.io.new_input(path).open() as stream:
        state = json.loads(stream.read())
    # Faults in the producer can yield a valid checksum over bad state.
    # Preserve the catalog object so each injected digest reaches load().
    with monkeypatch.context() as patch:
        patch.setattr(catalog.client, "load_table", lambda _: table)
        for change, error in (
            ({"format": 2}, "incompatible state"),
            ({"parent": None}, "incompatible state"),
            ({"pending": {"01": [2]}}, "invalid pending"),
            ({"files": {"0": fourth.files[0]}}, "missing page group"),
            ({"files": {"0": fourth.files[1], "1": fourth.files[0]}}, "invalid page group"),
        ):
            raw = json.dumps({**state, **change}).encode()
            with table.io.new_output(path).create(overwrite=True) as stream:
                stream.write(raw)
            head.summary["ltap.sha256"] = hashlib.sha256(raw).hexdigest()
            with pytest.raises(ValueError, match=error):
                active.load()
        table.metadata.snapshots.pop(1)
        with pytest.raises(ValueError, match="ancestry"):
            active.load()
    with table.io.new_output(path).create(overwrite=True) as stream:
        stream.write(b"{}")
    with pytest.raises(ValueError, match="checksum"):
        active.load()
    assert len(catalog.posts) == 8


def test_ltap_iceberg_compatibility(destination: tuple[Catalog, Publisher]) -> None:
    import pyarrow as pa
    from fixtures.ltap_iceberg_compat import delete_row
    from fixtures.ltap_open import NAME, SCHEMA
    from pyiceberg.types import IntegerType

    catalog, publisher = destination
    rows = [(-2147483648, ""), (0, "ice 🍊"), (2147483647, "trailing ")]
    table = catalog.client.load_table(NAME)
    table.append(
        pa.Table.from_pylist(
            [{"id": key, "value": value} for key, value in rows], schema=SCHEMA.as_arrow()
        )
    )
    head = table.current_snapshot()
    assert head is not None
    (task,) = table.scan().plan_files()
    with pytest.raises(ValueError, match="unknown snapshot history"):
        publisher.load()
    with native_reader(catalog) as read:
        assert read("fresh") == (head.snapshot_id, rows)
        # Reader-only controls. The incremental writer rejects schema changes
        # and any foreign history, even if the engine can read the table.
        with table.update_schema() as update:
            update.add_column("extra", IntegerType())
        extended = [(*row, None) for row in rows]
        assert read("fresh") == (head.snapshot_id, extended)
        with pytest.raises(ValueError, match="incompatible destination"):
            publisher.load()
        pos = delete_row(catalog.client, path=task.file.file_path, position=1, key=None)
        assert read("fresh") == (pos, [extended[0], extended[2]])
        eq = delete_row(catalog.client, path=task.file.file_path, position=0, key=rows[0][0])
        assert read("fresh") == (eq, [extended[2]])
