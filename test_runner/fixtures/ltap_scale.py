"""Exclusive owner for one disposable, cooperatively read Iceberg full copy."""

from __future__ import annotations

import hashlib
import json
import os
from contextlib import contextmanager
from dataclasses import dataclass, replace
from threading import Lock
from typing import TYPE_CHECKING
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.io.pyarrow import parquet_file_to_data_file
from pyiceberg.schema import Schema
from pyiceberg.types import IntegerType, NestedField

from fixtures.ltap_open import NAME, SCHEMA
from fixtures.ltap_open_catalog import test_catalog
from fixtures.ltap_open_reader import native_reader
from fixtures.ltap_publish import _live_files
from fixtures.ltap_scale_source import MAX_ROWS

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from contextlib import ExitStack
    from pathlib import Path
    from typing import Never, SupportsIndex

    from mypy_boto3_s3 import S3Client
    from psycopg2.extensions import cursor
    from pyiceberg.manifest import DataFile
    from pyiceberg.table import Table

    from fixtures.ltap import Rows
    from fixtures.ltap_scale_source import Source
    from fixtures.remote_storage import MockS3Server


@dataclass(frozen=True)
class Image:
    snapshot: int
    parent: int | None
    attempt: str
    version: int
    digest: str
    files: frozenset[str]


class FullCopy:
    """Every instance creates a new table. Never adopt a previous owner's prefix."""

    def __init__(
        self,
        stack: ExitStack,
        directory: Path,
        s3: MockS3Server,
        client: S3Client,
        source: Source,
    ) -> None:
        self.source = source
        with source.locked() as cur:
            self.placement = source.placement()
            self.registration, _ = source.identity(cur)
            self._check_placement()
        self.schema = SCHEMA
        if source.evolved:
            self.schema = Schema(
                *SCHEMA.fields, NestedField(3, "rating", IntegerType(), required=True)
            )
        self.bucket = f"ltap-{uuid4().hex}"
        client.create_bucket(Bucket=self.bucket)
        root = directory / self.bucket
        root.mkdir()
        self.catalog = stack.enter_context(test_catalog(root, s3, self.bucket, schema=self.schema))
        table = self.catalog.client.load_table(NAME)
        self.uuid = table.metadata.table_uuid
        self.location = table.location()
        if not self.location.startswith(f"s3://{self.bucket}/") or table.snapshots():
            raise ValueError("expected fresh destination")

        self._pid: int | None = os.getpid()
        self._lock = Lock()
        self._readers = 0
        self._writer = self._maintenance = False
        self._owned: set[str] = set()
        self._history: set[int] = set()
        self._expiring = False
        self.head: Image | None = None
        self.pending: Image | None = None
        stack.callback(self.abandon)

    def __reduce_ex__(self, protocol: SupportsIndex, /) -> Never:
        # Copy and pickle would split admission counters for the same UUID.
        raise TypeError("cannot copy or serialize a full-copy owner")

    def abandon(self) -> None:
        """Permanently close admission and retain the entire published prefix."""
        with self._lock:
            if self._readers or self._writer or self._maintenance:
                raise RuntimeError("table busy")
            self._pid = None

    def _check_placement(self) -> None:
        if self.source.placement() != self.placement:
            raise ValueError("shard generation changed")

    @contextmanager
    def _admit(
        self, *, reader: bool = False, maintenance: bool = False, reconcile: bool = False
    ) -> Iterator[None]:
        with self._lock:
            if self._pid != os.getpid():
                raise RuntimeError("owner lost")
            if (
                self._maintenance
                or (self._writer and not reader)
                or (maintenance and self._readers)
            ):
                raise RuntimeError("table busy")
            if (self.pending and not reconcile) or (self._expiring and not maintenance):
                raise RuntimeError("unresolved catalog change")
            if reader:
                self._readers += 1
            elif maintenance:
                self._maintenance = True
            else:
                self._writer = True
        try:
            yield
        finally:
            with self._lock:
                if reader:
                    self._readers -= 1
                elif maintenance:
                    self._maintenance = False
                else:
                    self._writer = False

    @contextmanager
    def reader(self) -> Iterator[Callable[[str], tuple[int, Rows]]]:
        # Pin before resolving any catalog name and through child process exit.
        with self._admit(reader=True), native_reader(self.catalog, bags=True) as read:
            yield read

    def _load(self, expected: Image | None, history: set[int]) -> Table:
        table = self.catalog.client.load_table(NAME)
        head = table.current_snapshot()
        if (
            table.metadata.table_uuid != self.uuid
            or table.location() != self.location
            or table.metadata.format_version != 2
            or table.schema() != self.schema
            or len(table.metadata.schemas) != 1
            or table.spec().fields
            or table.properties.get("commit.retry.num-retries") != "0"
            or set(table.metadata.refs) != ({"main"} if expected else set())
            or head != table.snapshot_by_name("main")
            or {s.snapshot_id for s in table.snapshots()} != history
        ):
            raise ValueError("unexpected destination or history")
        if expected is not None and (
            not head
            or head.snapshot_id != expected.snapshot
            or head.parent_snapshot_id != expected.parent
            or not head.summary
            or head.summary.get("ltap.source") != self.registration
            or head.summary.get("ltap.shards") != json.dumps(self.placement)
            or head.summary.get("ltap.attempt") != expected.attempt
            or head.summary.get("ltap.version") != str(expected.version)
            or head.summary.get("ltap.digest") != expected.digest
            or set(_live_files(table)) != expected.files
            or not expected.files <= self._owned
        ):
            raise ValueError("unconfirmed publication")
        return table

    def _stage(
        self, table: Table, cur: cursor, count: int, compact: bool
    ) -> tuple[list[DataFile], str]:
        schema = self.schema.as_arrow()
        order = 'id,value COLLATE "C"' + (",rating" if self.source.evolved else "")
        digest = hashlib.sha256()
        files: list[DataFile] = []
        with cur.connection.cursor(name="ltap_copy") as rows:
            rows.execute(f"SELECT * FROM public.{self.source.name} ORDER BY {order}")
            while count or not files:
                path = f"{self.location}/data/{uuid4().hex}.parquet"
                left = min(count, MAX_ROWS if compact else 8192)
                with (
                    table.io.new_output(path).create() as stream,
                    pq.ParquetWriter(stream, schema) as out,
                ):
                    while left:
                        batch = rows.fetchmany(min(left, 1024))
                        if not batch:
                            raise ValueError("short export")
                        digest.update(json.dumps(batch).encode())
                        columns = dict(zip(schema.names, zip(*batch, strict=True), strict=True))
                        out.write_batch(pa.RecordBatch.from_pydict(columns, schema=schema))
                        count -= len(batch)
                        left -= len(batch)
                self._owned.add(path)
                files.append(parquet_file_to_data_file(table.io, table.metadata, path))
            if rows.fetchone() is not None:
                raise ValueError("unexpected extra rows")
        return files, digest.hexdigest()

    def publish(
        self,
        *,
        compact: bool = False,
        before_scan: Callable[[], None] | None = None,
        staged: Callable[[], None] | None = None,
    ) -> Image:
        with self._admit():
            table = self._load(self.head, self._history)
            with self.source.locked() as cur:
                self._check_placement()
                source, version = self.source.identity(cur)
                if source != self.registration or (self.head and version < self.head.version):
                    raise ValueError("source changed or regressed")
                if compact:
                    if not self.head or self.head.version != version or len(self.head.files) < 2:
                        raise ValueError("compaction needs an unchanged multi-file image")
                elif self.head and version == self.head.version:
                    return self.head
                count = self.source.check_size(cur)
                if before_scan:
                    before_scan()
                files, digest = self._stage(table, cur, count, compact)
                if compact and self.head and digest != self.head.digest:
                    raise ValueError("source changed during compaction")
                if staged:
                    staged()
                self._check_placement()
                attempt = uuid4().hex
                summary = {
                    "ltap.source": source,
                    "ltap.shards": json.dumps(self.placement),
                    "ltap.version": str(version),
                    "ltap.attempt": attempt,
                    "ltap.digest": digest,
                }
                with table.transaction() as tx:
                    with tx.update_snapshot(snapshot_properties=summary).overwrite() as replacement:
                        for old in _live_files(table).values():
                            replacement.delete_data_file(old)
                        for new in files:
                            replacement.append_data_file(new)
                    # From here a lost response can mean an in-flight or committed
                    # replacement. Never infer failure from a GET of the old head.
                    self.pending = Image(
                        replacement.snapshot_id,
                        table.metadata.current_snapshot_id,
                        attempt,
                        version,
                        digest,
                        frozenset(f.file_path for f in files),
                    )
            return self._confirm()

    def _confirm(self) -> Image:
        image = self.pending
        if not image:
            raise RuntimeError("no unresolved publication")
        self._load(image, self._history | {image.snapshot})
        self._history.add(image.snapshot)
        self.head, self.pending = image, None
        return image

    def reconcile(self) -> Image:
        with self._admit(reconcile=True):
            return self._confirm()

    def collect(self, *, before_delete: Callable[[], None] | None = None) -> set[str]:
        """Expire old snapshots, then delete only owned data outside the retained manifest."""
        with self._admit(maintenance=True):
            if not self.head:
                raise RuntimeError("no published image")
            kept = {self.head.snapshot}
            if not self._expiring:
                table = self._load(self.head, self._history)
                if expired := sorted(self._history - kept):
                    self._expiring = True
                    table.maintenance.expire_snapshots().by_ids(expired).commit()
            # A retry of an ambiguous expiry may proceed only on the exact
            # post-expiration state. There must be one head and no other refs.
            # PyIceberg clears parent_snapshot_id when expiring that parent.
            # Check every other aspect of the retained snapshot unchanged.
            retained = replace(self.head, parent=None)
            table = self._load(retained, kept)
            self.head = retained
            self._history = kept
            self._expiring = False
            if before_delete:
                before_delete()
            unused = self._owned.difference(_live_files(table))
            for path in sorted(unused):
                table.io.delete(path)
                self._owned.remove(path)
            return unused
