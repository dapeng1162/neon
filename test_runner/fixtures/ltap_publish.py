"""Atomic Iceberg V2 replacement of complete LTAP heap page groups."""

from __future__ import annotations

import hashlib
import json
import re
from contextlib import closing
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.io.pyarrow import parquet_file_to_data_file
from pyiceberg.manifest import DataFileContent

from fixtures.ltap_open import BATCH_SIZE, NAME, SCHEMA
from fixtures.ltap_open_catalog import WRITER_HEADER, epoch_id

if TYPE_CHECKING:
    from collections.abc import Callable
    from uuid import UUID

    from pyiceberg.manifest import DataFile
    from pyiceberg.table import Table

Groups = dict[int, list[tuple[int, str]]]
Pending = dict[str, list[int]]


def _uint(value: int, bits: int) -> bool:
    return type(value) is int and 0 <= value < 1 << bits


def _decimal(value: str) -> bool:
    return isinstance(value, str) and re.fullmatch(r"0|[1-9][0-9]*", value) is not None


def _validate(lsn: int, anchor: int, pending: Pending) -> None:
    if not _uint(lsn, 64) or not lsn or not _uint(anchor, 64) or not isinstance(pending, dict):
        raise ValueError("invalid WAL state")
    for xid, blocks in pending.items():
        if (
            not _decimal(xid)
            or not _uint(int(xid), 64)
            or not isinstance(blocks, list)
            or not blocks
            or not all(_uint(b, 32) for b in blocks)
            or len(set(blocks)) != len(blocks)
        ):
            raise ValueError("invalid pending transaction")


def _live_files(table: Table) -> dict[str, DataFile]:
    # Scan planning prunes zero-row files, which still require replacement.
    live = {}
    if head := table.current_snapshot():
        for manifest in head.manifests(table.io):
            for entry in manifest.fetch_manifest_entry(table.io, discard_deleted=True):
                file = entry.data_file
                if file.content != DataFileContent.DATA or file.file_path in live:
                    raise ValueError("unsupported or duplicate live file")
                live[file.file_path] = file
    return live


def _history(table: Table) -> set[str]:
    """The single-writer protocol allows one unexpired linear history."""
    parent = None
    lsn = 0
    epochs: set[str] = set()
    batches: set[str] = set()
    previous = None
    for snapshot in table.snapshots():
        if snapshot.parent_snapshot_id != parent or not snapshot.summary:
            raise ValueError("broken snapshot ancestry")
        summary = snapshot.summary
        epoch = summary.get("ltap.epoch")
        position = summary.get("ltap.lsn")
        batch = summary.get("ltap.batch")
        if (
            not epoch
            or not re.fullmatch("[0-9a-f]{64}", epoch)
            or not position
            or not _decimal(position)
            or not batch
            or batch in batches
            or not re.fullmatch("[0-9a-f]{32}", batch)
            or summary.get("ltap.state") != f"{table.location()}/ltap/{batch}.json"
            or not re.fullmatch("[0-9a-f]{64}", summary.get("ltap.sha256", ""))
        ):
            raise ValueError("unknown snapshot history")
        batches.add(batch)
        if previous is None or previous == epoch:
            if int(position) <= lsn:
                raise ValueError("source progress regressed")
        elif epoch in epochs or int(position) != lsn:
            raise ValueError("invalid writer handoff")
        previous = epoch
        epochs.add(epoch)
        lsn = int(position)
        parent = snapshot.snapshot_id
    if (
        table.metadata.current_snapshot_id != parent
        or set(table.metadata.refs) != ({"main"} if parent is not None else set())
        or table.current_snapshot() != table.snapshot_by_name("main")
    ):
        raise ValueError("unexpected catalog head")
    return epochs


@dataclass(frozen=True)
class State:
    """An accepted catalog snapshot and the source checkpoint it covers."""

    snapshot_id: int
    batch: str
    lsn: int
    anchor: int
    pending: Pending
    files: dict[int, str]
    sizes: dict[int, int]


@dataclass(frozen=True)
class Publisher:
    """One registered source and writer epoch. Recover by calling load()."""

    catalog: RestCatalog
    table_uuid: UUID
    source: str
    epoch: str = field(repr=False)
    # Local to newly encoded groups. Handoffs copy the existing file verbatim.
    batch_rows: int = field(default=BATCH_SIZE, kw_only=True)

    def __post_init__(self) -> None:
        if type(self.batch_rows) is not int or self.batch_rows not in (128, 1024):
            raise ValueError("invalid Parquet batch size")

    def _load(self) -> tuple[Table, State | None, dict[str, DataFile]]:
        table = self.catalog.load_table(NAME)
        if (
            not re.fullmatch("[A-Za-z0-9_-]+", self.epoch)
            or not self.source
            or table.metadata.table_uuid != self.table_uuid
            or table.metadata.format_version != 2
            or table.schema() != SCHEMA
            or len(table.metadata.schemas) != 1
            or table.spec().fields
            or len(table.metadata.partition_specs) != 1
            or table.properties.get("commit.retry.num-retries") != "0"
        ):
            raise ValueError("incompatible destination")
        _history(table)
        head = table.current_snapshot()
        if head is None:
            return table, None, {}
        summary = head.summary
        if not summary or summary.get("ltap.epoch") != epoch_id(self.epoch):
            raise ValueError("fenced writer")
        batch = summary["ltap.batch"]
        with table.io.new_input(summary["ltap.state"]).open() as stream:
            raw = stream.read()
        if hashlib.sha256(raw).hexdigest() != summary.get("ltap.sha256"):
            raise ValueError("state checksum mismatch")
        data = json.loads(raw)
        if (
            not isinstance(data, dict)
            or type(data.get("format")) is not int
            or data.get("format") != 1
            or data.get("batch") != batch
            or data.get("destination") != str(self.table_uuid)
            or data.get("source") != self.source
            or data.get("epoch") != epoch_id(self.epoch)
            or "parent" not in data
            or data["parent"] != head.parent_snapshot_id
            or str(data.get("lsn")) != summary.get("ltap.lsn")
            or "anchor" not in data
            or "pending" not in data
            or not isinstance(data.get("files"), dict)
        ):
            raise ValueError("incompatible state")
        _validate(data["lsn"], data["anchor"], data["pending"])
        live = _live_files(table)
        files = {}
        for group, file in data["files"].items():
            if (
                not _decimal(group)
                or not _uint(int(group), 32)
                or not isinstance(file, str)
                or not file.startswith(f"{table.location()}/data/{group}-")
                or file not in live
            ):
                raise ValueError("invalid page group mapping")
            files[int(group)] = file
        if not files or len(files) != len(live):
            raise ValueError("missing page group mapping")
        sizes = {g: live[path].file_size_in_bytes for g, path in files.items()}
        state = State(
            head.snapshot_id, batch, data["lsn"], data["anchor"], data["pending"], files, sizes
        )
        return table, state, live

    def load(self) -> State | None:
        return self._load()[1]

    def rotate(self, base: State, new_epoch: str) -> State:
        """Fence stale work with a new main snapshot at the same source cut."""
        return self.publish(
            base, base.lsn, base.pending, {}, anchor=base.anchor, _handoff=new_epoch
        )

    def publish(
        self,
        base: State | None,
        lsn: int,
        pending: Pending,
        groups: Groups,
        *,
        anchor: int,
        before_upload: Callable[[], None] | None = None,
        after_upload: Callable[[], None] | None = None,
        after_commit: Callable[[], None] | None = None,
        _handoff: str | None = None,
    ) -> State:
        """Publish a delta relative to exactly base. Never rebase after a race."""
        _validate(lsn, anchor, pending)
        table, current, live = self._load()
        if current != base:
            raise ValueError("stale base")
        epoch = self.epoch
        if _handoff is not None:
            if (
                not base
                or not re.fullmatch("[A-Za-z0-9_-]+", _handoff)
                or epoch_id(_handoff) in _history(table)
                or (lsn, anchor, pending) != (base.lsn, base.anchor, base.pending)
                or groups
            ):
                raise ValueError("invalid writer handoff")
            epoch = _handoff
        elif base and (lsn <= base.lsn or anchor < base.anchor):
            raise ValueError("source progress regressed")

        batch = uuid4().hex
        if before_upload:
            before_upload()
        files = base.files.copy() if base else {}
        added = []
        removed = []
        if not groups and base:
            # Even pending-only progress must change main for the next CAS.
            group = min(files)
            path = f"{table.location()}/data/{group}-{batch}.parquet"
            with (
                table.io.new_input(files[group]).open() as source,
                table.io.new_output(path).create() as dest,
            ):
                dest.write(source.read())
            removed.append(live[files[group]])
            files[group] = path
            added.append(parquet_file_to_data_file(table.io, table.metadata, path))
        else:
            schema = SCHEMA.as_arrow()
            for group, rows in (groups or {0: []}).items():
                if not _uint(group, 32):
                    raise ValueError("invalid page group")
                if group in files:
                    removed.append(live[files[group]])
                path = f"{table.location()}/data/{group}-{batch}.parquet"
                with (
                    table.io.new_output(path).create() as stream,
                    pq.ParquetWriter(stream, schema) as writer,
                ):
                    for start in range(0, len(rows), self.batch_rows):
                        ids, values = zip(*rows[start : start + self.batch_rows], strict=True)
                        writer.write_batch(
                            pa.RecordBatch.from_pydict({"id": ids, "value": values}, schema=schema)
                        )
                files[group] = path
                added.append(parquet_file_to_data_file(table.io, table.metadata, path))

        state_path = f"{table.location()}/ltap/{batch}.json"
        state_data = {
            "format": 1,
            "destination": str(self.table_uuid),
            "source": self.source,
            "epoch": epoch_id(epoch),
            "parent": base.snapshot_id if base else None,
            "batch": batch,
            "lsn": lsn,
            "anchor": anchor,
            "pending": pending,
            "files": files,
        }
        raw = json.dumps(state_data, sort_keys=True).encode()
        with table.io.new_output(state_path).create() as output:
            output.write(raw)
        summary = {
            "ltap.batch": batch,
            "ltap.epoch": epoch_id(epoch),
            "ltap.lsn": str(lsn),
            "ltap.state": state_path,
            "ltap.sha256": hashlib.sha256(raw).hexdigest(),
        }
        # Each in-flight commit retains its original authorization even if
        # another Publisher rotates the epoch while the objects are staged.
        properties = {**self.catalog.properties, f"header.{WRITER_HEADER}": self.epoch}
        with closing(RestCatalog(self.catalog.name, **properties)) as writer:
            table.catalog = writer
            with table.transaction() as tx:
                with tx.update_snapshot(snapshot_properties=summary).overwrite() as replacement:
                    for file in removed:
                        replacement.delete_data_file(file)
                    for file in added:
                        replacement.append_data_file(file)
                if after_upload:
                    after_upload()
        if after_commit:
            after_commit()
        result = replace(self, epoch=epoch).load()
        if result is None or result.batch != batch:
            raise ValueError("unconfirmed publication")
        return result
