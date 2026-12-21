"""Create real Iceberg V2 delete files for native reader controls only."""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.manifest import (
    DataFile,
    DataFileContent,
    FileFormat,
    ManifestContent,
    ManifestEntry,
    ManifestEntryStatus,
    ManifestWriterV2,
    manifest_entry_schema_with_data_file,
    write_manifest_list,
)
from pyiceberg.schema import Schema
from pyiceberg.table.refs import SnapshotRefType
from pyiceberg.table.snapshots import Operation, Snapshot, Summary
from pyiceberg.table.update import (
    AddSnapshotUpdate,
    AssertRefSnapshotId,
    AssertTableUUID,
    SetSnapshotRefUpdate,
)
from pyiceberg.typedef import Record
from pyiceberg.types import IntegerType, ListType, LongType, NestedField, StringType, StructType

from fixtures.ltap_open import NAME

if TYPE_CHECKING:
    from pyiceberg.catalog.rest import RestCatalog
    from pyiceberg.typedef import TableVersion

    _DeleteWriter = ManifestWriterV2
else:
    # PyIceberg's data writer fixes both manifest content fields to DATA.
    class _DeleteWriter(ManifestWriterV2):
        def content(self) -> ManifestContent:
            return ManifestContent.DELETES

        @property
        def _meta(self) -> dict[str, str]:
            return {**super()._meta, "content": "deletes"}

        def _with_partition(self, format_version: TableVersion) -> Schema:
            # Field 135 is list<int> in the V2 specification. PyIceberg 0.12.0
            # models it as list<long>, which DuckDB cannot read when populated.
            file = super()._with_partition(format_version).find_type("data_file")
            assert isinstance(file, StructType)
            ids = NestedField(135, "equality_ids", ListType(136, IntegerType()), required=False)
            fields = StructType(*(ids if f.field_id == 135 else f for f in file.fields))
            return manifest_entry_schema_with_data_file(format_version, fields)


def delete_row(catalog: RestCatalog, *, path: str, position: int, key: int | None) -> int:
    """Publish one position delete, or an equality delete if key is supplied."""
    table = catalog.load_table(NAME)
    head = table.current_snapshot()
    assert head is not None
    snapshot_id = table.metadata.new_snapshot_id()
    sequence = table.metadata.next_sequence_number()
    location = table.location()
    name = uuid4().hex
    delete_path = f"{location}/data/{name}.parquet"
    if key is None:
        schema = Schema(
            NestedField(2147483546, "file_path", StringType(), required=True),
            NestedField(2147483545, "pos", LongType(), required=True),
        )
        rows = [{"file_path": path, "pos": position}]
        content = DataFileContent.POSITION_DELETES
    else:
        schema = Schema(NestedField(1, "id", IntegerType(), required=True))
        rows = [{"id": key}]
        content = DataFileContent.EQUALITY_DELETES
    with table.io.new_output(delete_path).create() as stream:
        pq.write_table(pa.Table.from_pylist(rows, schema=schema.as_arrow()), stream)
    file = DataFile.from_args(
        content=content,
        file_path=delete_path,
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=1,
        file_size_in_bytes=len(table.io.new_input(delete_path)),
        equality_ids=[1] if key is not None else None,
    )
    manifest = table.io.new_output(f"{location}/metadata/{name}-m0.avro")
    with _DeleteWriter(table.spec(), table.schema(), manifest, snapshot_id, "null") as writer:
        writer.add(
            ManifestEntry.from_args(
                status=ManifestEntryStatus.ADDED, snapshot_id=snapshot_id, data_file=file
            )
        )
    manifest_list = f"{location}/metadata/snap-{snapshot_id}-0-{name}.avro"
    with write_manifest_list(
        2, table.io.new_output(manifest_list), snapshot_id, head.snapshot_id, sequence, "null"
    ) as listing:
        listing.add_manifests([writer.to_manifest_file(), *head.manifests(table.io)])
    snapshot = Snapshot.model_validate(
        {
            "snapshot-id": snapshot_id,
            "parent-snapshot-id": head.snapshot_id,
            "manifest-list": manifest_list,
            "sequence-number": sequence,
            "summary": Summary(operation=Operation.DELETE),
            "schema-id": table.metadata.current_schema_id,
        }
    )
    catalog.commit_table(
        table,
        requirements=(
            AssertTableUUID(uuid=table.metadata.table_uuid),
            AssertRefSnapshotId.model_validate({"ref": "main", "snapshot-id": head.snapshot_id}),
        ),
        updates=(
            AddSnapshotUpdate(snapshot=snapshot),
            SetSnapshotRefUpdate.model_validate(
                {"snapshot-id": snapshot_id, "ref-name": "main", "type": SnapshotRefType.BRANCH}
            ),
        ),
    )
    return int(snapshot_id)
