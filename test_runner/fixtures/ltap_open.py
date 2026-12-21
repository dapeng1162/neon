"""Full-snapshot publisher for the fixed LTAP prototype table."""

from __future__ import annotations

import json
import re
from contextlib import closing, contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING
from uuid import uuid4

import psycopg2
import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.io.pyarrow import parquet_file_to_data_file
from pyiceberg.manifest import DataFileContent
from pyiceberg.schema import Schema
from pyiceberg.types import IntegerType, NestedField, StringType

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from uuid import UUID

    from psycopg2.extensions import connection
    from pyiceberg.catalog.rest import RestCatalog

NAME = ("ltap", "items")
SCHEMA = Schema(
    NestedField(1, "id", IntegerType(), required=True),
    NestedField(2, "value", StringType(), required=True),
)
BATCH_SIZE = 128


@contextmanager
def source_snapshot(dsn: str) -> Iterator[tuple[connection, str, int]]:
    with closing(psycopg2.connect(dsn, connect_timeout=5)) as conn:
        conn.set_session(isolation_level="REPEATABLE READ", readonly=True)
        with conn.cursor() as cur:
            cur.execute("SET LOCAL statement_timeout = '10s'")
            cur.execute("LOCK public.items, public.item_progress IN ACCESS SHARE MODE")
            cur.execute(
                """
                SELECT current_setting('neon.tenant_id'), current_setting('neon.timeline_id'),
                       (SELECT oid FROM pg_database WHERE datname = current_database()),
                       c.oid, c.relfilenode, p.tableoid, p.version
                FROM pg_class c CROSS JOIN public.item_progress p
                WHERE c.oid = 'public.items'::regclass AND c.relkind = 'r'
                  AND NOT (c.relrowsecurity OR c.relhassubclass OR c.relispartition)
                  AND c.relpersistence = 'p' AND NOT pg_is_in_recovery()
                  AND EXISTS (SELECT FROM pg_constraint
                              WHERE conrelid = c.oid AND contype = 'p' AND conkey = '{1}')
                """
            )
            (state,) = cur.fetchall()
            cur.execute(
                """
                SELECT attnum, attname, format_type(atttypid, atttypmod), attnotnull
                FROM pg_attribute WHERE attrelid = 'public.items'::regclass
                AND attnum > 0 AND NOT attisdropped ORDER BY attnum
                """
            )
            if cur.fetchall() != [(1, "id", "integer", True), (2, "value", "text", True)]:
                raise ValueError("source schema changed")
            if not isinstance(state[-1], int) or state[-1] < 0:
                raise ValueError("invalid progress")
            yield conn, json.dumps(state[:-1]), state[-1]


@dataclass(frozen=True)
class Publisher:
    """Retry by calling publish again, always from a newly loaded catalog head."""

    dsn: str
    catalog: RestCatalog
    table_uuid: UUID
    source: str

    def publish(
        self,
        *,
        after_first_batch: Callable[[], None] | None = None,
        after_upload: Callable[[], None] | None = None,
    ) -> int:
        # Loading the head *after* export could allow stale data to replace a newer commit.
        table = self.catalog.load_table(NAME)
        if (
            table.metadata.table_uuid != self.table_uuid
            or table.metadata.format_version != 2
            or table.schema() != SCHEMA
            or table.spec().fields
            or table.properties.get("commit.retry.num-retries") != "0"
        ):
            raise ValueError("incompatible destination")

        head = table.current_snapshot()
        with source_snapshot(self.dsn) as (conn, source, version):
            if source != self.source:
                raise ValueError("source identity changed")
            if head:
                if not head.summary or head.summary.get("ltap.source") != source:
                    raise ValueError("unknown destination history")
                progress = head.summary.get("ltap.version")
                # Accept only the decimal representation written by this publisher.
                if not isinstance(progress, str) or not re.fullmatch(r"0|[1-9][0-9]*", progress):
                    raise ValueError("unknown destination history")
                published = int(progress)
                if version < published:
                    raise ValueError("source progress regressed")
                if version == published:
                    return version

            path = f"{table.location()}/data/{uuid4()}.parquet"
            schema = SCHEMA.as_arrow()
            with (
                conn.cursor(name="ltap_export") as rows,
                table.io.new_output(path).create() as stream,
                pq.ParquetWriter(stream, schema) as writer,
            ):
                rows.execute("SELECT id, value FROM public.items ORDER BY id")
                count = size = 0
                while batch := rows.fetchmany(BATCH_SIZE):
                    count += len(batch)
                    size += sum(4 + len(value.encode()) for _, value in batch)
                    if count > 10_000 or size > 10 * 1024**2:
                        raise ValueError("table outside prototype limits")
                    ids, values = zip(*batch, strict=True)
                    writer.write_batch(
                        pa.RecordBatch.from_pydict({"id": ids, "value": values}, schema=schema)
                    )
                    if count == len(batch) and after_first_batch:
                        after_first_batch()

        if after_upload:
            after_upload()
        data = parquet_file_to_data_file(table.io, table.metadata, path)
        summary = {"ltap.source": source, "ltap.version": str(version)}
        # Table.overwrite can create a separate delete snapshot. Produce a single
        # snapshot carrying both the replacement and its source progress instead.
        with (
            table.transaction() as tx,
            tx.update_snapshot(snapshot_properties=summary).overwrite() as replacement,
        ):
            if head:
                # Scan planning prunes zero-row files. They are still live and
                # must be replaced on the next write after an empty snapshot.
                for manifest in head.manifests(table.io):
                    for entry in manifest.fetch_manifest_entry(table.io, discard_deleted=True):
                        if entry.data_file.content != DataFileContent.DATA:
                            raise ValueError("unexpected delete file")
                        replacement.delete_data_file(entry.data_file)
            replacement.append_data_file(data)
        return version
