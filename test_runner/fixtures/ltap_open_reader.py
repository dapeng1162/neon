"""Standalone DuckDB client using the REST table URL and mock S3 settings."""

from __future__ import annotations

from contextlib import contextmanager
from importlib.metadata import distribution
from multiprocessing import get_context
from typing import TYPE_CHECKING

import requests

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Mapping
    from multiprocessing.connection import Connection

    from fixtures.ltap import Rows


def _quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _run(channel: Connection, table_url: str, storage: Mapping[str, str]) -> None:
    import duckdb

    with duckdb.connect(config={"threads": 2}) as db:
        for name in ("httpfs", "avro", "iceberg"):
            files = distribution(f"duckdb-extension-{name}").files or []
            (path,) = [p.locate() for p in files if p.name == f"{name}.duckdb_extension"]
            db.execute(f"LOAD {_quote(str(path))}")

        # The disposable Moto instance is accessed with test credentials only.
        db.execute(f"""CREATE SECRET (TYPE S3,
            KEY_ID {_quote(storage["s3.access-key-id"])},
            SECRET {_quote(storage["s3.secret-access-key"])},
            SESSION_TOKEN {_quote(storage["s3.session-token"])},
            ENDPOINT {_quote(storage["s3.endpoint"].removeprefix("http://"))},
            REGION {_quote(storage["s3.region"])}, USE_SSL false, URL_STYLE 'path')""")

        while command := channel.recv():
            if command in ("open", "fresh"):
                response = requests.get(table_url, timeout=5)
                response.raise_for_status()
                head = response.json()
                metadata = head["metadata"]
                current = metadata["current-snapshot-id"]
                (snapshot,) = [s for s in metadata["snapshots"] if s["snapshot-id"] == current]
                version = int(snapshot["summary"]["ltap.version"])
                # Resolve the immutable metadata file once per read transaction.
                db.execute("BEGIN")
                db.execute(
                    "CREATE OR REPLACE TEMP VIEW items AS SELECT * FROM "
                    f"iceberg_scan({_quote(head['metadata-location'])})"
                )
            rows = db.execute("SELECT * FROM items ORDER BY id").fetchall()
            if command == "fresh":
                db.execute("COMMIT")
            else:
                # Both sides must see the pinned snapshot, even after a new publication.
                joined = db.execute(
                    "SELECT a.*, b.* FROM items a JOIN items b USING(id) ORDER BY a.id"
                ).fetchall()
                assert joined == [row + row for row in rows]
                if command == "close":
                    db.execute("COMMIT")
            channel.send((version, rows))


@contextmanager
def external_reader(
    table_url: str, storage: Mapping[str, str]
) -> Iterator[Callable[[str], tuple[int, Rows]]]:
    """Start a clean interpreter, with bounded IPC and teardown on errors."""
    ctx = get_context("spawn")
    parent, child = ctx.Pipe()
    proc = ctx.Process(target=_run, args=(child, table_url, storage))
    proc.start()
    child.close()

    def read(command: str) -> tuple[int, Rows]:
        assert command in ("open", "close", "fresh")
        try:
            parent.send(command)
            if not parent.poll(15):
                raise TimeoutError(f"DuckDB reader blocked during {command}")
            version, rows = parent.recv()
        except (EOFError, BrokenPipeError, ConnectionResetError) as exc:
            proc.join(5)
            raise RuntimeError(
                f"DuckDB reader failed during {command} (exitcode={proc.exitcode})"
            ) from exc
        return version, rows

    try:
        yield read
        parent.send(None)
        proc.join(5)
        assert proc.exitcode == 0
    finally:
        parent.close()
        if proc.is_alive():
            proc.kill()
            proc.join()
        proc.close()
