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

    from duckdb import DuckDBPyConnection

    from fixtures.ltap import Rows
    from fixtures.ltap_open_catalog import Catalog


def _quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _native_snapshot(db: DuckDBPyConnection, previous: int | None) -> int:
    # HTTP telemetry comes from this connection only, and is cleared before
    # BEGIN. Never infer the version from a later request for the catalog head.
    result = db.execute("""
        SELECT regexp_extract(message, 'X-Observed-Snapshot=([0-9]+)', 1),
               regexp_extract(message, '/metadata/snap-([0-9]+)-', 1)
        FROM duckdb_logs WHERE type = 'HTTP'
    """).fetchall()
    heads = {int(head) for head, _ in result if head}
    manifests = {int(manifest) for _, manifest in result if manifest}
    # Two LoadTable calls can straddle a commit. Confirm the manifest list
    # actually opened. A cache hit can repeat a known version, never advance it.
    if len(manifests) == 1 and manifests <= heads:
        return manifests.pop()
    if not manifests and previous is not None and heads == {previous}:
        return previous
    raise ValueError(f"ambiguous Iceberg read: {heads=}, {manifests=}")


def _native(channel: Connection, db: DuckDBPyConnection, endpoint: str, bags: bool) -> None:
    db.execute(f"""ATTACH 'test' AS lake (TYPE iceberg, ENDPOINT {_quote(endpoint)},
        AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none')""")
    db.execute("CALL enable_logging('HTTP')")
    previous = None
    while command := channel.recv():
        if command in ("fresh", "open"):
            db.execute("CALL truncate_duckdb_logs()")
            db.execute("BEGIN")
        order = "ALL" if bags else "id"
        rows = db.execute(f"SELECT * FROM lake.ltap.items ORDER BY {order}").fetchall()
        if bags and command != "fresh":
            # A keyless self-join can be quadratic. Limit each input independently
            # while retaining all matches, including pairs of identical rows.
            joined = db.execute("""
                SELECT a.*, b.* FROM (SELECT * FROM lake.ltap.items ORDER BY ALL LIMIT 16) a
                JOIN (SELECT * FROM lake.ltap.items ORDER BY ALL LIMIT 16) b USING(id)
                ORDER BY ALL
            """).fetchall()
            assert joined == sorted(a + b for a in rows[:16] for b in rows[:16] if a[0] == b[0])
        elif command != "fresh":
            joined = db.execute("""
                SELECT a.*, b.* FROM lake.ltap.items a
                JOIN lake.ltap.items b USING(id) ORDER BY a.id
            """).fetchall()
            assert joined == [row + row for row in rows]
        if command != "open":
            db.execute("COMMIT")
        previous = _native_snapshot(db, previous)
        channel.send((previous, rows))


def _run(
    channel: Connection, table_url: str, storage: Mapping[str, str], native: bool, bags: bool
) -> None:
    import duckdb

    with duckdb.connect(config={"threads": 2}) as db:
        for name in ("httpfs", "avro", "iceberg"):
            files = distribution(f"duckdb-extension-{name}").files or []
            (path,) = [p.locate() for p in files if p.name == f"{name}.duckdb_extension"]
            db.execute(f"LOAD {_quote(str(path))}")

        # Only use the disposable loopback service and its test credentials.
        db.execute(f"""CREATE SECRET (TYPE S3,
            KEY_ID {_quote(storage["s3.access-key-id"])},
            SECRET {_quote(storage["s3.secret-access-key"])},
            SESSION_TOKEN {_quote(storage["s3.session-token"])},
            ENDPOINT {_quote(storage["s3.endpoint"].removeprefix("http://"))},
            REGION {_quote(storage["s3.region"])}, USE_SSL false, URL_STYLE 'path')""")

        if native:
            _native(channel, db, table_url.split("/v1/", 1)[0], bags)
            return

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
    table_url: str, storage: Mapping[str, str], *, native: bool = False, bags: bool = False
) -> Iterator[Callable[[str], tuple[int, Rows]]]:
    """Start a clean interpreter, with bounded IPC and teardown on errors."""
    ctx = get_context("spawn")
    parent, child = ctx.Pipe()
    proc = ctx.Process(target=_run, args=(child, table_url, storage, native, bags))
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


@contextmanager
def native_reader(
    catalog: Catalog, *, bags: bool = False
) -> Iterator[Callable[[str], tuple[int, Rows]]]:
    """Use DuckDB's REST catalog in an isolated process and report snapshot IDs."""
    with external_reader(catalog.table_url, catalog.storage, native=True, bags=bags) as read:
        yield read
