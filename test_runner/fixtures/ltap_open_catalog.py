"""Loopback Iceberg REST fixture using Apache PyIceberg's SQL catalog."""

from __future__ import annotations

import hashlib
import json
from contextlib import contextmanager
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.table import CommitTableRequest
from pyiceberg.table.update import (
    AddSnapshotUpdate,
    AssertRefSnapshotId,
    AssertTableUUID,
    SetSnapshotRefUpdate,
)

from fixtures.ltap_open import NAME, SCHEMA

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from pyiceberg.schema import Schema
    from pyiceberg.table import Table

    from fixtures.remote_storage import MockS3Server

PATH = f"/v1/namespaces/{NAME[0]}/tables/{NAME[1]}"
WRITER_HEADER = "X-LTAP-Writer"


def epoch_id(token: str) -> str:
    """Only persist the identifier. The current writer retains its token."""
    return hashlib.sha256(token.encode()).hexdigest()


def _authorize(table: Table, commit: CommitTableRequest, token: str | None) -> None:
    head = table.current_snapshot()
    active = head.summary.get("ltap.epoch") if head and head.summary else None
    additions = [u.snapshot for u in commit.updates if isinstance(u, AddSnapshotUpdate)]
    if (
        not active
        and token is None
        and not any(s.summary and s.summary.get("ltap.epoch") for s in additions)
    ):
        # Ordinary Iceberg tables, including the independent full-copy control.
        return
    if not token or (head and active != epoch_id(token)):
        raise CommitFailedException("fenced writer")
    if (
        len(commit.updates) != 2
        or not isinstance(commit.updates[0], AddSnapshotUpdate)
        or not isinstance(commit.updates[1], SetSnapshotRefUpdate)
        or commit.updates[1].ref_name != "main"
        or commit.updates[1].snapshot_id != additions[0].snapshot_id
        or not any(isinstance(r, AssertTableUUID) for r in commit.requirements)
        or not any(
            isinstance(r, AssertRefSnapshotId) and r.ref == "main" for r in commit.requirements
        )
    ):
        raise CommitFailedException("missing atomic LTAP replacement")
    snapshot = additions[0]
    epoch = snapshot.summary.get("ltap.epoch") if snapshot.summary else None
    if not epoch or (head is None and epoch != epoch_id(token)):
        raise CommitFailedException("invalid writer epoch")
    if head and epoch != active:
        if (
            not head.summary
            or not snapshot.summary
            or head.summary.get("ltap.lsn") != snapshot.summary.get("ltap.lsn")
            or any(s.summary and s.summary.get("ltap.epoch") == epoch for s in table.snapshots())
        ):
            raise CommitFailedException("invalid writer handoff")


@dataclass
class Catalog:
    client: RestCatalog
    table_url: str
    storage: dict[str, str] = field(repr=False)
    posts: list[list[dict[str, str | int | None]]] = field(default_factory=list)
    lose_response: bool = False
    unavailable: bool = False


@contextmanager
def test_catalog(
    directory: Path, s3: MockS3Server, bucket: str, *, reopen: bool = False, schema: Schema = SCHEMA
) -> Iterator[Catalog]:
    storage = {
        "s3.endpoint": s3.endpoint(),
        "s3.access-key-id": s3.access_key(),
        "s3.secret-access-key": s3.secret_key(),
        "s3.session-token": s3.session_token(),
        "s3.region": s3.region(),
    }
    with catalog_service(directory, storage, bucket, reopen=reopen, schema=schema) as catalog:
        yield catalog


@contextmanager
def catalog_service(
    directory: Path, storage: dict[str, str], bucket: str, *, reopen: bool, schema: Schema = SCHEMA
) -> Iterator[Catalog]:
    backend = SqlCatalog(
        "test", uri=f"sqlite:///{directory}/catalog.db", warehouse=f"s3://{bucket}", **storage
    )
    if reopen:
        # Restart with the existing SQLite pointer. Creating a missing table
        # would silently lose the CAS history and writer fence.
        backend.load_table(NAME)
    else:
        backend.create_namespace(NAME[0])
        backend.create_table(
            NAME, schema, properties={"format-version": "2", "commit.retry.num-retries": "0"}
        )

    class Requests(BaseHTTPRequestHandler):
        def outage(self) -> bool:
            if not state.unavailable:
                return False
            error = {"type": "ServiceUnavailableException", "message": "offline", "code": 503}
            self.respond(json.dumps({"error": error}), 503)
            return True

        def respond(self, payload: str, status: int = 200, snapshot_id: int | None = None) -> None:
            body = payload.encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            # Observation only. A native reader may load a table more than once
            # per transaction. Record the response it actually received.
            if snapshot_id is not None:
                self.send_header("X-Observed-Snapshot", str(snapshot_id))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            path = urlsplit(self.path).path
            if path == "/v1/config":
                self.respond('{"defaults": {}, "overrides": {}}')
            elif path == f"/v1/namespaces/{NAME[0]}":
                self.respond(json.dumps({"namespace": [NAME[0]], "properties": {}}))
            elif path == PATH:
                if self.outage():
                    return
                table = backend.load_table(NAME)
                self.respond(
                    json.dumps(
                        {
                            "metadata": table.metadata.model_dump(mode="json"),
                            "metadata-location": table.metadata_location,
                        }
                    ),
                    snapshot_id=table.metadata.current_snapshot_id,
                )
            else:
                self.send_error(404)

        def do_POST(self) -> None:
            if self.outage():
                return
            if self.path != PATH:
                self.send_error(404)
                return
            body = self.rfile.read(int(self.headers["Content-Length"]))
            commit = CommitTableRequest.model_validate_json(body)
            # Preserve the on-wire requirements, before any defaults added by parsing.
            state.posts.append(json.loads(body)["requirements"])
            try:
                # HTTPServer serializes authorization and CAS, including handoff.
                table = backend.load_table(NAME)
                _authorize(table, commit, self.headers.get(WRITER_HEADER))
                result = backend.commit_table(table, commit.requirements, commit.updates)
            except CommitFailedException as exc:
                error = {"type": "CommitFailedException", "message": str(exc), "code": 409}
                self.respond(json.dumps({"error": error}), 409)
                return
            if state.lose_response:
                state.lose_response = False
                self.close_connection = True
                return
            self.respond(result.model_dump_json())

    with HTTPServer(("127.0.0.1", 0), Requests) as server:
        worker = Thread(target=server.serve_forever)
        worker.start()
        try:
            url = f"http://127.0.0.1:{server.server_port}"
            state = Catalog(RestCatalog("test", uri=url, **storage), url + PATH, storage)
            yield state
        finally:
            server.shutdown()
            worker.join()
            backend.engine.dispose()
