"""Loopback Iceberg REST fixture using Apache PyIceberg's SQL catalog."""

from __future__ import annotations

import json
from contextlib import contextmanager
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread
from typing import TYPE_CHECKING

from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.table import CommitTableRequest

from fixtures.ltap_open import NAME, SCHEMA

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from fixtures.remote_storage import MockS3Server

PATH = f"/v1/namespaces/{NAME[0]}/tables/{NAME[1]}"


@dataclass
class Catalog:
    client: RestCatalog
    table_url: str
    storage: dict[str, str] = field(repr=False)
    posts: list[list[dict[str, str | int | None]]] = field(default_factory=list)
    lose_response: bool = False


@contextmanager
def test_catalog(directory: Path, s3: MockS3Server, bucket: str) -> Iterator[Catalog]:
    storage = {
        "s3.endpoint": s3.endpoint(),
        "s3.access-key-id": s3.access_key(),
        "s3.secret-access-key": s3.secret_key(),
        "s3.session-token": s3.session_token(),
        "s3.region": s3.region(),
    }
    backend = SqlCatalog(
        "test", uri=f"sqlite:///{directory}/catalog.db", warehouse=f"s3://{bucket}", **storage
    )
    backend.create_namespace(NAME[0])
    backend.create_table(
        NAME, SCHEMA, properties={"format-version": "2", "commit.retry.num-retries": "0"}
    )

    class Requests(BaseHTTPRequestHandler):
        def respond(self, payload: str, status: int = 200) -> None:
            body = payload.encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            if self.path == "/v1/config":
                self.respond('{"defaults": {}, "overrides": {}}')
            elif self.path == PATH:
                table = backend.load_table(NAME)
                self.respond(
                    json.dumps(
                        {
                            "metadata": table.metadata.model_dump(mode="json"),
                            "metadata-location": table.metadata_location,
                        }
                    )
                )
            else:
                self.send_error(404)

        def do_POST(self) -> None:
            if self.path != PATH:
                self.send_error(404)
                return
            body = self.rfile.read(int(self.headers["Content-Length"]))
            commit = CommitTableRequest.model_validate_json(body)
            # Preserve the on-wire requirements, before any defaults added by parsing.
            state.posts.append(json.loads(body)["requirements"])
            try:
                result = backend.commit_table(
                    backend.load_table(NAME), commit.requirements, commit.updates
                )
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
