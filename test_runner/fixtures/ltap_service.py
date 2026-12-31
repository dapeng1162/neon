"""Resident Direct publisher with a private PG catalog and immutable S3 objects."""

from __future__ import annotations

import hashlib
import json
import os
import re
from collections import Counter
from contextlib import ExitStack, closing, contextmanager, nullcontext
from dataclasses import dataclass, field, fields, replace
from multiprocessing import get_context
from threading import Lock
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast
from uuid import uuid4

import boto3
import psycopg2
import requests
from botocore.config import Config
from psycopg2.extensions import TRANSACTION_STATUS_IDLE, parse_dsn

from fixtures.log_helper import log
from fixtures.ltap_direct import Direct, Image, seed
from fixtures.ltap_objects import BUCKET, objects
from fixtures.neon_fixtures import PgProtocol
from fixtures.pageserver.http import PageserverHttpClient
from fixtures.safekeeper.http import SafekeeperHttpClient
from fixtures.utils import wait_until

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from multiprocessing.connection import Connection
    from pathlib import Path

    from mypy_boto3_s3 import S3Client
    from psycopg2.extensions import connection, cursor

    from fixtures.common_types import TenantId, TenantShardId
    from fixtures.neon_fixtures import Endpoint, NeonEnv, NeonEnvBuilder, VanillaPostgres
    from fixtures.port_distributor import PortDistributor

MAX_BYTES = 64 << 20
MAX_MANIFEST = 1 << 20
MAX_REPLY = 64 << 10
# One private catalog database per registration. Readers never take this lock.
UPLOAD_LOCK = 331106


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@dataclass
class Store:
    """One dedicated PG database and S3 prefix per registration."""

    dsn: str
    endpoint: str
    source: str
    calls: Counter[str] = field(default_factory=Counter)
    _conn: connection | None = field(default=None, repr=False, compare=False)
    _s3: S3Client | None = field(default=None, repr=False, compare=False)

    @property
    def prefix(self) -> str:
        return f"physical/v2/{digest(self.source.encode())}/"

    def client(self, *, read_timeout: int = 5) -> S3Client:
        client = boto3.client(
            "s3",
            endpoint_url=self.endpoint,
            region_name="us-east-1",
            aws_access_key_id="test",
            aws_secret_access_key="test",
            config=Config(
                connect_timeout=2,
                read_timeout=read_timeout,
                retries={"max_attempts": 0},
            ),
        )

        def sent(request: Any, **kwargs: Any) -> None:
            self.calls[request.method] += 1

        client.meta.events.register("before-send.s3", sent)
        return client

    @contextmanager
    def _client(self) -> Iterator[S3Client]:
        scope = closing(self.client()) if self._s3 is None else nullcontext(self._s3)
        with scope as client:
            yield client

    def _connect(self) -> connection:
        db = psycopg2.connect(self.dsn, connect_timeout=5)
        self.calls["CONNECT"] += 1
        return db

    @contextmanager
    def _session(self) -> Iterator[Store]:
        # The copy shares the counters, never the lifetime of the caller's Store.
        with closing(self._connect()) as db:
            yield replace(self, _conn=db)

    @contextmanager
    def _db(self) -> Iterator[cursor]:
        scope = closing(self._connect()) if self._conn is None else nullcontext(self._conn)
        with scope as db, db, db.cursor() as cur:
            cur.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            cur.execute("SET LOCAL lock_timeout='10s'; SET LOCAL synchronous_commit=on")
            yield cur

    def initialize(self) -> None:
        with self._db() as cur:
            cur.execute(
                """
                CREATE TABLE ltap_state(id int PRIMARY KEY CHECK(id=1), version int NOT NULL,
                  source text NOT NULL, epoch bigint NOT NULL, head bigint NOT NULL);
                CREATE TABLE ltap_images(cut bigint PRIMARY KEY, body text NOT NULL
                    CHECK(octet_length(body)<=1048576), sha text NOT NULL);
                CREATE TABLE ltap_pins(token text PRIMARY KEY, cut bigint NOT NULL REFERENCES ltap_images,
                    expiry timestamptz NOT NULL);
                INSERT INTO ltap_state VALUES (1,2,%s,0,0)
            """,
                (self.source,),
            )

    def _state(self, cur: cursor) -> tuple[int, int]:
        cur.execute(
            "SELECT epoch,head FROM ltap_state WHERE id=1 AND version=2 AND source=%s FOR UPDATE",
            (self.source,),
        )
        state = cur.fetchone()
        if not state:
            raise ValueError("wrong catalog generation")
        return state[0], state[1]

    @contextmanager
    def _locked(self) -> Iterator[tuple[cursor, int, int]]:
        with self._db() as cur:
            epoch, head = self._state(cur)
            yield cur, epoch, head

    def claim(self) -> int:
        with self._locked() as (cur, epoch, _):
            cur.execute("UPDATE ltap_state SET epoch=epoch+1")
            return epoch + 1

    def _manifest(self, cur: cursor, cut: int) -> tuple[dict[str, Any], dict[str, list[Any]]]:
        cur.execute("SELECT body,sha FROM ltap_images WHERE cut=%s", (cut,))
        row = cur.fetchone()
        if not row:
            raise ValueError("missing or corrupt manifest")
        return self._decode_manifest(cut, row[0], row[1])

    def _decode_manifest(
        self, cut: int, body: str | None, sha: str | None
    ) -> tuple[dict[str, Any], dict[str, list[Any]]]:
        if body is None or digest(body.encode()) != sha:
            raise ValueError("missing or corrupt manifest")
        values, refs = json.loads(body)
        if values["source"] != self.source or values["cut"] != cut:
            raise ValueError("wrong manifest identity")
        if any(not key.startswith(self.prefix) or size < 0 for key, size, _ in refs.values()):
            raise ValueError("invalid object reference")
        return values, refs

    def publish(
        self,
        image: Image,
        epoch: int,
        validate: Callable[[Image], None],
        *,
        worker: Direct | None = None,
        handoff: str | None = None,
    ) -> None:
        if image.source != self.source or image.cut <= image.parent:
            raise ValueError("wrong image")
        values = {f.name: getattr(image, f.name) for f in fields(image) if f.name != "groups"}
        if sum(map(len, image.groups.values())) > MAX_BYTES:
            raise MemoryError("image too large")

        def check_parent(active: int, head: int) -> None:
            if epoch != active or not epoch:
                raise ValueError("fenced writer")
            if head not in (image.cut, image.parent):
                raise ValueError("stale parent")

        # GC must wait for these UUIDs to commit or become orphans. Only
        # the final CAS needs the state row and the publisher's source locks.
        with ExitStack() as guard, self._db() as cur:
            cur.execute("SELECT pg_advisory_xact_lock_shared(%s)", (UPLOAD_LOCK,))
            # One snapshot prevents concurrent logical GC from removing
            # the selected parent between lookup and reference decoding.
            cur.execute(
                """SELECT epoch,head,body,sha FROM ltap_state
                   LEFT JOIN ltap_images ON cut=head
                   WHERE id=1 AND version=2 AND source=%s""",
                (self.source,),
            )
            row = cur.fetchone()
            if not row:
                raise ValueError("wrong catalog generation")
            active, head, parent_body, parent_sha = row
            check_parent(active, head)
            body = None
            if head != image.cut:
                parent = self._decode_manifest(head, parent_body, parent_sha)[1] if head else {}
                reusable = {r[2]: r for r in parent.values()}
                refs = {}
                with self._client() as s3:
                    for name, data in image.groups.items():
                        sha = digest(data)
                        if sha not in reusable:
                            key = self.prefix + uuid4().hex
                            s3.put_object(Bucket=BUCKET, Key=key, Body=data)
                            reusable[sha] = [key, len(data), sha]
                        refs[name] = reusable[sha]
                body = json.dumps([values, refs], sort_keys=True)
                if len(body.encode()) > MAX_MANIFEST:
                    raise MemoryError("manifest too large")

            if worker is not None:
                guard.enter_context(worker._locked())
            active, head = self._state(cur)
            check_parent(active, head)
            if head == image.cut:
                old, current = self._manifest(cur, head)
                if old != values or {k: digest(v) for k, v in image.groups.items()} != {
                    k: r[2] for k, r in current.items()
                }:
                    raise ValueError("conflicting retry")
            else:
                if body is None:
                    raise ValueError("head moved backwards")
                cur.execute(
                    "INSERT INTO ltap_images VALUES(%s,%s,%s)",
                    (image.cut, body, digest(body.encode())),
                )
                cur.execute("UPDATE ltap_state SET head=%s", (image.cut,))
                validate(image)
            if handoff is not None:
                self._insert_pin(cur, handoff, image.cut)

    @staticmethod
    def _insert_pin(cur: cursor, token: str, cut: int, ttl: float = 30) -> None:
        cur.execute(
            "INSERT INTO ltap_pins VALUES(%s,%s,clock_timestamp()+%s*interval '1 second')",
            (token, cut, ttl),
        )

    @contextmanager
    def _hold(self, token: str) -> Iterator[str]:
        failed = True
        try:
            yield token
            failed = False
        finally:
            try:
                with self._locked() as (cur, _, _):
                    cur.execute("DELETE FROM ltap_pins WHERE token=%s", (token,))
            except Exception:
                if not failed:
                    raise
                log.exception("LTAP pin release failed during cleanup, leaving it for expiry")

    @contextmanager
    def pin(self, cut: int, ttl: float = 30) -> Iterator[str]:
        token = uuid4().hex
        with self._locked() as (cur, _, _):
            self._manifest(cur, cut)
            self._insert_pin(cur, token, cut, ttl)
        with self._hold(token):
            yield token

    @contextmanager
    def pin_head(self) -> Iterator[str | None]:
        token = uuid4().hex
        with self._locked() as (cur, _, cut):
            if cut:
                self._insert_pin(cur, token, cut)
        if not cut:
            yield None
            return
        with self._hold(token):
            yield token

    def _lease(self, token: str, *, manifest: bool) -> tuple[int, str | None, str | None]:
        # A single READ COMMITTED snapshot covers registration, pin and
        # optional manifest. The final check must use a fresh snapshot.
        with self._db() as cur:
            cur.execute(
                """SELECT p.cut,i.body,i.sha FROM ltap_state s
                   LEFT JOIN ltap_pins p ON p.token=%s AND p.expiry>clock_timestamp()
                   LEFT JOIN ltap_images i ON %s AND i.cut=p.cut
                   WHERE s.id=1 AND s.version=2 AND s.source=%s""",
                (token, manifest, self.source),
            )
            row = cur.fetchone()
            if not row:
                raise ValueError("wrong catalog generation")
            if row[0] is None:
                raise ValueError("expired pin")
            return int(row[0]), row[1], row[2]

    def check(self, token: str) -> int:
        return self._lease(token, manifest=False)[0]

    def pin_count(self) -> int:
        with self._locked() as (cur, _, _):
            cur.execute("SELECT count(*) FROM ltap_pins")
            return int(cur.fetchall()[0][0])

    def read(self, token: str, *, max_bytes: int = MAX_BYTES) -> Image:
        cut, manifest, checksum = self._lease(token, manifest=True)
        values, refs = self._decode_manifest(cut, manifest, checksum)
        if sum(r[1] for r in refs.values()) > min(MAX_BYTES, max_bytes):
            raise MemoryError("input image too large")
        groups = {}
        with self._client() as s3:
            for name, (key, size, sha) in refs.items():
                response = s3.get_object(Bucket=BUCKET, Key=key)
                with closing(response["Body"]) as body:
                    if response["ContentLength"] != size:
                        raise ValueError("wrong object size")
                    data = body.read(size + 1)
                if len(data) != size or digest(data) != sha:
                    raise ValueError("corrupt object")
                groups[name] = data
        if self.check(token) != cut:
            raise ValueError("changed pin")
        return Image(**values, groups=groups)

    def head(self) -> Image | None:
        with self.pin_head() as token:
            return self.read(token) if token else None

    def collect(self) -> tuple[int, int]:
        with self._locked() as (cur, _, head):
            cur.execute("DELETE FROM ltap_pins WHERE expiry<=clock_timestamp()")
            cur.execute(
                "DELETE FROM ltap_images WHERE cut<>%s AND cut NOT IN (SELECT cut FROM ltap_pins)",
                (head,),
            )
            removed = cur.rowcount
        with closing(self.client()) as s3:
            with self._db() as cur:
                keys = {
                    o["Key"]
                    for page in s3.get_paginator("list_objects_v2").paginate(
                        Bucket=BUCKET, Prefix=self.prefix
                    )
                    for o in page.get("Contents", [])
                }
                # Keep this connection through LIST. After waiting for uploads,
                # take a fresh READ COMMITTED snapshot in a separate statement.
                cur.execute("SELECT pg_advisory_xact_lock(%s)", (UPLOAD_LOCK,))
                self._state(cur)
                cur.execute("SELECT cut FROM ltap_images")
                live = {
                    r[0] for (cut,) in cur.fetchall() for r in self._manifest(cur, cut)[1].values()
                }
            # Only keys reachable through the current parent can be reused.
            for key in keys - live:
                s3.delete_object(Bucket=BUCKET, Key=key)
            return removed, len(keys - live)


@dataclass
class _Controller:
    api: str
    session: requests.Session
    running = True

    def _query(self, path: str, **kwargs: Any) -> Any:
        response = self.session.request(
            "POST" if kwargs else "GET", self.api + path, timeout=5, **kwargs
        )
        response.raise_for_status()
        return response.json()

    def locate(self, tenant: TenantId) -> Any:
        return self._query(f"/debug/v1/tenant/{tenant}/locate")["shards"]

    def inspect(self, shard: TenantShardId) -> tuple[int, int]:
        node = self._query("/debug/v1/inspect", json={"tenant_shard_id": str(shard)})["attachment"]
        return node[0], node[1]

    def tenant_describe(self, tenant: TenantId) -> Any:
        return self._query(f"/control/v1/tenant/{tenant}")


class _Primary(PgProtocol):
    """Private to the serial publisher. Only idle, fixed-purpose sessions may return."""

    def __init__(self, dsn: str):
        options = parse_dsn(dsn)
        options["application_name"] = f"ltap-publisher-{os.getpid()}"
        super().__init__(**options)
        self.idle: dict[tuple[str, bool], list[connection]] = {}

    @contextmanager
    def cursor(self, autocommit: bool = True, **kwargs: Any) -> Iterator[cursor]:
        # Include the resolved database, login and startup options. Pop before
        # yielding so a nested source lock always uses an independent backend.
        pool = self.idle.setdefault((self.connstr(**kwargs), autocommit), [])
        db = pool.pop() if pool else self.connect(autocommit=autocommit, **kwargs)
        try:
            with db.cursor() as cur:
                yield cur
            if not autocommit:
                db.rollback()
            if db.closed or db.get_transaction_status() != TRANSACTION_STATUS_IDLE:
                raise RuntimeError("source connection did not return to idle")
        except BaseException:
            db.close()
            raise
        pool.append(db)

    def safe_psql_scalar(self, query: str, log_query: bool = True) -> Any:
        with self.cursor() as cur:
            if log_query:
                log.info("Executing query: %s", query)
            cur.execute(query)
            return cur.fetchall()[0][0]

    def close(self) -> None:
        for pool in self.idle.values():
            while pool:
                pool.pop().close()
        self.idle.clear()


@dataclass
class Connections:
    """Only the public test endpoints needed by the standalone worker."""

    dsn: str
    repo_dir: Path
    neon_binpath: Path
    initial_tenant: TenantId
    controller_api: str
    owners: dict[int, tuple[int, int]]
    members: list[tuple[int, int, int]]
    branch: str
    unsharded: bool

    @classmethod
    def capture(cls, worker: Direct) -> Connections:
        env = worker.env
        return cls(
            worker.primary.connstr(),
            env.repo_dir,
            env.neon_binpath,
            env.initial_tenant,
            env.storage_controller.api,
            {p.id: (p.service_port.pg, p.service_port.http) for _, p in worker.shards},
            [(s.id, s.port.pg, s.port.http) for s in env.safekeepers],
            worker.branch,
            worker.unsharded,
        )

    def attach(self, source: str, resources: ExitStack, calls: Counter[str]) -> Direct:
        # Bind only in the child. A failed attach or refresh discards every
        # client and hook without changing the captured addresses.
        def bind(name: str, client: requests.Session) -> requests.Session:
            resources.enter_context(closing(client))

            def received(response: requests.Response, **kwargs: Any) -> None:
                calls[f"{name}-response"] += 1

            client.hooks["response"].append(received)
            calls[f"{name}-open"] += 1
            return client

        def server(node: int, pg: int, client: requests.Session) -> SimpleNamespace:
            return SimpleNamespace(
                id=node,
                service_port=SimpleNamespace(pg=pg),
                port=SimpleNamespace(pg=pg),
                http_client=lambda: client,
            )

        owners = {
            node: server(node, pg, bind(f"PS-{node}", PageserverHttpClient(http, bool)))
            for node, (pg, http) in self.owners.items()
        }
        members = [
            server(node, pg, bind(f"SK-{node}", SafekeeperHttpClient(http)))
            for node, pg, http in self.members
        ]
        controller = _Controller(self.controller_api, bind("controller", requests.Session()))
        primary = resources.enter_context(closing(_Primary(self.dsn)))
        endpoint = cast("Endpoint", primary)
        endpoint.env = cast(
            "NeonEnv",
            SimpleNamespace(
                repo_dir=self.repo_dir,
                neon_binpath=self.neon_binpath,
                initial_tenant=self.initial_tenant,
                storage_controller=controller,
                get_pageserver=owners.__getitem__,
                pageserver=next(iter(owners.values())) if self.unsharded else None,
                safekeepers=members,
            ),
        )
        return Direct(endpoint, self.branch, unsharded=self.unsharded, resume=source)


def _encode_reply(reply: dict[str, Any]) -> bytes:
    data = json.dumps(reply).encode()
    if len(data) > MAX_REPLY:
        return b'{"error":"publisher reply too large","calls":{}}'
    return data


def _decode_reply(data: bytes) -> dict[str, Any]:
    reply = json.loads(data)
    if not isinstance(reply, dict) or not isinstance(reply.get("calls"), dict):
        raise ValueError("invalid publisher reply")
    if any(type(count) is not int or count < 0 for count in reply["calls"].values()):
        raise ValueError("invalid publisher counts")
    if "error" in reply:
        if set(reply) != {"error", "calls"} or not isinstance(reply["error"], str):
            raise ValueError("invalid publisher error")
    elif (
        set(reply) != {"token", "cut", "calls"}
        or type(reply["cut"]) is not int
        or reply["cut"] <= 0
        or not isinstance(reply["token"], str)
        or not re.fullmatch("[0-9a-f]{32}", reply["token"])
    ):
        raise ValueError("invalid publisher result")
    return reply


def _serve(channel: Connection, config: Connections, catalog: Store, epoch: int) -> None:
    with channel, ExitStack() as resources:
        worker = None
        store = catalog
        while True:
            try:
                command = channel.recv_bytes(1)
            except EOFError:
                return
            if command != b"R":
                return
            catalog.calls.clear()
            try:
                if worker is None:
                    worker = config.attach(catalog.source, resources, catalog.calls)
                    s3 = resources.enter_context(closing(catalog.client()))
                    store = replace(catalog, _s3=s3)
                with store._session() as session:
                    image = worker.refresh(session.head(), batch=True)
                    token = uuid4().hex
                    session.publish(image, epoch, worker.check, worker=worker, handoff=token)
                reply = {"cut": image.cut, "token": token, "calls": catalog.calls}
            except Exception as exc:
                # Never retry on another connection inside a failed request.
                worker = None
                store = catalog
                resources.close()
                reply = {"error": str(exc)[:500], "calls": catalog.calls}
            channel.send_bytes(_encode_reply(reply))


class Service:
    """A supervised long-lived publisher. One synchronous request at a time."""

    def __init__(self, worker: Direct, catalog: Store):
        if catalog._conn is not None or catalog._s3 is not None:
            raise ValueError("catalog session cannot cross processes")
        self.worker = worker
        self.catalog = catalog
        worker._pin(0)  # Make the registration marker durable before reconnect.
        self.epoch = catalog.claim()
        ctx = get_context("spawn")
        self.channel, child = ctx.Pipe()
        self.process = ctx.Process(
            target=_serve, args=(child, Connections.capture(worker), catalog, self.epoch)
        )
        self.process.start()
        child.close()
        self._lock = Lock()
        self._closed = False

    def _request(self) -> tuple[int, str]:
        with self._lock:
            try:
                self.channel.send_bytes(b"R")
                if not self.channel.poll(60):
                    raise TimeoutError("publisher timed out")
                reply = _decode_reply(self.channel.recv_bytes(MAX_REPLY))
                self.catalog.calls.update(reply["calls"])
                if "error" not in reply:
                    return reply["cut"], reply["token"]
            except TimeoutError:
                self.close()
                raise
            except (EOFError, OSError, ValueError, RecursionError) as exc:
                self.close()
                raise RuntimeError("publisher channel failed") from exc
            raise ValueError(reply["error"])

    @contextmanager
    def pinned_refresh(self) -> Iterator[tuple[Image, str]]:
        cut, token = self._request()
        with self.catalog._session() as session, session._hold(token):
            image = session.read(token)
            if image.cut != cut:
                raise ValueError("wrong publication cut")
            yield image, token

    def refresh(self) -> Image:
        with self.pinned_refresh() as (image, _):
            return image

    def close(self) -> None:
        if self._closed:
            return
        self.channel.close()
        self.process.join(5)
        if self.process.is_alive():
            self.process.kill()
            self.process.join(5)
        self.process.close()
        self._closed = True


@contextmanager
def service_env(
    builder: NeonEnvBuilder,
    ports: PortDistributor,
    directory: Path,
    pg: VanillaPostgres,
    *,
    count: int = 16,
    unsharded: bool = False,
) -> Iterator[tuple[Endpoint, Service]]:
    builder.num_pageservers = 1 if unsharded else 2
    builder.safekeepers_enable_fsync = True
    env = builder.init_start(
        initial_tenant_shard_count=None if unsharded else 2,
        initial_tenant_shard_stripe_size=None if unsharded else 1,
        initial_tenant_conf={"lsn_lease_length": "5m"},
    )
    primary = env.endpoints.create_start("main", config_lines=["fsync=on", "synchronous_commit=on"])
    seed(primary, count)
    worker = Direct(primary, unsharded=unsharded)
    pg.start()
    path = directory / "objects"
    path.mkdir()
    addresses = {
        name + ext: ports.get_port()
        for name in ("master", "volume", "filer", "s3")
        for ext in (".port", ".port.grpc")
    }
    with objects(path, addresses, True):
        store = Store(pg.connstr(), f"http://127.0.0.1:{addresses['s3.port']}", worker.source)
        # A bucket can be visible before the volume servers have joined.
        # Exercise allocation outside the publication and measurement windows.
        with closing(store.client(read_timeout=30)) as s3:
            key = "probe/" + uuid4().hex

            def allocate() -> None:
                s3.put_object(Bucket=BUCKET, Key=key, Body=b"ready")

            wait_until(allocate, timeout=35, interval=0.25)
            with closing(s3.get_object(Bucket=BUCKET, Key=key)["Body"]) as body:
                if body.read() != b"ready":
                    raise ValueError("S3 readiness probe failed")
            s3.delete_object(Bucket=BUCKET, Key=key)
        store.calls.clear()
        store.initialize()
        with closing(Service(worker, store)) as service:
            yield primary, service
