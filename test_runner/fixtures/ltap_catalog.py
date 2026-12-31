"""One durable local catalog for immutable two-table PG17 images."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import time
from contextlib import closing, contextmanager
from dataclasses import dataclass, fields
from typing import TYPE_CHECKING
from uuid import uuid4

from fixtures.ltap_direct import Image

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from pathlib import Path

    from fixtures.ltap_direct import Direct


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@dataclass(frozen=True)
class Writes:
    objects: int
    size: int


class Catalog:
    """A catalog file belongs to exactly one registration, including its nonce."""

    def __init__(self, path: Path, source: str):
        self.path = path
        self.source = source
        with closing(sqlite3.connect(path)) as db:
            db.executescript("""
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS state(
                    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                    version INTEGER, source TEXT, epoch INTEGER, head INTEGER);
                CREATE TABLE IF NOT EXISTS images(
                    cut INTEGER PRIMARY KEY, body TEXT, digest TEXT);
                CREATE TABLE IF NOT EXISTS objects(hash TEXT PRIMARY KEY, data BLOB);
                CREATE TABLE IF NOT EXISTS refs(
                    cut INTEGER REFERENCES images ON DELETE CASCADE,
                    key TEXT, hash TEXT REFERENCES objects, PRIMARY KEY(cut,key));
                CREATE TABLE IF NOT EXISTS pins(
                    id TEXT PRIMARY KEY, cut INTEGER REFERENCES images, until_ns INTEGER);
            """)
            with db:
                db.execute("INSERT OR IGNORE INTO state VALUES(1,1,?,0,0)", (source,))
                if db.execute("SELECT version,source FROM state").fetchone() != (1, source):
                    raise ValueError("wrong format or generation")

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        with closing(sqlite3.connect(self.path, timeout=10)) as db, db:
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT version,source FROM state").fetchone() != (1, self.source):
                raise ValueError("wrong format or generation")
            yield db

    def claim(self) -> int:
        with self._transaction() as db:
            db.execute("UPDATE state SET epoch=epoch+1")
            return int(db.execute("SELECT epoch FROM state").fetchone()[0])

    def publish(self, image: Image, epoch: int, validate: Callable[[Image], None]) -> Writes:
        if image.source != self.source or image.cut <= image.parent:
            raise ValueError("wrong source or cut")
        values = {f.name: getattr(image, f.name) for f in fields(image) if f.name != "groups"}
        hashes = {k: _digest(v) for k, v in image.groups.items()}
        body = json.dumps([values, hashes], sort_keys=True)
        digest = _digest(body.encode())
        with self._transaction() as db:
            current, head = db.execute("SELECT epoch,head FROM state").fetchone()
            if current != epoch or not epoch:
                raise ValueError("fenced writer")
            if head == image.cut:
                if db.execute("SELECT digest FROM images WHERE cut=?", (head,)).fetchone() != (
                    digest,
                ):
                    raise ValueError("conflicting retry")
                return Writes(0, 0)
            if image.parent != head:
                raise ValueError("stale parent")
            db.execute("INSERT INTO images VALUES(?,?,?)", (image.cut, body, digest))
            count = size = 0
            for key, h in hashes.items():
                data = image.groups[key]
                if db.execute("INSERT OR IGNORE INTO objects VALUES(?,?)", (h, data)).rowcount:
                    size += len(data)
                    count += 1
                db.execute("INSERT INTO refs VALUES(?,?,?)", (image.cut, key, h))
            db.execute("UPDATE state SET head=?", (image.cut,))
            validate(image)
            return Writes(count, size)

    @staticmethod
    def _read(db: sqlite3.Connection, cut: int) -> Image:
        body, digest = db.execute("SELECT body,digest FROM images WHERE cut=?", (cut,)).fetchone()
        if _digest(body.encode()) != digest:
            raise ValueError("damaged manifest")
        values, hashes = json.loads(body)
        groups = dict(
            db.execute(
                """SELECT key,data FROM refs JOIN objects USING(hash)
                                    WHERE cut=?""",
                (cut,),
            )
        )
        if values["cut"] != cut or {k: _digest(v) for k, v in groups.items()} != hashes:
            raise ValueError("incomplete or corrupt image")
        return Image(**values, groups=groups)

    def head(self) -> Image | None:
        with self._transaction() as db:
            cut = db.execute("SELECT head FROM state").fetchone()[0]
            return self._read(db, cut) if cut else None

    def refresh(self, worker: Direct, epoch: int) -> tuple[Image, Writes]:
        # A failed head read or commit also ends the writer's session scope.
        with worker.request():
            previous = self.head()
            with worker.catalog_reader(previous) as reader:
                image = reader.refresh(previous)
                return image, self.publish(image, epoch, reader.check)

    @contextmanager
    def pin(self, cut: int, ttl_ns: int = 30_000_000_000) -> Iterator[str]:
        token = uuid4().hex
        with self._transaction() as db:
            if not db.execute("SELECT 1 FROM images WHERE cut=?", (cut,)).fetchone():
                raise ValueError("expired snapshot")
            db.execute("INSERT INTO pins VALUES(?,?,?)", (token, cut, time.time_ns() + ttl_ns))
        try:
            yield token
        finally:
            with self._transaction() as db:
                db.execute("DELETE FROM pins WHERE id=?", (token,))

    def read(self, token: str) -> Image:
        with self._transaction() as db:
            row = db.execute("SELECT cut,until_ns FROM pins WHERE id=?", (token,)).fetchone()
            if not row or row[1] <= time.time_ns():
                raise ValueError("expired pin")
            image = self._read(db, row[0])
            if row[1] <= time.time_ns():
                raise ValueError("expired pin")
            return image

    def collect(self) -> tuple[int, int]:
        with self._transaction() as db:
            db.execute("DELETE FROM pins WHERE until_ns<=?", (time.time_ns(),))
            expired = db.execute("""DELETE FROM images WHERE cut<>(SELECT head FROM state)
                                    AND cut NOT IN (SELECT cut FROM pins)""").rowcount
            freed = db.execute(
                "DELETE FROM objects WHERE hash NOT IN (SELECT hash FROM refs)"
            ).rowcount
            return expired, freed
