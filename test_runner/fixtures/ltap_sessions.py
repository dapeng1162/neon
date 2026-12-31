"""Fixed-purpose source sessions for a single serial physical reader."""

from __future__ import annotations

import os
import threading
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

from psycopg2.extensions import TRANSACTION_STATUS_IDLE, parse_dsn

from fixtures.log_helper import log
from fixtures.neon_fixtures import PgProtocol

if TYPE_CHECKING:
    from collections.abc import Iterator

    from psycopg2.extensions import connection, cursor


class SourceSessions(PgProtocol):
    def __init__(self, dsn: str, purpose: str):
        options = parse_dsn(dsn)
        options["application_name"] = f"ltap-{purpose}-{os.getpid()}"
        super().__init__(**options)
        self._owner = (os.getpid(), threading.current_thread())
        self._idle: dict[tuple[str, bool], list[connection]] = {}
        self._closed = False

    @contextmanager
    def request(self) -> Iterator[None]:
        if self._owner != (os.getpid(), threading.current_thread()):
            raise RuntimeError("source sessions belong to another worker")
        if self._closed:
            raise RuntimeError("source sessions closed")
        try:
            yield
        except BaseException:
            self.close()
            raise

    @contextmanager
    def cursor(self, autocommit: bool = True, **kwargs: Any) -> Iterator[cursor]:
        with self.request():
            # Nested operations cannot borrow a session holding an outer lock.
            pool = self._idle.setdefault((self.connstr(**kwargs), autocommit), [])
            db = pool.pop() if pool else self.connect(autocommit=autocommit, **kwargs)
            try:
                with db.cursor() as cur:
                    yield cur
                if not autocommit:
                    db.rollback()
                if (
                    self._closed
                    or db.closed
                    or db.get_transaction_status() != TRANSACTION_STATUS_IDLE
                ):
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
        self._closed = True
        for pool in self._idle.values():
            while pool:
                pool.pop().close()
        self._idle.clear()
