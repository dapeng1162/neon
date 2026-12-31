"""Explicit, role-checked report and independent reader on one fresh image."""

from __future__ import annotations

import time
from dataclasses import dataclass
from multiprocessing import get_context
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable
    from multiprocessing.connection import Connection

    from fixtures.ltap import Rows
    from fixtures.ltap_catalog import Catalog
    from fixtures.ltap_direct import Direct, Image

REPORT = """SELECT a.value COLLATE "C", count(*), sum(b.id)
            FROM public.items a JOIN public.peer b USING(id) GROUP BY 1 ORDER BY 1"""
ANALYSIS = """SELECT a.id, a.value COLLATE "C", b.value COLLATE "C"
              FROM public.items a LEFT JOIN public.peer b USING(id) ORDER BY 1,2,3"""
NATIVE = "SELECT tableoid::oid, count(*) FROM public.items GROUP BY 1 ORDER BY 1"


@dataclass(frozen=True)
class Result:
    path: str
    rows: Rows
    cut: int | None = None


def _run(image: Image, sql: str, *, cancel: bool = False, memory: int = 32 << 20) -> Rows:
    import duckdb

    # These two literal PG queries request byte ordering explicitly.
    # The registered Arrow tables use DuckDB's default binary collation.
    sql = sql.replace(' COLLATE "C"', "").replace("public.", "")
    with duckdb.connect(config={"threads": 1, "max_temp_directory_size": "0B"}) as db:
        for name in ("items", "peer"):
            db.register(name, image.arrow(name))
        if cancel:
            # An executor callback establishes that the scan actually started.
            def stop(key: int) -> int:
                db.interrupt()
                return key

            db.create_function(
                "stop_scan", stop, [duckdb.sqltypes.INTEGER], duckdb.sqltypes.INTEGER
            )
            sql = sql.replace("sum(b.id)", "sum(stop_scan(b.id))")
        db.execute(f"SET memory_limit='{memory}B'")
        return list(db.execute(sql).fetchall())


def _independent(pipe: Connection, catalog: Catalog, token: str) -> None:
    with pipe:
        image = catalog.read(token)
        pipe.send(Result("analysis", _run(image, ANALYSIS), image.cut))


def _analyze(catalog: Catalog, token: str) -> Result:
    ctx = get_context("spawn")
    receive, send = ctx.Pipe(duplex=False)
    proc = ctx.Process(target=_independent, args=(send, catalog, token))
    proc.start()
    send.close()
    try:
        if not receive.poll(20):
            raise TimeoutError("analysis stalled")
        result: Result = receive.recv()
        proc.join(5)
        if proc.exitcode != 0:
            raise RuntimeError("analysis failed")
        return result
    finally:
        receive.close()
        if proc.is_alive():
            proc.kill()
            proc.join()
        proc.close()


def _authorize(worker: Direct, role: str) -> int:
    # Reconnect on every check. The privileged storage worker cannot stand
    # in for the actual role or continue with an old catalog snapshot.
    with worker.primary.cursor(user=role, autocommit=False) as cur:
        cur.execute(
            """SELECT oid FROM pg_roles WHERE rolname=current_user AND
                       current_user=session_user AND current_user=%s
                       AND NOT rolsuper AND NOT rolbypassrls""",
            (role,),
        )
        row = cur.fetchone()
        if not row:
            raise PermissionError("unsupported role")
        cur.execute("SELECT a.id,a.value,b.id,b.value FROM public.items a, public.peer b LIMIT 0")
        cur.execute("SELECT 'public.items'::regclass::oid, 'public.peer'::regclass::oid")
        if cur.fetchone() != tuple(r[2] for r in worker.identity if r[4] == "p"):
            raise PermissionError("authorized different relations")
        return int(row[0])


def query(
    worker: Direct,
    catalog: Catalog,
    epoch: int,
    role: str,
    *,
    fallback: bool = False,
    cancel: bool = False,
    memory: int = 32 << 20,
    before_delivery: Callable[[], None] | None = None,
) -> list[Result]:
    """One request for both fixed queries, or an unsupported system-column report."""
    if fallback:
        return [Result("postgres", worker.primary.safe_psql(NATIVE, user=role))]
    oid = _authorize(worker, role)
    image, _ = catalog.refresh(worker, epoch)
    with catalog.pin(image.cut) as token:
        report = _run(catalog.read(token), REPORT, cancel=cancel, memory=memory)
        analysis = _analyze(catalog, token)
        if before_delivery:
            before_delivery()
        # Hold both trees stable across identity, permissions and final pin checks.
        with worker._locked():
            worker.check(image)
            if analysis.cut != image.cut or _authorize(worker, role) != oid:
                raise PermissionError("role or cut changed")
            if catalog.read(token).cut != image.cut or time.time_ns() // 1000 >= image.expires_us:
                raise ValueError("read point expired")
        return [Result("report", report, image.cut), analysis]
