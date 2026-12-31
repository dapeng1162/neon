"""Live two-table probe over pinned Iceberg files and a single PG17 Static cut."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import TYPE_CHECKING

from fixtures import ltap_incremental as physical
from fixtures.common_types import Lsn
from fixtures.log_helper import log

if TYPE_CHECKING:
    from collections.abc import Callable

    from pyiceberg.table import Table

    from fixtures.ltap_incremental import Registration
    from fixtures.ltap_publish import Groups, Publisher, State
    from fixtures.neon_fixtures import Endpoint


@dataclass(frozen=True)
class Source:
    reg: Registration
    writer: Publisher

    def pin(self) -> tuple[Table, State]:
        if self.writer.source != self.reg.source:
            raise ValueError("wrong registration")
        table, base, _ = self.writer._load()
        if not base:
            raise ValueError("missing baseline")
        return table, base


@dataclass(frozen=True)
class Scan:
    base: State
    modified: list[int]
    candidates: list[int]
    replacement: Groups
    files: dict[int, str]
    rows: list[tuple[int, str]]


def parquet(table: Table, files: dict[int, str]) -> list[tuple[int, str]]:
    import pyarrow.parquet as pq

    rows: list[tuple[int, str]] = []
    for path in files.values():
        with table.io.new_input(path).open() as stream:
            data = pq.ParquetFile(stream).read().to_pydict()
            rows.extend(zip(data["id"], data["value"], strict=True))
    return rows


def query(
    primary: Endpoint,
    sources: tuple[Source, Source],
    between: Callable[[int], None] | None = None,
) -> tuple[int, dict[str, Scan]]:
    """Buffer the complete result until history and original grants are rechecked."""
    env = primary.env
    timeline = physical._timeline(env, "main")
    pinned = [(s.reg, *s.pin()) for s in sources]
    reg0 = sources[0].reg
    if {s.reg.name for s in sources} != {"account_a", "account_b"} or any(
        r.identity[:2] != reg0.identity[:2] or r.identity[-2:] != reg0.identity[-2:]
        for r, _, _ in pinned
    ):
        raise ValueError("inconsistent heap sources")

    # The marker also makes X strictly later than both M even when idle.
    with primary.cursor() as cur:
        cur.execute("""SELECT system_identifier, oid, current_setting('neon.tenant_id'),
                       current_setting('neon.timeline_id') FROM pg_control_system(), pg_database
                       WHERE datname=current_database() AND NOT pg_is_in_recovery()
                       AND current_setting('synchronous_commit')='on'""")
        if cur.fetchone() != reg0.identity[:2] + reg0.identity[-2:]:
            raise ValueError("wrong primary fence source")
        cur.execute("SELECT pg_logical_emit_message(true,'ltap','read fence')")
        cur.execute("SELECT pg_current_wal_flush_lsn()")
        flush = int(Lsn(cur.fetchall()[0][0]))
    observed = physical._complete_cut(env, reg0, flush, "main", None)
    cut = observed[1]
    grants = [physical._event_check(env, r, b.lsn, cut, observed) for r, _, b in pinned]
    deadline = min(min(g.parent_until_us, g.cut_until_us) for g in grants)
    scans = {}
    ep = env.endpoints.create_start(
        "main", lsn=Lsn(cut), config_lines=["max_prepared_transactions=16"]
    )
    try:
        with ep.cursor(autocommit=False) as cur:
            cur.connection.set_session(isolation_level="REPEATABLE READ", readonly=True)
            anchor = physical._checkpoint(cur, cut)
            for i, (reg, table, base) in enumerate(pinned):
                if physical._identity(cur, env, timeline, reg.name) != reg.identity:
                    raise ValueError("heap identity changed")
                delta = physical._decode(env, reg, base, cut, anchor)
                plans: list[dict[str, object]] = []
                groups = physical._read(cur, reg, delta["candidates"], plans)
                files = {g: path for g, path in base.files.items() if g not in groups}
                rows = parquet(table, files)
                for batch in groups.values():
                    rows.extend(batch)
                scans[reg.name] = Scan(
                    base, delta["modified"], delta["candidates"], groups, files, sorted(rows)
                )
                log.info(
                    "%s M=%s flush=%s X=%s modified=%s candidates=%s replaced=%s files=%s plans=%s",
                    reg.name,
                    base.lsn,
                    flush,
                    cut,
                    delta["modified"],
                    delta["candidates"],
                    list(groups),
                    files,
                    plans,
                )
                if i == 0 and between:
                    between(deadline)
    finally:
        ep.stop_and_destroy()

    if physical._timeline(env, "main") != timeline:
        raise ValueError("source branch changed")
    current = physical._source(env, reg0.identity[0], timeline)
    for reg, _, base in pinned:
        physical._event_check(env, reg, base.lsn, cut, current)
    if time.time_ns() // 1000 >= deadline:
        raise ValueError("original read lease expired")
    return cut, scans
