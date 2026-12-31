"""Incremental PG17 page conversion without a scan or a new compute on refresh."""

from __future__ import annotations

import json
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager, nullcontext, suppress
from copy import copy
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import pyarrow as pa
from psycopg2.extensions import TRANSACTION_STATUS_IDLE

from fixtures import ltap_codec as codec
from fixtures import ltap_incremental as wal
from fixtures import ltap_mvcc as mvcc
from fixtures import ltap_pagestream as wire
from fixtures.common_types import Lsn
from fixtures.log_helper import log
from fixtures.ltap_publish import State
from fixtures.ltap_scale_source import Source
from fixtures.ltap_sessions import SourceSessions
from fixtures.neon_fixtures import PgProtocol, tenant_get_shards

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from contextlib import AbstractContextManager

    from psycopg2.extensions import connection, cursor

    from fixtures.neon_fixtures import Endpoint

ROOTS = ("items", "peer")
SCHEMA = pa.schema([("id", pa.int32()), ("value", pa.string())])


LOCK_OPTIONS = "-cstatement_timeout=5s"
IDENTITY_SQL = """
    SELECT t.root,d.oid,c.oid,c.relfilenode,c.relkind,c.relowner,c.reltoastrelid,
           pg_get_expr(c.relpartbound,c.oid),pg_get_partkeydef(c.oid),
           t.level,t.isleaf,c.relispartition,c.relam,
           (SELECT oid FROM pg_am WHERE amname='heap'),
           d.dattablespace,(SELECT system_identifier FROM pg_control_system()),
           current_setting('neon.tenant_id'),current_setting('neon.timeline_id'),
           pg_is_in_recovery(),current_setting('synchronous_commit'),
           current_setting('server_encoding'),current_setting('server_version_num'),
           c.relpersistence,c.relrowsecurity,c.relhasrules,c.relhastriggers,
           c.reltablespace,c.relnatts,
           a.attnum,a.attname,a.atttypid,a.attnotnull,a.attisdropped,
           a.atthasmissing,a.atthasdef,a.attgenerated,a.attidentity
    FROM (
        SELECT 'items' AS root, * FROM pg_partition_tree('public.items')
        UNION ALL
        SELECT 'peer', * FROM pg_partition_tree('public.peer')
    ) t
    -- pg_partition_tree estimates 1000 rows per root. Keep each
    -- lookup parameterized by OID instead of scanning the catalogs.
    LEFT JOIN LATERAL (
        SELECT * FROM pg_class WHERE oid=t.relid OFFSET 0
    ) c ON true
    LEFT JOIN LATERAL (
        SELECT * FROM pg_attribute WHERE attrelid=t.relid AND attnum>0 OFFSET 0
    ) a ON true
    CROSS JOIN pg_database d
    WHERE d.datname=current_database()
"""


def seed(primary: Endpoint, count: int = 16) -> None:
    for name in ROOTS:
        primary.safe_psql(f"""
            CREATE TABLE {name}(id int NOT NULL, value text NOT NULL) PARTITION BY RANGE(id);
            CREATE TABLE {name}_lo PARTITION OF {name} FOR VALUES FROM (MINVALUE) TO (25000)
              WITH (fillfactor=50,autovacuum_enabled=false);
            CREATE TABLE {name}_hi PARTITION OF {name} FOR VALUES FROM (25000) TO (MAXVALUE)
              WITH (fillfactor=50,autovacuum_enabled=false);
            INSERT INTO {name} SELECT i+b,'v'||(i+b)
              FROM generate_series(0,{count - 1}) i, (VALUES(0),(25000)) s(b)
        """)


@dataclass(frozen=True)
class Image:
    source: str
    parent: int
    cut: int
    expires_us: int
    anchor: int
    sizes: dict[str, int]
    pending: dict[str, dict[str, list[int]]]
    groups: dict[str, bytes]
    stats: dict[str, int]

    def arrow(self, name: str) -> pa.Table:
        if name not in ROOTS:
            raise ValueError("unsupported table")
        batches = [
            pa.ipc.read_record_batch(self.groups[f"{leaf}/{b}.arrow"], SCHEMA)
            for leaf, size in self.sizes.items()
            if leaf.startswith(name + "/")
            for b in range(size)
        ]
        return pa.Table.from_batches(batches, schema=SCHEMA)

    def rows(self, name: str) -> list[tuple[int, str]]:
        data = self.arrow(name).to_pydict()
        return list(zip(data["id"], data["value"], strict=True))


def _convert(
    source: str, leaf: str, block: int, page: bytes, anchor: int, clog: dict[int, bytes]
) -> tuple[int, bytes, bytes]:
    def committed(xid: int) -> bool:
        segment, offset = divmod(xid // 4, 32 * 8192)
        return mvcc.clog_status(xid, anchor, clog[segment][offset : offset + 1]) == 1

    data = codec.encode(page, f"{source}/{leaf}", block)
    restored = codec.decode(data, f"{source}/{leaf}", block)
    if restored != page:
        raise ValueError("lossy physical projection")
    rows = []
    for xmin, xmax, mask, _, key, value in codec.tuples(restored):
        if mask & mvcc.FROZEN != mvcc.FROZEN and (mask & mvcc.XMIN_INVALID or not committed(xmin)):
            continue
        if not mask & (mvcc.XMAX_INVALID | mvcc.LOCK_ONLY):
            if mask & mvcc.MULTI:
                raise ValueError("unsupported MultiXact update")
            if committed(xmax):
                continue
        rows.append({"id": key, "value": value})
    batch = pa.RecordBatch.from_pylist(rows, schema=SCHEMA)
    return threading.get_ident(), data, batch.serialize().to_pybytes()


def _predecessor(shared: dict[str, Any], start: int, cut: int) -> int:
    positions = [delta.get("prev_lsn") for delta in shared.values()]
    if (
        not positions
        or any(not isinstance(pos, int) for pos in positions)
        or len(set(positions)) != 1
        or not start <= positions[0] < cut
        or positions[0] % 8
    ):
        raise ValueError("invalid WAL predecessor")
    return int(positions[0])


class Direct:
    def __init__(
        self,
        primary: Endpoint,
        branch: str = "main",
        *,
        unsharded: bool = False,
        resume: str | None = None,
    ):
        self.primary = primary
        self._pg: PgProtocol = primary
        self._planning: ExitStack | None = None
        self._planned: list[connection] | None = None
        self.branch = branch
        self.env = env = primary.env
        self.timeline = wal._timeline(env, branch)
        self.system = int(
            primary.safe_psql_scalar("SELECT system_identifier FROM pg_control_system()")
        )
        self.unsharded = unsharded
        self.shards = sorted(
            tenant_get_shards(env, env.initial_tenant), key=lambda pair: pair[0].shard_number
        )
        if unsharded:
            if [(str(s), p.id) for s, p in self.shards] != [
                (str(env.initial_tenant), env.pageserver.id)
            ]:
                raise ValueError("expected a single unsharded source")
            self.history = wal._source(env, self.system, self.timeline)[0]
        else:
            placement = Source(primary, "items").placement()
            if sorted((str(s), p.id) for s, p in self.shards) != [
                (s, pid) for s, pid, _ in placement
            ]:
                raise ValueError("changing shard placement")
            self.history, _ = wal._wal_history(env, self.system, self.timeline, placement)
        last, durable, _ = self._bounds()
        with self._locked(register=resume is None) as cur:
            self.identity = self._identity(cur)
            self.database = self.identity[0][1]
            self.leaves = {f"{r[0]}/{r[3]}": r[3] for r in self.identity if r[4] == "r"}
            if resume is None:
                self.start = last
                cur.execute("SELECT pg_snapshot_xmin(pg_current_snapshot())::text")
                self.oldest = int(cur.fetchall()[0][0])
                nonce = uuid4().hex
                cur.execute("SELECT pg_logical_emit_message(false,'ltap.init',%s,false)", (nonce,))
                self.marker = int(Lsn(cur.fetchall()[0][0])), nonce
                cur.connection.commit()
            else:
                # A trusted catalog owns these three original registration
                # fields. Recompute every source identity field from live PG.
                saved = json.loads(resume)
                if not isinstance(saved, list) or len(saved) != 9:
                    raise ValueError("invalid registration")
                start, oldest, marker = saved[-3:]
                if (
                    not isinstance(start, int)
                    or not isinstance(oldest, int)
                    or oldest < 3
                    or not isinstance(marker, list)
                    or len(marker) != 2
                    or not isinstance(marker[0], int)
                    or not 0 < start < marker[0] <= min(last, durable)
                    or not isinstance(marker[1], str)
                    or not re.fullmatch("[0-9a-f]{32}", marker[1])
                ):
                    raise ValueError("invalid registration")
                self.start, self.oldest, self.marker = start, oldest, (marker[0], marker[1])
        self.source = json.dumps(
            [
                1,
                self.system,
                str(env.initial_tenant),
                str(self.timeline),
                self.identity,
                self.history,
                self.start,
                self.oldest,
                self.marker,
            ]
        )
        if resume is not None and self.source != resume:
            raise ValueError("registration identity changed")

    def _require_unplanned(self) -> None:
        if self._planning is not None or self._planned is not None:
            raise RuntimeError("catalog reader already scoped")

    @contextmanager
    def sessions(self) -> Iterator[Direct]:
        """Share only internal PG sessions for serial work on this registration."""
        self._require_unplanned()
        if isinstance(self._pg, SourceSessions):
            raise RuntimeError("source already scoped")
        with closing(SourceSessions(self.primary.connstr(), "direct")) as sessions:
            worker = copy(self)
            worker._pg = sessions
            yield worker

    def request(self) -> AbstractContextManager[None]:
        if isinstance(self._pg, SourceSessions):
            return self._pg.request()
        return nullcontext()

    def _plan_identity(self, resources: ExitStack, *, tail: bool = False) -> connection:
        db = resources.enter_context(
            closing(self._pg.connect(autocommit=False, options=LOCK_OPTIONS, connect_timeout=5))
        )
        try:
            with db.cursor() as cur:
                self._lock_tree(cur)
                # Discard the output on both paths. Tail readers warm execution
                # caches, then repeat the query under new locks for validation.
                cur.execute(IDENTITY_SQL if tail else "EXPLAIN " + IDENTITY_SQL)
            db.rollback()
            if db.closed or db.get_transaction_status() != TRANSACTION_STATUS_IDLE:
                raise RuntimeError("identity connection did not return to idle")
            return db
        except BaseException:
            # A failed try-lock can leave earlier locks held while the scan
            # continues. Close now and keep the outer stack as a fallback.
            with suppress(Exception):
                db.close()
            raise

    @contextmanager
    def catalog_reader(self, previous: Image | None) -> Iterator[Direct]:
        self._require_unplanned()
        if previous is None or isinstance(self._pg, SourceSessions):
            yield self
            return
        with ExitStack() as resources:
            worker = copy(self)
            worker._planning = resources
            yield worker

    def _check_parent(self, previous: Image) -> None:
        if self._planning is None:
            self.check(previous)
            return
        # Prepare only the next check alongside the parent, matching its
        # lock order. Both must succeed before proceeding to the fence.
        with ThreadPoolExecutor(max_workers=1) as pool:
            plan = pool.submit(self._plan_identity, self._planning.enter_context(ExitStack()))
            self.check(previous)
        self._planned = [plan.result()]

    @contextmanager
    def _plan_tail(self) -> Iterator[None]:
        # The caller holds the tree locks through the scan and the join.
        # A scan exception still joins both tasks without masking the error.
        assert self._planning is not None
        with ThreadPoolExecutor(max_workers=2) as pool:
            plans = [
                pool.submit(
                    self._plan_identity, self._planning.enter_context(ExitStack()), tail=True
                )
                for _ in range(2)
            ]
            yield
        self._planned = [job.result() for job in plans]

    @staticmethod
    def _lock_tree(cur: cursor, *, register: bool = False) -> None:
        for n in range(2):
            cur.execute("SELECT pg_try_advisory_xact_lock_shared(331105,%s)", (n,))
            if cur.fetchall() != [(True,)]:
                raise RuntimeError("tree busy")
        mode = "SHARE" if register else "ACCESS SHARE"
        cur.execute(f"LOCK public.items, public.peer IN {mode} MODE NOWAIT")

    @contextmanager
    def _locked(self, *, register: bool = False) -> Iterator[cursor]:
        with ExitStack() as resources:
            if self._planned is None:
                cur = resources.enter_context(
                    self._pg.cursor(autocommit=False, options=LOCK_OPTIONS)
                )
            else:
                # Each fresh backend runs exactly one check, with new locks
                # and a new transaction. Never reconnect after a lost plan.
                if not self._planned:
                    raise RuntimeError("no planned identity connection")
                db = resources.enter_context(closing(self._planned.pop()))
                cur = resources.enter_context(db.cursor())
            self._lock_tree(cur, register=register)
            yield cur

    def _identity(
        self, cur: cursor
    ) -> list[tuple[str, int, int, int, str, int, int, str | None, str | None]]:
        # Read the complete trees in one snapshot. Keep unsupported members
        # visible so a third partition cannot disappear behind a filter.
        cur.execute(IDENTITY_SQL)
        expected = (
            1663,
            self.system,
            str(self.env.initial_tenant),
            str(self.timeline),
            False,
            "on",
            "UTF8",
            "170005",
            "p",
            False,
            False,
            False,
            0,
            2,
        )
        attributes: dict[tuple[Any, ...], list[tuple[Any, ...]]] = {}
        for row in cur.fetchall():
            level, leaf, partition, am, heap = row[9:14]
            if row[14:28] != expected or not (
                (level == 0 and row[4] == "p" and not partition)
                or (level == 1 and row[4] == "r" and partition and leaf and am == heap)
            ):
                raise ValueError("unsupported source or partition identity")
            columns = attributes.setdefault(row[:9], [])
            if row[28] is not None:
                columns.append(row[28:])
        for columns in attributes.values():
            if sorted(columns) != [
                (1, "id", 23, True, False, False, False, "", ""),
                (2, "value", 25, True, False, False, False, "", ""),
            ]:
                raise ValueError("unsupported source or partition identity")
        rows = sorted(attributes, key=lambda r: (r[0], r[4] != "p", r[2]))
        for name in ROOTS:
            tree = [r for r in rows if r[0] == name]
            if (
                len(tree) != 3
                or tree[0][-1] != "RANGE (id)"
                or {r[-2] for r in tree[1:]}
                != {
                    "FOR VALUES FROM (MINVALUE) TO (25000)",
                    "FOR VALUES FROM (25000) TO (MAXVALUE)",
                }
            ):
                raise ValueError("unsupported source or partition identity")
        return rows

    def _bounds(self) -> tuple[int, int, int]:
        env = self.env
        if wal._timeline(env, self.branch) != self.timeline:
            raise ValueError("branch changed")
        if self.unsharded:
            history, last, durable, cutoff = wal._source(env, self.system, self.timeline)
            if history != self.history:
                raise ValueError("source history changed")
            return last, durable, cutoff
        # Observe the candidate before the SK bound so continuous writers
        # cannot keep moving the candidate ahead of the sampled watermark.
        details = [
            p.http_client().timeline_detail(s, self.timeline, timeout=3) for s, p in self.shards
        ]
        placement = Source(self.primary, "items").placement()
        history, durable = wal._wal_history(env, self.system, self.timeline, placement)
        if history != self.history:
            raise ValueError("source history changed")
        return (
            min(int(Lsn(d["last_record_lsn"])) for d in details),
            durable,
            max(int(Lsn(d["applied_gc_cutoff_lsn"])) for d in details),
        )

    def _pin(self, parent: int) -> tuple[int, int, int]:
        with self._pg.cursor() as fence:
            fence.execute("""
                SELECT system_identifier,oid,current_setting('neon.tenant_id'),current_setting('neon.timeline_id')
                FROM pg_control_system(),pg_database WHERE datname=current_database()
                AND NOT pg_is_in_recovery() AND current_setting('synchronous_commit')='on'
            """)
            if fence.fetchone() != (
                self.system,
                self.database,
                str(self.env.initial_tenant),
                str(self.timeline),
            ):
                raise ValueError("wrong synchronous fence source")
            fence.execute("SELECT pg_logical_emit_message(true,'ltap','direct')")
            fence.execute("SELECT pg_current_wal_flush_lsn()")
            flush = int(Lsn(fence.fetchall()[0][0]))
            deadline = time.monotonic() + 10
            while True:
                cut, durable, oldest = self._bounds()
                if parent and wal._normalized(parent) < oldest:
                    raise ValueError("expired parent history")
                if parent < flush <= cut <= durable and oldest <= wal._normalized(cut):
                    break
                if time.monotonic() >= deadline:
                    raise TimeoutError("no complete stable cut")
                time.sleep(0.05)
            expires = min(
                datetime.fromisoformat(
                    p.http_client().timeline_lsn_lease(s, self.timeline, Lsn(pos), timeout=5)[
                        "valid_until"
                    ]
                ).timestamp()
                for s, p in self.shards
                for pos in (parent, cut)
                if pos
            )
            # Snapshot xmax may still precede an in-flight XID at the cut.
            fence.execute("SELECT pg_current_xact_id()::text")
            return cut, int(expires * 1e6), int(fence.fetchall()[0][0])

    def check(self, image: Image) -> None:
        with self.request():
            self._check(image)

    def _check(self, image: Image) -> None:
        if (
            image.source != self.source
            or set(image.sizes) != self.leaves.keys()
            or set(image.pending) != self.leaves.keys()
        ):
            raise ValueError("wrong registration or inventory")
        if any(size < 0 for size in image.sizes.values()) or set(image.groups) != {
            f"{leaf}/{b}.{ext}"
            for leaf, size in image.sizes.items()
            for b in range(size)
            for ext in ("arrow", "parquet")
        }:
            raise ValueError("incomplete group inventory")
        with self._locked() as cur:
            if self._identity(cur) != self.identity:
                raise ValueError("heap identity changed")
            last, durable, oldest = self._bounds()
            if (
                not 0 <= image.parent < image.cut <= min(last, durable)
                or wal._normalized(image.parent or image.cut) < oldest
            ):
                raise ValueError("missing or expired source history")
            if time.time_ns() // 1000 >= image.expires_us:
                raise ValueError("original read lease expired")

    def _requests(self, previous: Image | None, cut: int, anchor: int) -> dict[str, dict[str, Any]]:
        requests = {}
        for leaf, rel in self.leaves.items():
            reg = wal.Registration(
                (
                    self.system,
                    self.database,
                    rel,
                    str(self.env.initial_tenant),
                    str(self.timeline),
                ),
                self.history,
                self.start,
                self.oldest,
                self.marker,
                1,
            )
            base = (
                State(0, "", previous.cut, previous.anchor, previous.pending[leaf], {}, {})
                if previous
                else None
            )
            requests[leaf] = wal._request(self.env, reg, base, cut, anchor)
        return requests

    def refresh(
        self,
        previous: Image | None = None,
        *,
        between: Callable[[], None] | None = None,
        batch: bool = False,
    ) -> Image:
        if previous:
            self._check_parent(previous)
        parent = previous.cut if previous else 0
        with self._locked() as cur, ExitStack() as stack:
            if self._identity(cur) != self.identity:
                raise ValueError("heap identity changed")
            cut, expires, anchor = self._pin(parent)
            started = time.monotonic_ns()
            if self._planning is not None:
                stack.enter_context(self._plan_tail())
            ports = [
                stack.enter_context(
                    wire.connect(p.service_port.pg, self.env.initial_tenant, self.timeline, cut)
                )
                for _, p in self.shards
            ]
            pool = stack.enter_context(ThreadPoolExecutor(max_workers=4))
            groups = dict(previous.groups) if previous else {}
            sizes = {}
            pending = {}
            segments: dict[int, bytes] = {}
            requests = self._requests(previous, cut, anchor)
            shared = wal._scan(self.env, list(requests.values())) if batch else {}
            if batch and set(shared) != {str(rel) for rel in self.leaves.values()}:
                raise ValueError("wrong WAL batch inventory")
            stats = dict(
                modified=0, wal_bytes=0, written_bytes=0, objects=0, records=0, wal_scans=0
            )
            if batch:
                stats["prev_lsn"] = _predecessor(shared, parent or self.start, cut)
            threads = set()
            for idx, (leaf, rel) in enumerate(self.leaves.items()):
                if idx == 2 and between:
                    between()
                delta = shared[str(rel)] if batch else wal._scan(self.env, requests[leaf])
                pending[leaf] = delta["pending"]
                stats["modified"] += len(delta["modified"])
                if not batch or idx == 0:
                    stats["wal_scans"] += 1
                    stats["wal_bytes"] += delta["wal_bytes"]
                    stats["records"] += delta["records"]
                size = sizes[leaf] = ports[0].size(self.database, rel)
                blocks = delta["candidates"] if previous else list(range(size))
                if previous and (
                    previous.sizes[leaf] > size
                    or not set(range(previous.sizes[leaf], size)).issubset(blocks)
                ):
                    raise ValueError("uncovered file size change")
                if any(b < 0 or b >= size for b in blocks):
                    raise ValueError("candidate past EOF")
                pages = {
                    b: page
                    for i, port in enumerate(ports)
                    for b, page in port.fetch(
                        self.database,
                        rel,
                        [b for b in blocks if self.unsharded or wire.owner(rel, b) == i],
                    ).items()
                }
                for page in pages.values():
                    for xmin, xmax, mask, _, _, _ in codec.tuples(page):
                        xids = []
                        if mask & mvcc.FROZEN != mvcc.FROZEN and not mask & mvcc.XMIN_INVALID:
                            xids.append(xmin)
                        if not mask & (mvcc.MULTI | mvcc.XMAX_INVALID | mvcc.LOCK_ONLY):
                            xids.append(xmax)
                        for xid in xids:
                            seg = xid // (4 * 32 * 8192)
                            if seg not in segments:
                                segments[seg] = ports[0].clog(seg)
                futures = {
                    b: pool.submit(_convert, self.source, leaf, b, page, anchor, segments)
                    for b, page in pages.items()
                }
                for b, job in futures.items():
                    thread, data, visible = job.result()
                    threads.add(thread)
                    groups[f"{leaf}/{b}.parquet"] = data
                    groups[f"{leaf}/{b}.arrow"] = visible
                    stats["written_bytes"] += len(data) + len(visible)
                    stats["objects"] += 2
            stats.update(
                pages=sum(p.fetched for p in ports),
                shards=sum(p.fetched > 0 for p in ports),
                batch=max(p.batch_size for p in ports),
                workers=len(threads),
                segments=len(segments),
                reread_bytes=stats["wal_bytes"] - delta["wal_bytes"],
                elapsed_us=(time.monotonic_ns() - started) // 1000,
            )
        image = Image(self.source, parent, cut, expires, anchor, sizes, pending, groups, stats)
        stats["backlog_bytes"] = (
            int(Lsn(self._pg.safe_psql_scalar("SELECT pg_current_wal_flush_lsn()"))) - cut
        )
        self.check(image)
        log.info(
            "direct parent=%s cut=%s pending=%s stats=%s", Lsn(parent), Lsn(cut), pending, stats
        )
        return image
