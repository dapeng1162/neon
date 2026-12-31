"""Single-shard PG17 physical publication experiment for isolated Neon tests."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import time
import tomllib
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from fixtures.common_types import Lsn, TimelineId

if TYPE_CHECKING:
    from collections.abc import Callable

    from psycopg2.extensions import cursor

    from fixtures.ltap_publish import Groups, Publisher, State
    from fixtures.neon_fixtures import Endpoint, NeonEnv

# Reject other table shapes and even metadata-only changes. Include the
# primary key index identity and the TOAST identity in the registration.
IDENTITY = """
SELECT s.system_identifier, d.oid, pg_relation_filenode(c.oid), c.oid,
       c.reltoastrelid, i.indexrelid, c.relowner,
       current_setting('neon.tenant_id'), current_setting('neon.timeline_id')
FROM pg_control_system() s, pg_database d, pg_class c
LEFT JOIN pg_index i ON i.indrelid=c.oid AND i.indisprimary
WHERE d.datname=current_database() AND d.dattablespace=1663
  AND current_setting('server_encoding')='UTF8'
  AND current_setting('server_version_num')='170005'
  AND c.oid=%s::regclass AND c.relkind='r' AND c.relpersistence='p'
  AND c.relam=(SELECT oid FROM pg_am WHERE amname='heap')
  AND c.reltablespace=0 AND NOT c.relrowsecurity AND NOT c.relispartition
  AND NOT c.relhassubclass AND NOT c.relhasrules AND NOT c.relhastriggers
  AND NOT EXISTS (SELECT FROM pg_inherits WHERE inhrelid=c.oid)
  AND CASE WHEN %s THEN i.indisvalid AND i.indimmediate AND i.indkey='1'::int2vector
           ELSE NOT EXISTS (SELECT FROM pg_index WHERE indrelid=c.oid) END
  AND c.relnatts=2
  AND 2=(SELECT count(*) FROM pg_attribute a WHERE a.attrelid=c.oid
          AND a.attnotnull AND NOT a.attisdropped AND NOT a.atthasdef
          AND NOT a.atthasmissing AND a.attgenerated='' AND a.attidentity=''
          AND (a.attnum,a.attname,a.atttypid) IN
              ((1,'id',23),(2,'value',25)))
"""


def _timeline(env: NeonEnv, branch: str) -> TimelineId:
    """Resolve the current local endpoint mapping, including on a no-op advance."""
    with (env.repo_dir / "config").open("rb") as f:
        mappings = tomllib.load(f)["branch_name_mappings"]
    matches = [tid for tenant, tid in mappings.get(branch, []) if tenant == str(env.initial_tenant)]
    if len(matches) != 1:
        raise ValueError("unknown or ambiguous source branch")
    return TimelineId(matches[0])


def _relation(name: str) -> str:
    if name not in ("items", "account_a", "account_b"):
        raise ValueError("unsupported source name")
    return f"public.{name}"


def _identity(
    cur: cursor, env: NeonEnv, timeline: TimelineId, name: str = "items"
) -> tuple[Any, ...]:
    # Only the two fusion fixtures are keyless. Keep the original items PK check.
    cur.execute(IDENTITY, (_relation(name), name == "items"))
    row = cur.fetchone()
    if not row or row[-2:] != (str(env.initial_tenant), str(timeline)):
        raise ValueError("unsupported heap or source")
    return row


def _source(env: NeonEnv, system_id: int, timeline: TimelineId) -> tuple[str, int, int, int]:
    """Require one stable membership and every configured member caught up to T."""
    tenant = env.initial_tenant
    shards = env.storage_controller.tenant_describe(tenant)["shards"]
    ps = env.pageserver.http_client()
    loc = ps.tenant_get_location(tenant)
    if (
        len(shards) != 1
        or shards[0]["node_attached"] != env.pageserver.id
        or any(
            shards[0][k] for k in ("is_splitting", "is_importing", "is_reconciling", "last_error")
        )
        or loc["mode"] != "AttachedSingle"
        or loc["shard_count"]
        or not loc["generation"]
    ):
        raise ValueError("unstable source shard")
    detail = ps.timeline_detail(tenant, timeline)
    last = int(Lsn(detail["last_record_lsn"]))
    cutoff = int(Lsn(detail["applied_gc_cutoff_lsn"]))
    history, durable = _wal_history(
        env, system_id, timeline, [env.pageserver.id, loc["generation"]]
    )
    return history, last, durable, cutoff


def _wal_history(
    env: NeonEnv, system_id: int, timeline: TimelineId, placement: list[Any]
) -> tuple[str, int]:
    tenant = env.initial_tenant
    histories = set()
    durable: list[int] = []
    for sk in env.safekeepers:
        http = sk.http_client()
        response = http.get(
            f"http://localhost:{http.port}/v1/tenant/{tenant}/timeline/{timeline}", timeout=3
        )
        response.raise_for_status()
        status = response.json()
        conf, term = status["mconf"], status["acceptor_state"]
        members = sorted((m["id"], m["pg_port"]) for m in conf["members"])
        if (
            status["tenant_id"] != str(tenant)
            or status["timeline_id"] != str(timeline)
            or status["pg_info"]
            != {"system_id": system_id, "pg_version": 170005, "wal_seg_size": 1 << 24}
            or term["term"] != term["epoch"]
            or term["term_history"][-1]["term"] != term["term"]
            or not conf["generation"]
            or conf["new_members"] is not None
            or members != sorted((s.id, s.port.pg) for s in env.safekeepers)
        ):
            raise ValueError("inconsistent WAL source")
        histories.add(json.dumps([*placement, conf, term], sort_keys=True))
        durable.extend(int(Lsn(status[key])) for key in ("commit_lsn", "flush_lsn"))
    if len(histories) != 1:
        raise ValueError("different WAL histories")
    return histories.pop(), min(durable)


@dataclass(frozen=True)
class Registration:
    identity: tuple[Any, ...]
    history: str
    start: int
    oldest: int
    marker: tuple[int, str]
    pages: int
    name: str = "items"

    @property
    def source(self) -> str:
        data = asdict(self)
        if self.name == "items":
            del data["name"]  # Preserve the existing format-1 registration.
        return json.dumps(data, sort_keys=True)


def register(
    env: NeonEnv, primary: Endpoint, pages: int = 8, *, branch: str = "main", name: str = "items"
) -> Registration:
    if pages not in (8, 32, 128):
        raise ValueError("invalid page group size")
    nonce = uuid4().hex
    system = primary.safe_psql_scalar("SELECT system_identifier FROM pg_control_system()")
    timeline = _timeline(env, branch)
    history, start, _, _ = _source(env, system, timeline)
    with primary.cursor(autocommit=False) as cur:
        cur.execute("SET LOCAL statement_timeout='2s'")
        cur.execute(f"LOCK TABLE {_relation(name)} IN SHARE MODE NOWAIT")
        identity = _identity(cur, env, timeline, name)
        if identity[0] != system:
            raise ValueError("source changed during registration")
        cur.execute("SELECT pg_snapshot_xmin(pg_current_snapshot())::text")
        oldest = int(cur.fetchall()[0][0])
        cur.execute("SELECT pg_logical_emit_message(false,'ltap.init',%s,false)", (nonce,))
        marker = int(Lsn(cur.fetchall()[0][0]))
        cur.connection.commit()
    # Flush a later record once, outside the SHARE lock. No marker or source
    # query is needed for subsequent advances, including after an idle commit.
    primary.safe_psql("SELECT pg_logical_emit_message(true,'ltap','registered')")
    return Registration(identity, history, start, oldest, (marker, nonce), pages, name)


def _normalized(cut: int) -> int:
    """Match the Pageserver's normalize_lsn for the pinned 16 MiB WAL format."""
    if cut % 8192 == 0:
        return cut + (40 if cut % (1 << 24) == 0 else 24)
    return (cut + 7) & ~7


def _cut(
    env: NeonEnv, reg: Registration, minimum: int, branch: str = "main", base: State | None = None
) -> int:
    return _complete_cut(env, reg, minimum, branch, base)[1]


def _complete_cut(
    env: NeonEnv, reg: Registration, minimum: int, branch: str, base: State | None
) -> tuple[str, int, int, int]:
    deadline = time.monotonic() + 10
    while True:
        timeline = _timeline(env, branch)
        if reg.identity[-2:] != (str(env.initial_tenant), str(timeline)):
            raise ValueError("source branch changed")
        history, last, durable, cutoff = _source(env, reg.identity[0], timeline)
        if history != reg.history:
            raise ValueError("source generation or history changed")
        # A lease on a newer target says nothing about the stored parent.
        # An expired parent requires a new registration and destination UUID.
        if base and _normalized(base.lsn) < cutoff:
            raise ValueError("expired source history")
        if minimum <= last <= durable:
            return history, last, durable, cutoff
        if time.monotonic() >= deadline:
            raise TimeoutError("no committed complete cut")
        time.sleep(0.05)


def _lease(env: NeonEnv, cut: int, timeline: TimelineId) -> datetime:
    # The controller fan-out returns JSON null. This single-shard experiment
    # needs the actual expiry returned by the attached Pageserver.
    grant = env.pageserver.http_client().timeline_lsn_lease(
        env.initial_tenant, timeline, Lsn(cut), timeout=5
    )
    return datetime.fromisoformat(grant["valid_until"])


@dataclass(frozen=True)
class _CutCheck:
    parent: int
    cut: int
    history: str
    last: int
    durable: int
    cutoff: int
    parent_until_us: int
    cut_until_us: int
    checked_us: int
    checked_ns: int


def _event_check(
    env: NeonEnv,
    reg: Registration,
    parent: int,
    cut: int,
    observed: tuple[str, int, int, int],
) -> _CutCheck:
    history, last, durable, cutoff = observed
    if reg.history != history:
        raise ValueError("source generation or history changed")
    if not 0 < parent < cut <= min(last, durable) or _normalized(parent) < cutoff:
        raise ValueError("missing or expired event history")
    timeline = TimelineId(reg.identity[-1])
    parent_until = _lease(env, parent, timeline)
    cut_until = _lease(env, cut, timeline)
    now = datetime.now(UTC)
    if min(parent_until, cut_until) <= now:
        raise ValueError("lost event lease")
    return _CutCheck(
        parent,
        cut,
        history,
        last,
        durable,
        cutoff,
        int(parent_until.timestamp() * 1e6),
        int(cut_until.timestamp() * 1e6),
        int(now.timestamp() * 1e6),
        time.monotonic_ns(),
    )


@dataclass(frozen=True)
class _EventCut:
    """C2 and C4 only. Select one complete record boundary in the source worker."""

    reg: Registration
    flush: int
    captured: _CutCheck

    @classmethod
    def capture(cls, env: NeonEnv, reg: Registration, parent: int, flush: int) -> _EventCut:
        if flush <= parent:
            raise ValueError("nonadvancing event")
        observed = _complete_cut(env, reg, flush, "main", None)
        return cls(reg, flush, _event_check(env, reg, parent, observed[1], observed))


@dataclass
class _EventAttempt:
    """Bind both full-copy controls and the physical decoder to the same proof."""

    target: _EventCut
    previous: State
    checks: list[_CutCheck] = field(default_factory=list)

    def check(self, env: NeonEnv, reg: Registration, base: State | None) -> int:
        captured = self.target.captured
        timeline = _timeline(env, "main")
        if (
            self.target.reg != reg
            or reg.identity[-2:] != (str(env.initial_tenant), str(timeline))
            or captured.history != reg.history
            or not captured.parent
            < self.target.flush
            <= captured.cut
            == captured.last
            <= captured.durable
            or _normalized(captured.parent) < captured.cutoff
            or base is None
            or base != self.previous
            or base.lsn != captured.parent
        ):
            raise ValueError("wrong event registration, target or parent")
        # Later WAL can advance the source bounds but can never move this event.
        current = _source(env, reg.identity[0], timeline)
        check = _event_check(env, reg, captured.parent, captured.cut, current)
        for prior in (captured, *self.checks):
            if min(prior.parent_until_us, prior.cut_until_us) <= check.checked_us:
                raise ValueError("lost event lease")
        self.checks.append(check)
        return captured.cut


def _request(
    env: NeonEnv, reg: Registration, base: State | None, cut: int, upper: int
) -> dict[str, Any]:
    system, database, filenode = reg.identity[:3]
    return {
        "tenant": reg.identity[-2],
        "timeline": reg.identity[-1],
        "port": env.safekeepers[0].port.pg,
        "system_id": system,
        "database": database,
        "relfilenode": filenode,
        "start": base.lsn if base else reg.start,
        "end": cut,
        "oldest": reg.oldest,
        "next": upper,
        "marker": None if base else reg.marker,
        "pending": base.pending if base else {},
    }


def _decode(
    env: NeonEnv, reg: Registration, base: State | None, cut: int, upper: int
) -> dict[str, Any]:
    return _scan(env, _request(env, reg, base, cut, upper))


def scanner_path(neon_binpath: Path) -> Path:
    """Use the same executable for the peer receipt and the WAL scan."""
    override = os.getenv("LTAP_WAL")
    if not override:
        return neon_binpath / "ltap_wal"
    if os.path.dirname(override):
        return Path(override).absolute()
    executable = shutil.which(override)
    if not executable:
        raise FileNotFoundError(f"LTAP_WAL executable not found on PATH: {override}")
    return Path(executable).absolute()


def _scan(env: NeonEnv, request: dict[str, Any] | list[dict[str, Any]]) -> dict[str, Any]:
    command = [str(scanner_path(env.neon_binpath))]
    if isinstance(request, list):
        command.append("--batch")
    result = subprocess.run(
        command,
        input=json.dumps(request),
        text=True,
        capture_output=True,
        timeout=15,
    )
    if result.returncode:
        raise ValueError(f"invalid WAL interval: {result.stderr}")
    return dict(json.loads(result.stdout))


def _checkpoint(cur: cursor, cut: int) -> int:
    cur.execute(
        """
        SELECT pg_last_wal_replay_lsn(),redo_lsn,next_xid
        FROM pg_control_checkpoint()
        WHERE pg_is_in_recovery() AND current_setting('transaction_read_only')='on'
          AND current_setting('transaction_isolation')='repeatable read'
          AND current_setting('neon.compute_mode')='static'
          AND current_setting('primary_conninfo')=''
          AND current_setting('recovery_target_lsn')::pg_lsn=%s::pg_lsn
    """,
        (str(Lsn(cut)),),
    )
    row = cur.fetchone()
    redo = _normalized(cut)
    if not row or any(int(Lsn(pos)) != redo for pos in row[:2]):
        raise ValueError(f"wrong static cut {row} at {cut}")
    epoch, low = map(int, row[2].split(":"))
    return (epoch << 32) | low


def reference_rows(env: NeonEnv, pos: int, *, branch: str = "main") -> list[tuple[int, str]]:
    """Independent whole-table control, never used to discover physical changes."""
    timeline = _timeline(env, branch)
    if _lease(env, pos, timeline) <= datetime.now(UTC):
        raise ValueError("expired reference lease")
    ep = env.endpoints.create_start(
        branch, lsn=Lsn(pos), config_lines=["max_prepared_transactions=16"]
    )
    try:
        with ep.cursor(autocommit=False) as cur:
            cur.connection.set_session(isolation_level="REPEATABLE READ", readonly=True)
            _checkpoint(cur, pos)
            cur.execute(
                "SELECT current_setting('neon.tenant_id'), current_setting('neon.timeline_id')"
            )
            if cur.fetchone() != (str(env.initial_tenant), str(timeline)):
                raise ValueError("wrong reference source")
            cur.execute("SELECT id, value FROM public.items ORDER BY id")
            return cur.fetchall()
    finally:
        ep.stop_and_destroy()


def _read(
    cur: cursor, reg: Registration, candidates: list[int] | None, plans: list[dict[str, Any]] | None
) -> Groups:
    name, pages = _relation(reg.name), reg.pages
    groups: Groups = {}
    if candidates is None:
        cur.execute(f"SELECT ctid,id,value FROM {name}")
        for tid, key, value in cur:
            group = int(tid.split(",")[0][1:]) // pages
            groups.setdefault(group, []).append((key, value))
        return groups
    cur.execute("SET LOCAL enable_seqscan=off")
    sql = f"SELECT id,value FROM {name} WHERE ctid >= %s::tid AND ctid < %s::tid"
    for group in sorted({b // pages for b in candidates}):
        bounds = (f"({group * pages},0)", f"({(group + 1) * pages},0)")
        if plans is not None:
            cur.execute(f"EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) {sql}", bounds)
            plan = cur.fetchall()[0][0][0]["Plan"]
            if plan["Node Type"] != "Tid Range Scan" or plan["Actual Loops"] != 1:
                raise ValueError("expected executed Tid Range Scan")
            plans.append(plan)
        cur.execute(sql, bounds)
        groups[group] = cur.fetchall()
    return groups


@dataclass
class Publication:
    state: State
    changes: dict[str, Any]
    groups: Groups
    plans: list[dict[str, Any]]
    oracle: list[tuple[int, str]] | None


def advance(
    env: NeonEnv,
    reg: Registration,
    publisher: Publisher,
    *,
    branch: str = "main",
    verify: bool = False,
    before_commit: Callable[[], None] | None = None,
) -> Publication | None:
    return _advance(env, reg, publisher, branch=branch, verify=verify, before_commit=before_commit)


def _advance(
    env: NeonEnv,
    reg: Registration,
    publisher: Publisher,
    *,
    branch: str = "main",
    verify: bool = False,
    before_commit: Callable[[], None] | None = None,
    event: _EventAttempt | None = None,
) -> Publication | None:
    if reg.source != publisher.source:
        raise ValueError("wrong registration")
    base = publisher.load()
    timeline = TimelineId(reg.identity[-1])
    if event is None:
        cut = _cut(env, reg, base.lsn if base else reg.marker[0], branch, base)
        if base and base.lsn == cut:
            return None
        expiry = _lease(env, cut, timeline)
        if expiry <= datetime.now(UTC):
            raise ValueError("expired cut lease")
    else:
        if branch != "main":
            raise ValueError("event requires the registered main branch")
        cut = event.check(env, reg, base)
    ep = env.endpoints.create_start(
        branch, lsn=Lsn(cut), config_lines=["max_prepared_transactions=16"]
    )
    plans: list[dict[str, Any]] = []
    oracle = None
    try:
        with ep.cursor(autocommit=False) as cur:
            cur.connection.set_session(isolation_level="REPEATABLE READ", readonly=True)
            anchor = _checkpoint(cur, cut)
            if _identity(cur, env, timeline, reg.name) != reg.identity:
                raise ValueError("heap identity changed")
            changes = _decode(env, reg, base, cut, anchor)
            groups = _read(
                cur, reg, changes["candidates"] if base else None, plans if verify else None
            )
            if verify:
                cur.execute("SET LOCAL enable_seqscan=on")
                cur.execute(f"SELECT id,value FROM {_relation(reg.name)} ORDER BY id")
                oracle = cur.fetchall()
    finally:
        ep.stop_and_destroy()

    def revalidate() -> None:
        if event is not None:
            event.check(env, reg, publisher.load())
        if before_commit:
            before_commit()
        if event is not None:
            return
        renewed = _lease(env, cut, timeline)
        _cut(env, reg, cut, branch, base)
        if min(expiry, renewed) <= datetime.now(UTC):
            raise ValueError("lost cut lease")

    state = publisher.publish(
        base, cut, changes["pending"], groups, anchor=anchor, after_upload=revalidate
    )
    return Publication(state, changes, groups, plans, oracle)
