"""Cooperative sharded PG17 source for the bounded full-copy experiment."""

from __future__ import annotations

import json
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING

from fixtures.neon_fixtures import tenant_get_shards

if TYPE_CHECKING:
    from collections.abc import Iterator

    from psycopg2.extensions import cursor

    from fixtures.neon_fixtures import Endpoint

MAX_ROWS = 120_000
MAX_BYTES = 64 << 20


@dataclass(frozen=True)
class Source:
    primary: Endpoint
    name: str
    evolved: bool = False

    def __post_init__(self) -> None:
        if self.name not in ("items", "peer"):
            raise ValueError("unsupported source")

    def placement(self) -> list[tuple[str, int, int]]:
        env = self.primary.env
        tenant = env.initial_tenant
        shards = tenant_get_shards(env, tenant)
        if (
            {s.shard_number for s, _ in shards} != {0, 1}
            or len({p.id for _, p in shards}) != 2
            or len(shards) != 2
        ):
            raise ValueError("expected two distinct Pageservers")
        placement = []
        for shard, server in shards:
            location = server.http_client().tenant_get_location(shard)
            generation = location["generation"]
            if (
                shard.tenant_id != tenant
                or shard.shard_count != 2
                or location["mode"] != "AttachedSingle"
                or location["shard_count"] != 2
                or location["shard_stripe_size"] != 1
                or not generation
                or env.storage_controller.inspect(shard) != (generation, server.id)
            ):
                raise ValueError("unstable shard placement")
            placement.append((str(shard), server.id, generation))
        return sorted(placement)

    @contextmanager
    def locked(self, *, ddl: bool = False) -> Iterator[cursor]:
        # ACCESS SHARE cannot exclude ATTACH. All tree DDL takes this exclusive
        # session lock. Acquire it in autocommit before the export snapshot.
        lock = "pg_try_advisory_lock" if ddl else "pg_try_advisory_lock_shared"
        with self.primary.cursor(options="-cstatement_timeout=15s") as cur:
            cur.execute(f"SELECT {lock}(331105, %s)", (int(self.name == "peer"),))
            if cur.fetchall() != [(True,)]:
                raise RuntimeError("tree busy")
            cur.connection.set_session(
                isolation_level="REPEATABLE READ", readonly=not ddl, autocommit=False
            )
            yield cur

    def identity(self, cur: cursor) -> tuple[str, int]:
        name = self.name
        cur.execute(f"LOCK public.{name}, public.{name}_progress IN ACCESS SHARE MODE")
        cur.execute(f"""
            SELECT current_setting('neon.tenant_id'),current_setting('neon.timeline_id'),
                   d.oid, p.oid, p.relfilenode, v.version
            FROM pg_database d, pg_class p, public.{name}_progress v
            WHERE d.datname=current_database() AND NOT pg_is_in_recovery()
              AND current_setting('server_encoding')='UTF8'
              AND current_setting('server_version_num')='170005'
              AND p.oid='public.{name}_progress'::regclass AND p.relkind='r'
              AND p.relpersistence='p' AND NOT p.relrowsecurity
              AND NOT p.relhassubclass AND NOT p.relispartition
              AND p.relnatts=1 AND pg_typeof(v.version)='bigint'::regtype
            """)
        (source,) = cur.fetchall()
        env = self.primary.env
        if source[:2] != (str(env.initial_tenant), str(env.initial_timeline)) or not (
            type(source[-1]) is int and source[-1] >= 0
        ):
            raise ValueError("invalid source or progress")
        cur.execute(f"""
            SELECT c.oid,c.relfilenode,pg_get_expr(c.relpartbound,c.oid),
                   pg_get_partkeydef(c.oid),c.relkind,c.relispartition,c.relowner,
                   c.relpersistence='p' AND NOT c.relrowsecurity AND NOT c.relhasrules
                   AND NOT c.relhastriggers AND c.reltablespace=0
                   AND (c.relkind='p' OR c.relam=(SELECT oid FROM pg_am WHERE amname='heap'))
            FROM pg_partition_tree('public.{name}') t JOIN pg_class c ON c.oid=t.relid
            ORDER BY t.level,pg_get_expr(c.relpartbound,c.oid)""")
        tree = cur.fetchall()
        if (
            len(tree) != 3
            or tree[0][2:6] != (None, "RANGE (id)", "p", False)
            or {r[2] for r in tree[1:]}
            != {"FOR VALUES FROM (MINVALUE) TO (25000)", "FOR VALUES FROM (25000) TO (MAXVALUE)"}
            or any(r[4:6] != ("r", True) for r in tree[1:])
            or not all(r[-1] for r in tree)
        ):
            raise ValueError("unsupported partition tree")
        cur.execute(
            """
            SELECT a.attrelid, a.attnum,a.attname,a.atttypid,
                   a.attnotnull AND NOT a.attisdropped AND a.attgenerated='' AND a.attidentity='',
                   pg_get_expr(d.adbin,d.adrelid)
            FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
            WHERE a.attrelid=ANY(%s) AND a.attnum>0 ORDER BY a.attrelid,a.attnum
            """,
            ([r[0] for r in tree],),
        )
        fields: list[tuple[int, str, int, bool, str | None]] = [
            (1, "id", 23, True, None),
            (2, "value", 25, True, None),
        ]
        if self.evolved:
            fields.append((3, "rating", 23, True, "7"))
        if cur.fetchall() != [(r[0], *f) for r in sorted(tree) for f in fields]:
            raise ValueError("unsupported source schema")
        return json.dumps([source[:-1], tree, fields]), source[-1]

    def check_size(self, cur: cursor) -> int:
        # Measure the entire input under the same snapshot before fetching
        # even one potentially oversized text datum across the wire.
        fixed = 8 if self.evolved else 4
        cur.execute(f"""SELECT count(*), coalesce(sum({fixed}::bigint + octet_length(value)),0)
                        FROM public.{self.name}""")
        ((count, size),) = cur.fetchall()
        if count > MAX_ROWS or size > MAX_BYTES:
            raise ValueError("image exceeds full-copy limits")
        return int(count)
