"""Local, snapshot-scoped Arrow and DuckDB controls for the synthetic LTAP report."""

from __future__ import annotations

import io
import json
from importlib import import_module
from time import monotonic_ns
from typing import TYPE_CHECKING, Any

from fixtures.ltap import catch_up
from fixtures.ltap_guard import REPORT

if TYPE_CHECKING:
    from psycopg2.extensions import cursor

    from fixtures.neon_fixtures import Endpoint

CHUNK = 4096
PREAGG = """SELECT f.bucket, f.total * w.total
    FROM (SELECT bucket, sum(amount) AS total FROM public.fact GROUP BY bucket) f
    JOIN (SELECT bucket, sum(weight) AS total FROM public.weights GROUP BY bucket) w
    ON f.bucket=w.bucket ORDER BY f.bucket"""
FACT = "SELECT id,bucket,amount FROM public.fact"
WEIGHTS = "SELECT bucket,weight FROM public.weights"


def _snapshot(cur: cursor) -> str:
    cur.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
    cur.execute("""SELECT pg_current_snapshot()::text, pg_is_in_recovery(),
        current_setting('transaction_isolation'), current_setting('transaction_read_only'),
        current_user""")
    snapshot, recovery, isolation, readonly, role = cur.fetchall()[0]
    assert (
        snapshot
        and recovery
        and (isolation, readonly, role) == ("repeatable read", "on", "regular")
    )
    return str(snapshot)


def _extract(
    cur: cursor, queries: list[str], rows: int, timings: dict[str, Any], prefix: str = ""
) -> list[Any]:
    """Decode the fixture's fixed, non-null int4 layout, including all COPY framing."""
    import pyarrow as pa

    np = import_module("numpy")
    files = [io.BytesIO() for _ in queries]
    start = monotonic_ns()
    for query, buf in zip(queries, files, strict=True):
        # The psycopg2 type stub only models text COPY sinks.
        cur.copy_expert(f"COPY ({query}) TO STDOUT (FORMAT BINARY)", buf)  # type: ignore[arg-type]
    timings[prefix + "copy_ns"] = monotonic_ns() - start
    timings[prefix + "copy_bytes"] = sum(buf.tell() for buf in files)
    start = monotonic_ns()
    tables = []
    ordering_ns = 0
    for i, buf in enumerate(files):
        names = ["bucket", "weight"] if i else ["id", "bucket", "amount"]
        width, count = len(names), 1024 if i else rows
        data = buf.getbuffer()
        assert len(data) == 21 + count * (2 + 8 * width)
        assert data[:19] == b"PGCOPY\n\xff\r\n\0" + bytes(8) and data[-2:] == b"\xff\xff"
        dtype = [("n", ">i2"), ("fields", ">i4", (width, 2))]
        encoded = np.frombuffer(data, dtype=dtype, count=count, offset=19)
        assert (encoded["n"] == width).all() and (encoded["fields"][:, :, 0] == 4).all()
        values = encoded["fields"][:, :, 1]
        # COPY need not return heap rows in key order. Index immutable chunks by dense ID.
        before_order = monotonic_ns()
        order = (
            np.lexsort((values[:, 1], values[:, 0]))
            if i
            else np.argsort(values[:, 0], kind="stable")
        )
        ordering_ns += monotonic_ns() - before_order
        columns = []
        for col in range(width):
            arr = pa.array(values[:, col][order].astype(np.int32))
            columns.append(
                pa.chunked_array([arr.slice(pos, CHUNK) for pos in range(0, count, CHUNK)])
            )
        tables.append(pa.Table.from_arrays(columns, names=names))
    timings[prefix + "convert_ns"] = monotonic_ns() - start
    timings[prefix + "order_ns"] = ordering_ns
    return tables


def _query(kind: str, sql: str = REPORT) -> str:
    return sql.replace("public.fact", f"{kind}_fact AS fact").replace(
        "public.weights", f"{kind}_weights AS weights"
    )


def _register(db: Any, name: str, fact: Any, weights: Any) -> int:
    start = monotonic_ns()
    db.register(f"{name}_fact", fact)
    db.register(f"{name}_weights", weights)
    return monotonic_ns() - start


def _report(db: Any, sql: str, expected: list[tuple[int, int]]) -> int:
    start = monotonic_ns()
    rows = db.execute(sql).fetchall()
    elapsed = monotonic_ns() - start
    assert rows == expected
    return elapsed


def _benchmark(
    db: Any, kind: str, preagg: bool, expected: list[tuple[int, int]], limit: int
) -> dict[str, Any]:
    sql = _query(kind, PREAGG if preagg else REPORT)
    samples = [_report(db, sql, expected) for _ in range(4)]
    # Keep instrumented execution separate from all four timed executions.
    plan = json.loads(db.execute("EXPLAIN (ANALYZE, FORMAT JSON) " + sql).fetchall()[0][1])
    pending = list(plan["children"])
    scans, joins = [], []
    while pending:
        node = pending.pop()
        pending.extend(node["children"])
        if node["operator_type"] == "TABLE_SCAN":
            assert node["operator_name"].strip() == ("SEQ_SCAN" if kind == "ctas" else "ARROW_SCAN")
            scans.append(node["operator_cardinality"])
        if node["operator_type"] == "HASH_JOIN":
            joins.append(node["operator_cardinality"])
    assert sorted(scans) == [1024, limit] and joins == [32 if preagg else limit * 32]
    return dict(plan=plan, first_ns=samples[0], warm_ns=samples[1:], rows=expected)


def _apply(fact: Any, delta: Any) -> Any:
    """Only this fixture's two amount updates are supported."""
    import pyarrow as pa

    chunks = fact["amount"].chunks
    for key, bucket, amount in zip(
        delta["id"].to_pylist(),
        delta["bucket"].to_pylist(),
        delta["amount"].to_pylist(),
        strict=True,
    ):
        assert fact["id"][key - 1].as_py() == key and fact["bucket"][key - 1].as_py() == bucket
        chunk, offset = divmod(key - 1, CHUNK)
        updated = chunks[chunk].to_numpy().copy()
        updated[offset] = amount
        chunks[chunk] = pa.array(updated)
    return fact.set_column(2, "amount", pa.chunked_array(chunks))


def _refresh(
    db: Any,
    primary: Endpoint,
    replica: Endpoint,
    limit: int,
    fact: Any,
    weights: Any,
    expected: list[tuple[int, int]],
) -> dict[str, Any]:
    # The only writer supplies the changed keys. This is not a CDC implementation.
    keys = [1, limit // 2 + 1]
    result: dict[str, Any] = {"keys": keys}
    with primary.cursor() as writer, replica.cursor() as monitor:
        assert writer.connection.autocommit
        start = monotonic_ns()
        writer.execute(
            "UPDATE public.fact SET amount=mod(amount+1,97) WHERE id=ANY(%s) RETURNING id", (keys,)
        )
        result["update_ns"] = monotonic_ns() - start
        assert sorted(k for (k,) in writer.fetchall()) == keys
        start = monotonic_ns()
        result["target"] = str(catch_up(writer, monitor))
        result["replay_ns"] = monotonic_ns() - start

    with replica.cursor(user="regular") as cur:
        result["snapshot"] = _snapshot(cur)
        (delta,) = _extract(
            cur, [FACT + f" WHERE id IN (1,{keys[1]})"], len(keys), result, "delta_"
        )
        assert delta["id"].to_pylist() == keys
        result["delta_bytes"] = delta.nbytes
        start = monotonic_ns()
        refreshed = _apply(fact, delta)
        result["delta_apply_ns"] = monotonic_ns() - start
        result["delta_register_ns"] = _register(db, "delta", refreshed, weights)
        current = expected.copy()
        change = sum((k % 97 + 1) % 97 - k % 97 for k in keys) * 528
        assert change != 0 and current[1][0] == 1
        current[1] = (1, current[1][1] + change)
        result["delta_query_ns"] = _report(db, _query("delta"), current)
        rebuilt, new_weights = _extract(cur, [FACT, WEIGHTS], limit, result, "rebuild_")
        result["rebuild_register_ns"] = _register(db, "rebuilt", rebuilt, new_weights)
        result["rebuild_query_ns"] = _report(db, _query("rebuilt"), current)
        assert refreshed.equals(rebuilt) and weights.equals(new_weights)
        assert not fact.equals(rebuilt)
        cur.execute(PREAGG)
        assert cur.fetchall() == current
        cur.execute("COMMIT")
    # The previous image is still a valid immutable snapshot, stale at the new cut.
    _report(db, _query("arrow"), expected)
    result["rows"] = current
    return result


def measure_columns(
    primary: Endpoint, replica: Endpoint, limit: int, block: int, expected: list[tuple[int, int]]
) -> dict[str, Any]:
    """Time local reuse separately from the PostgreSQL execution and transport paths."""
    import duckdb
    import pyarrow as pa

    np = import_module("numpy")
    assert limit in (65536, 4194304) and 1 <= block <= 4
    result: dict[str, Any] = dict(
        duckdb=duckdb.__version__, pyarrow=pa.__version__, numpy=np.__version__
    )
    with replica.cursor(user="regular") as cur:
        result["snapshot"] = _snapshot(cur)
        fact, weights = _extract(cur, [FACT, WEIGHTS], limit, result)
        cur.execute(PREAGG)
        assert cur.fetchall() == expected
        cur.execute("COMMIT")
    ids = np.arange(1, limit + 1, dtype=np.int32)
    assert np.array_equal(fact["id"].to_numpy(), ids)
    assert np.array_equal(fact["bucket"].to_numpy(), ids % 32)
    assert np.array_equal(fact["amount"].to_numpy(), ids % 97)
    assert weights.to_pylist() == [
        dict(bucket=b, weight=w) for b in range(32) for w in range(1, 33)
    ]
    result["arrow_bytes"] = fact.nbytes + weights.nbytes
    with duckdb.connect(config={"threads": 2, "memory_limit": "256MB"}) as db:
        result["settings"] = db.execute(
            "SELECT current_setting('threads'), current_setting('memory_limit')"
        ).fetchall()[0]
        result["register_ns"] = _register(db, "arrow", fact, weights)
        start = monotonic_ns()
        for name in ("fact", "weights"):
            db.execute(f"CREATE TABLE ctas_{name} AS SELECT * FROM arrow_{name}")
        result["ctas_ns"] = monotonic_ns() - start
        # The slices share their initial allocation. Vary the batch count,
        # keeping the Arrow types and values unchanged.
        result["chunks"] = fact["amount"].num_chunks
        assert all(c.num_chunks == limit // CHUNK for c in fact.columns)
        start = monotonic_ns()
        flat = fact.combine_chunks()
        result["flatten_ns"] = monotonic_ns() - start
        assert all(c.num_chunks == 1 for c in flat.columns) and flat.equals(fact)
        result["flat_register_ns"] = _register(db, "flat", flat, weights)
        kinds = ("arrow", "ctas", "flat") if block % 2 else ("ctas", "arrow", "flat")
        result["queries"] = {
            kind + ("_preagg" if preagg else ""): _benchmark(db, kind, preagg, expected, limit)
            for preagg in (False, True)
            for kind in kinds
        }
        result["refresh"] = _refresh(db, primary, replica, limit, fact, weights, expected)
    return result
