"""PG17 controls for reversible column groups and WAL summary coverage."""

from __future__ import annotations

import hashlib
import io
import os
import shutil
from typing import TYPE_CHECKING

import pytest
from fixtures.common_types import Lsn
from fixtures.log_helper import log
from fixtures.ltap_codec import BLOCK, decode, encode, tuples
from fixtures.neon_fixtures import VanillaPostgres
from fixtures.utils import wait_until

if TYPE_CHECKING:
    from fixtures.port_distributor import PortDistributor

pytestmark = pytest.mark.skipif(os.getenv("LTAP_PHASE4") != "1", reason="LTAP storage controls")


def _restore(groups: list[bytes], source: str, count: int, digest: bytes) -> bytes:
    if len(groups) != count:
        raise ValueError("missing block")
    image = b"".join(decode(data, source, block) for block, data in enumerate(groups))
    if hashlib.sha256(image).digest() != digest:
        raise ValueError("wrong file digest")
    return image


def test_ltap_codec(vanilla_pg: VanillaPostgres, port_distributor: PortDistributor) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    pg = vanilla_pg
    pg.configure(["autovacuum=off", "fsync=on", "wal_level=replica"])
    pg.start()
    query = "SELECT id,value FROM items ORDER BY id"
    # Read under the writer transaction before pruning can remove old versions.
    versions = pg.safe_psql("""
        CREATE TABLE items(id int PRIMARY KEY, value text NOT NULL);
        INSERT INTO items SELECT i,repeat(md5(i::text),5) FROM generate_series(-1,399) i;
        UPDATE items SET value='short' WHERE id=1;
        DELETE FROM items WHERE id=2;
        INSERT INTO items VALUES(400,repeat('z',10000)),
            (401,(SELECT string_agg(md5(i::text),'') FROM generate_series(1,500) i));
        SELECT id,value,pg_column_compression(value) FROM items ORDER BY id
    """)
    native = [(key, value) for key, value, _ in versions]
    assert any(key == 400 and compression is not None for key, _, compression in versions)
    ((system, heap, oid, version, size, toast),) = pg.safe_psql("""
        SELECT system_identifier,pg_relation_filepath(c.oid),c.oid,
               current_setting('server_version_num'),current_setting('block_size'),
               pg_relation_size(reltoastrelid)
        FROM pg_class c, pg_control_system() WHERE c.oid='items'::regclass
    """)
    assert (version, size) == ("170005", str(BLOCK)) and toast > 0
    source = f"{version}/{system}/{oid}/{heap}/main"
    pg.stop()

    path = pg.pgdatadir / heap
    assert not list(path.parent.glob(f"{path.name}.*"))  # one segment only
    original = path.read_bytes()
    count, tail = divmod(len(original), BLOCK)
    assert count > 1 and not tail
    digest = hashlib.sha256(original).digest()
    pages = [original[i : i + BLOCK] for i in range(0, len(original), BLOCK)]
    archive = pg.pgdatadir.parent / "physical"
    archive.mkdir()
    for block, page in enumerate(pages):
        (archive / f"{block:08X}.parquet").write_bytes(encode(page, source, block))

    def load() -> list[bytes]:
        return [group.read_bytes() for group in sorted(archive.glob("*.parquet"))]

    groups = load()
    log.info(
        "Physical group bytes=%d main=%d blocks=%d", sum(map(len, groups)), len(original), count
    )

    # Both old and new physical versions must survive the split. The last
    # page contains a TOAST pointer and must not enter inline analytics.
    with pytest.raises(ValueError, match="external"):
        tuples(pages[-1])
    keys = [
        key
        for data in groups
        for key in pq.ParquetFile(io.BytesIO(data)).read(columns=["id"]).column(0).to_pylist()
        if key is not None
    ]
    assert keys.count(1) == 2 and keys.count(2) == 1 and keys.count(401) == 1
    assert tuples(bytes(BLOCK)) == []
    assert decode(encode(bytes(BLOCK), source, 0), source, 0) == bytes(BLOCK)
    assert (-1, native[0][1]) in [t[-2:] for t in tuples(pages[0])]

    with pytest.raises(ValueError, match="page header"):
        tuples(b"x" * BLOCK)
    with pytest.raises(ValueError, match="size"):
        tuples(pages[0][:-1])
    with pytest.raises(ValueError, match="file digest"):
        _restore(groups, source, count, bytes(32))
    with pytest.raises(ValueError, match="missing"):
        _restore(groups[:-1], source, count, digest)
    with pytest.raises(ValueError, match="address"):
        _restore([groups[1], *groups[1:]], source, count, digest)
    with pytest.raises(ValueError, match="address"):
        decode(groups[0], source + "-other", 0)
    table = pq.ParquetFile(io.BytesIO(groups[0])).read()
    bad = io.BytesIO()
    pq.write_table(table.replace_schema_metadata({**table.schema.metadata, b"format": b"v2"}), bad)
    with pytest.raises(ValueError, match="format"):
        decode(bad.getvalue(), source, 0)
    bad = io.BytesIO()
    keys_in_block = table["id"].to_pylist()
    keys_in_block[0] += 1
    pq.write_table(table.set_column(3, "id", pa.array(keys_in_block, type=pa.int32())), bad)
    with pytest.raises(ValueError, match="digest"):
        decode(bad.getvalue(), source, 0)

    def clone(name: str) -> VanillaPostgres:
        dest = pg.pgdatadir.parent / name

        def exclude(directory: str, names: list[str]) -> list[str]:
            return [path.name] if os.fspath(path.parent) == directory else []

        shutil.copytree(pg.pgdatadir, dest, ignore=exclude)
        assert not (dest / heap).exists()
        image = _restore(load(), source, count, digest)
        assert image == original
        (dest / heap).write_bytes(image)
        return VanillaPostgres(dest, pg.pg_bin, port_distributor.get_port(), init=False)

    with clone("restored") as restored:
        restored.start()
        assert restored.safe_psql(query) == native
        with restored.cursor() as cur:
            cur.execute("SET enable_seqscan=off")
            sql = "SELECT value FROM items WHERE id=401"
            cur.execute("EXPLAIN (ANALYZE, FORMAT JSON) " + sql)
            plan = cur.fetchall()[0][0][0]["Plan"]
            assert plan["Node Type"] == "Index Scan" and plan["Actual Rows"] == 1
            cur.execute(sql)
            assert cur.fetchall() == [(native[-1][1],)]
            cur.execute("UPDATE items SET value='restored update' WHERE id=401")
        restored.stop()
        restored.start()
        assert restored.safe_psql(query) == [*native[:-1], (401, "restored update")]

    with clone("replayed") as replayed:
        pg.start()
        pg.safe_psql("UPDATE items SET value='at target' WHERE id=1")
        target = pg.safe_psql(query)
        restore_lsn = Lsn(pg.safe_psql_scalar("SELECT pg_create_restore_point('ltap_target')"))
        pg.safe_psql("UPDATE items SET value='after target' WHERE id=1")
        after_lsn = Lsn(pg.safe_psql_scalar("SELECT pg_current_wal_flush_lsn()"))
        assert pg.safe_psql(query) != target != native
        pg.stop()
        (replayed.pgdatadir / "recovery.signal").touch()
        replayed.configure(
            [
                f"restore_command='cp ../{pg.pgdatadir.name}/pg_wal/%f %p'",
                "recovery_target_name='ltap_target'",
                "recovery_target_action='promote'",
            ]
        )
        replayed.start()

        # pg_ctl can report ready as soon as hot standby accepts reads.
        def promoted() -> None:
            assert replayed.safe_psql_scalar("SELECT NOT pg_is_in_recovery()")

        wait_until(promoted, timeout=20, interval=0.2)
        replay_lsn = Lsn(replayed.safe_psql_scalar("SELECT pg_last_wal_replay_lsn()"))
        assert restore_lsn <= replay_lsn < after_lsn
        log.info("Restore point %s, replay %s, later commit %s", restore_lsn, replay_lsn, after_lsn)
        assert replayed.safe_psql(query) == target


def test_ltap_summaries(vanilla_pg: VanillaPostgres) -> None:
    pg = vanilla_pg
    pg.configure(["summarize_wal=on", "wal_level=replica", "autovacuum=off"])
    pg.start()
    pg.safe_psql("CREATE TABLE items(id int NOT NULL, value text NOT NULL)")

    def boundary() -> Lsn:
        pg.safe_psql("CHECKPOINT")
        return Lsn(pg.safe_psql_scalar("SELECT redo_lsn FROM pg_control_checkpoint()"))

    start = boundary()
    with pg.cursor(autocommit=False) as writer:
        writer.execute(
            "INSERT INTO items SELECT i,repeat('x',1000) FROM generate_series(1,100) i RETURNING (ctid::text::point)[0]::int"
        )
        changed = {r[0] for r in writer.fetchall()}
        assert len(changed) > 1
        pending = boundary()
        assert pg.safe_psql_scalar("SELECT count(*) FROM items") == 0
        writer.connection.commit()
    end = boundary()
    assert pg.safe_psql_scalar("SELECT count(*) FROM items") == 100

    def covered() -> None:
        assert pg.safe_psql_scalar(
            f"SELECT summarized_lsn >= '{end}'::pg_lsn FROM pg_get_wal_summarizer_state()"
        )

    wait_until(covered, timeout=20, interval=0.2)

    def references(left: Lsn, right: Lsn) -> set[int]:
        with pg.cursor() as cur:
            cur.execute(
                """SELECT tli,start_lsn,end_lsn FROM pg_available_wal_summaries()
                           WHERE start_lsn=%s AND end_lsn=%s""",
                (str(left), str(right)),
            )
            ((tli, a, b),) = cur.fetchall()
            filename = f"{tli:08X}{int(left):016X}{int(right):016X}.summary"
            size = (pg.pgdatadir / "pg_wal" / "summaries" / filename).stat().st_size
            assert size > 0
            cur.execute(
                """
                SELECT relblocknumber FROM pg_wal_summary_contents(%s,%s,%s)
                WHERE relfilenode=pg_relation_filenode('items')
                  AND reldatabase=(SELECT oid FROM pg_database WHERE datname=current_database())
                  AND reltablespace=1663 AND relforknumber=0 AND NOT is_limit_block
            """,
                (tli, a, b),
            )
            blocks = {row[0] for row in cur.fetchall()}
            log.info(
                "WAL summary %s WAL bytes=%s summary bytes=%s heap blocks=%s",
                filename,
                right - left,
                size,
                sorted(blocks),
            )
            return blocks

    assert references(start, pending) == changed
    assert references(pending, end) == set()
