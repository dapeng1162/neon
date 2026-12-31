"""Interleave commits and independent publication with one two-table read."""

from __future__ import annotations

import os
import time
from dataclasses import replace
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest
from fixtures import ltap_incremental as physical
from fixtures import ltap_source
from fixtures.common_types import Lsn
from fixtures.log_helper import log
from fixtures.ltap_fusion import Source, parquet, query
from fixtures.utils import wait_until

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from fixtures.ltap_fusion import Scan
    from fixtures.ltap_open_catalog import Catalog
    from fixtures.ltap_publish import Publisher, State
    from fixtures.neon_fixtures import Endpoint, NeonEnvBuilder
    from fixtures.remote_storage import MockS3Server
    from mypy_boto3_s3 import S3Client

pytestmark = pytest.mark.skipif(os.getenv("LTAP_PHASE4") != "1", reason="LTAP fusion probe")
target = ltap_source.target
A, B = "account_a", "account_b"
PAD = "x" * 150


@pytest.fixture
def accounts(
    neon_env_builder: NeonEnvBuilder,
    target: tuple[Catalog, Publisher],
    mock_s3_server: MockS3Server,
    mock_s3_client: S3Client,
    test_output_dir: Path,
) -> Iterator[tuple[Endpoint, Source, Source]]:
    from fixtures.ltap_open import NAME
    from fixtures.ltap_open_catalog import test_catalog

    neon_env_builder.safekeepers_enable_fsync = True
    env = neon_env_builder.init_start(
        initial_tenant_conf={
            "lsn_lease_length": "5m",
            "pitr_interval": "0s",
            "gc_period": "0s",
            "compaction_period": "0s",
        }
    )
    primary = env.endpoints.create_start(
        "main", config_lines=["fsync=on", "synchronous_commit=on", "max_prepared_transactions=16"]
    )
    for name in (A, B):
        primary.safe_psql(f"""
            CREATE TABLE {name} (id integer NOT NULL, value text NOT NULL)
              WITH (autovacuum_enabled=false,fillfactor=90);
            INSERT INTO {name} VALUES (1,'1000'),(0,'dup'),(0,'dup');
            INSERT INTO {name} SELECT i,repeat('x',150) FROM generate_series(2,1500) i;
            INSERT INTO {name} VALUES (0,'dup'),(0,'dup')
        """)
    a = physical.register(env, primary, name=A)
    b = physical.register(env, primary, name=B)
    _, first = target
    bucket = f"ltap-{uuid4().hex}"
    mock_s3_client.create_bucket(Bucket=bucket)
    directory = test_output_dir / B
    directory.mkdir()
    with test_catalog(directory, mock_s3_server, bucket) as catalog:
        second = replace(
            first,
            catalog=catalog.client,
            table_uuid=catalog.client.load_table(NAME).metadata.table_uuid,
            source=b.source,
            epoch=uuid4().hex,
        )
        yield primary, Source(a, replace(first, source=a.source)), Source(b, second)


def _publish(primary: Endpoint, source: Source) -> State:
    primary.safe_psql("SELECT pg_logical_emit_message(true,'ltap','publish')")
    ltap_source._wait(primary.env, primary)
    result = physical.advance(primary.env, source.reg, source.writer)
    assert result
    return result.state


def _expected(balance: int, *, moved: bool = False) -> list[tuple[int, str]]:
    return (
        [(0, "dup")] * 4
        + [(1, str(balance))]
        + [(i, "moved" if moved and i == 1200 else PAD) for i in range(2, 1501)]
    )


def _check(
    primary: Endpoint, cut: int, scans: dict[str, Scan], expected: dict[str, list[tuple[int, str]]]
) -> None:
    # Independent Static control. The reader has already stopped and returned.
    assert scans.keys() == expected.keys() == {A, B}
    ep = primary.env.endpoints.create_start(
        "main", lsn=Lsn(cut), config_lines=["max_prepared_transactions=16"]
    )
    try:
        with ep.cursor(autocommit=False) as cur:
            cur.connection.set_session(isolation_level="REPEATABLE READ", readonly=True)
            physical._checkpoint(cur, cut)
            for name, scan in scans.items():
                assert scan.base.lsn < cut
                assert set(scan.replacement) == {b // 8 for b in scan.candidates}
                assert scan.files == {
                    g: p for g, p in scan.base.files.items() if g not in scan.replacement
                }
                assert scan.files
                cur.execute(f"SELECT id,value FROM {name}")
                assert scan.rows == sorted(cur.fetchall()) == expected[name]
    finally:
        ep.stop_and_destroy()


def _second_transfer(primary: Endpoint) -> None:
    # Change an otherwise reusable group too, so refreshing the file map leaks a future row.
    primary.safe_psql("""
        UPDATE account_a SET value='850' WHERE id=1;
        UPDATE account_b SET value='1150' WHERE id=1;
        UPDATE account_a SET value='moved' WHERE id=1200;
        UPDATE account_b SET value='moved' WHERE id=1200
    """)


def _transfer(primary: Endpoint, first: Source, second: Source) -> None:
    with primary.cursor(autocommit=False) as tx:
        tx.execute("UPDATE account_a SET value='900' WHERE id=1")
        tx.execute(
            "UPDATE account_b SET value='1100' WHERE id=1 RETURNING pg_current_xact_id()::text"
        )
        xid = tx.fetchall()[0][0]
        bases = [_publish(primary, s) for s in (first, second)]
        assert bases[0].lsn < bases[1].lsn
        for source, base in zip((first, second), bases, strict=True):
            assert base.pending == {xid: [0]}
            table, state = source.pin()
            assert state == base
            assert sorted(parquet(table, base.files)) == _expected(1000)
        tx.connection.commit()

    def move_head(_deadline: int) -> None:
        _second_transfer(primary)
        newer = _publish(primary, second)
        assert not newer.pending and newer.lsn > bases[1].lsn
        assert any(newer.files[g] != p for g, p in bases[1].files.items() if g != 0)
        assert first.writer.load() == bases[0]

    cut, scans = query(primary, (first, second), move_head)
    assert list(scans) == [first.reg.name, second.reg.name]
    for scan, base in zip(scans.values(), bases, strict=True):
        assert scan.base == base
        assert scan.modified == [] and scan.candidates == [0]
        assert scan.replacement.keys() == {0}
    _check(primary, cut, scans, {A: _expected(900), B: _expected(1100)})
    later, fresh = query(primary, (first, second))
    assert later > fresh[second.reg.name].base.lsn > cut
    assert not fresh[second.reg.name].replacement
    assert fresh[first.reg.name].replacement
    _check(primary, later, fresh, {A: _expected(850, moved=True), B: _expected(1150, moved=True)})


def test_ltap_fusion_ab(accounts: tuple[Endpoint, Source, Source]) -> None:
    _transfer(*accounts)


def test_ltap_fusion_ba(accounts: tuple[Endpoint, Source, Source]) -> None:
    primary, a, b = accounts
    _transfer(primary, b, a)


def test_ltap_fusion_lag(accounts: tuple[Endpoint, Source, Source]) -> None:
    primary, a, b = accounts
    env = primary.env
    ps = env.pageserver.http_client()
    sources = (a, b)
    bases = {s.reg.name: _publish(primary, s) for s in sources}
    assert bases[A].lsn < bases[B].lsn and not any(base.pending for base in bases.values())

    # A connection timeout must never be mistaken for the complete-cut timeout.
    primary.default_options.update(connect_timeout=5, options="-cstatement_timeout=5s")
    with primary.cursor(autocommit=False) as tx:
        tx.execute("UPDATE account_a SET value='900' WHERE id=1")
        tx.execute("UPDATE account_b SET value='1100' WHERE id=1")
        tx.execute("SELECT pg_current_wal_insert_lsn()")
        precommit = Lsn(tx.fetchall()[0][0])
        ps.configure_failpoints(("walreceiver-after-ingest", "pause"))
        try:
            tx.connection.commit()
            tx.execute("SELECT pg_current_wal_flush_lsn()")
            flush = Lsn(tx.fetchall()[0][0])
            detail = ps.timeline_detail(env.initial_tenant, env.initial_timeline, timeout=3)
            last = Lsn(detail["last_record_lsn"])
            log.info(
                "Paused ingestion at %s, precommit %s, acknowledged flush %s",
                last,
                precommit,
                flush,
            )
            assert last <= precommit < flush
            started = time.monotonic()
            with pytest.raises(TimeoutError, match="no committed complete cut"):
                query(primary, sources)
            assert time.monotonic() - started >= 10
        finally:
            ps.configure_failpoints(("walreceiver-after-ingest", "off"))

    def move_both(_deadline: int) -> None:
        _second_transfer(primary)
        for source in sources:
            _publish(primary, source)

    cut, scans = query(primary, sources, move_both)
    assert cut >= int(flush)
    for name, scan in scans.items():
        assert scan.base == bases[name]
        assert scan.modified == scan.candidates == [0]
        assert scan.replacement.keys() == {0}
    _check(primary, cut, scans, {A: _expected(900), B: _expected(1100)})
    later, fresh = query(primary, sources)
    assert cut < fresh[A].base.lsn < fresh[B].base.lsn < later
    assert all(not scan.replacement for scan in fresh.values())
    _check(primary, later, fresh, {A: _expected(850, moved=True), B: _expected(1150, moved=True)})


def test_ltap_fusion_changes(accounts: tuple[Endpoint, Source, Source]) -> None:
    primary, a, b = accounts
    with primary.cursor(autocommit=False) as tx:
        tx.execute(
            "UPDATE account_b SET value='abort' WHERE id=1 RETURNING pg_current_xact_id()::text"
        )
        xid = tx.fetchall()[0][0]
        _publish(primary, a)
        assert _publish(primary, b).pending == {xid: [0]}
        tx.connection.rollback()

    # The first page has room for a short balance but cannot fit this larger inline row.
    new = primary.safe_psql_scalar(
        "UPDATE account_a SET value=repeat('z',1800) WHERE id=1 RETURNING ctid"
    )
    dest = int(new.split(",")[0][1:])
    assert dest >= 16
    # Erase exactly one complete group. Use its physical id boundaries only to parameterize the delete.
    ((lo, hi, count),) = primary.safe_psql("""SELECT min(id),max(id),count(*) FROM account_a
        WHERE ctid >= '(8,0)'::tid AND ctid < '(16,0)'::tid""")
    assert 2 < lo < hi < 1500 and count == hi - lo + 1
    primary.safe_psql(f"DELETE FROM account_a WHERE id BETWEEN {lo} AND {hi}")
    cut, scans = query(primary, (a, b))
    assert scans[B].modified == [] and scans[B].candidates == [0]
    assert scans[A].modified == sorted({0, dest, *range(8, 16)})
    assert scans[A].replacement[1] == [] and (2, PAD) in scans[A].replacement[0]
    assert scans[A].replacement[0].count((0, "dup")) == 2
    assert (1, "z" * 1800) in scans[A].replacement[dest // 8]
    expected = [(i, "z" * 1800 if i == 1 else v) for i, v in _expected(1000) if not lo <= i <= hi]
    _check(primary, cut, scans, {A: expected, B: _expected(1000)})


def test_ltap_fusion_failures(accounts: tuple[Endpoint, Source, Source]) -> None:
    primary, a, b = accounts
    env = primary.env
    env.storage_controller.pageserver_api().patch_tenant_config(
        env.initial_tenant, {"lsn_lease_length": "5s"}
    )
    old = _publish(primary, a)
    other = _publish(primary, b)
    primary.safe_psql("ALTER TABLE account_b RENAME TO old_b; CREATE TABLE account_b (LIKE old_b)")
    with pytest.raises(ValueError, match="heap identity changed"):
        query(primary, (a, b))
    primary.safe_psql("DROP TABLE account_b; ALTER TABLE old_b RENAME TO account_b")

    def expire(deadline: int) -> None:
        def expired() -> None:
            assert time.time_ns() // 1000 > deadline

        wait_until(expired, interval=0.1, timeout=15)

    with pytest.raises(ValueError, match="original read lease expired"):
        query(primary, (a, b), expire)

    # The failed reader may have renewed the lease. Wait past the actual latest grant before GC.
    last = physical._lease(env, old.lsn, env.initial_timeline)
    primary.safe_psql("UPDATE account_a SET value='changed' WHERE id=1")
    ltap_source._wait(env, primary)
    ps = env.pageserver.http_client()
    ps.timeline_checkpoint(env.initial_tenant, env.initial_timeline, wait_until_uploaded=True)
    expire(int(last.timestamp() * 1e6))
    ps.timeline_gc(env.initial_tenant, env.initial_timeline, 0)
    cutoff = ps.timeline_detail(env.initial_tenant, env.initial_timeline)["applied_gc_cutoff_lsn"]
    assert int(Lsn(cutoff)) > physical._normalized(old.lsn)
    with pytest.raises(ValueError, match="missing or expired event history"):
        query(primary, (a, b))
    assert a.writer.load() == old and b.writer.load() == other
