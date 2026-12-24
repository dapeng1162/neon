"""Qualify bounded full copies on two Pageservers and a real DuckDB REST reader."""

from __future__ import annotations

import json
import os
import pickle
import reprlib
import time
from contextlib import ExitStack
from copy import copy, deepcopy
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import pytest
import requests
from fixtures.ltap import Rows, VisibilityProbe
from fixtures.neon_fixtures import tenant_get_shards, wait_for_last_flush_lsn

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from fixtures.ltap_scale import FullCopy, Image
    from fixtures.ltap_scale_source import Source
    from fixtures.neon_fixtures import Endpoint, NeonEnvBuilder
    from fixtures.remote_storage import MockS3Server
    from mypy_boto3_s3 import S3Client

pytestmark = pytest.mark.skipif(os.getenv("LTAP_PHASE4") != "1", reason="LTAP scale qualification")


def _check_read(result: tuple[int, Rows], snapshot: int, expected: Rows) -> None:
    actual_snapshot, rows = result
    assert actual_snapshot == snapshot
    if len(rows) != len(expected):
        raise AssertionError(f"expected {len(expected)} rows, got {len(rows)}")
    # Avoid generating a quadratic pytest diff of the entire ordered bag.
    for position, (actual, wanted) in enumerate(zip(rows, expected, strict=True), start=1):
        if actual != wanted:
            raise AssertionError(
                f"row {position} differs, expected {reprlib.repr(wanted)}, got {reprlib.repr(actual)}"
            )


@dataclass
class Lab:
    primary: Endpoint
    stack: ExitStack
    root: Path
    s3: MockS3Server
    client: S3Client
    probes: dict[str, VisibilityProbe] = field(default_factory=dict)
    bootstrap: dict[str, Any] = field(default_factory=dict)

    def seed(self, name: str, count: int) -> Source:
        from fixtures.ltap_scale_source import Source

        source = Source(self.primary, name)
        with source.locked(ddl=True) as cur:
            cur.execute(f"""
                CREATE TABLE {name}(id integer NOT NULL, value text NOT NULL) PARTITION BY RANGE(id);
                CREATE TABLE {name}_lo PARTITION OF {name} FOR VALUES FROM (MINVALUE) TO (25000);
                CREATE TABLE {name}_hi PARTITION OF {name} FOR VALUES FROM (25000) TO (MAXVALUE);
                CREATE TABLE {name}_progress(version bigint NOT NULL);
                INSERT INTO {name}_progress VALUES(0);
                INSERT INTO {name} SELECT i/2, 'v'||(i/2)||'/'||CASE WHEN (i/2)%3=0 THEN i%2 ELSE 0 END
                    FROM generate_series(0,{count - 1}) i""")
            cur.connection.commit()
        return source

    def new(self, source: Source) -> FullCopy:
        from fixtures.ltap_scale import FullCopy

        return FullCopy(self.stack, self.root, self.s3, self.client, source)

    def start(self, source: Source, count: int) -> FullCopy:
        rows = [(i // 2, f"v{i // 2}/{i % 2 if i // 2 % 3 == 0 else 0}") for i in range(count)]
        self.probes[source.name] = VisibilityProbe(source.name, rows)
        start = time.monotonic_ns()
        owner = self.new(source)
        first = owner.publish()
        assert first.version == 0
        self.check(owner, first)
        self.bootstrap[source.name] = dict(
            rows=count,
            files=len(first.files),
            elapsed_ns=time.monotonic_ns() - start,
            placement=owner.placement,
        )
        return owner

    def change(self, source: Source, sql: str, rows: Rows, *, ddl: bool = False) -> None:
        with source.locked(ddl=True) if ddl else self.primary.cursor(autocommit=False) as cur:
            cur.execute(sql)
            cur.execute(f"UPDATE {source.name}_progress SET version=version+1 RETURNING version")
            ((version,),) = cur.fetchall()
            cur.connection.commit()
            self.probes[source.name].commit(version, rows, time.monotonic_ns())

    def check(self, owner: FullCopy, image: Image) -> None:
        probe = self.probes[owner.source.name]
        with owner.reader() as read:
            snapshot, rows = read("fresh")
            observed = time.monotonic_ns()
            _check_read((snapshot, rows), image.snapshot, sorted(probe.expected[image.version]))
            probe.observe(image.version, rows, observed)
        assert any(
            {"type": "assert-table-uuid", "uuid": str(owner.uuid)} in post
            and {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": image.parent}
            in post
            for post in owner.catalog.posts
        )


@pytest.fixture
def lab(
    neon_env_builder: NeonEnvBuilder,
    mock_s3_server: MockS3Server,
    mock_s3_client: S3Client,
    test_output_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[Lab]:
    monkeypatch.setenv("AWS_REQUEST_CHECKSUM_CALCULATION", "WHEN_REQUIRED")
    monkeypatch.setenv("AWS_RESPONSE_CHECKSUM_VALIDATION", "WHEN_REQUIRED")
    neon_env_builder.num_pageservers = 2
    env = neon_env_builder.init_start(
        initial_tenant_shard_count=2, initial_tenant_shard_stripe_size=1
    )
    with ExitStack() as stack:
        case = Lab(
            env.endpoints.create_start("main"),
            stack,
            test_output_dir,
            mock_s3_server,
            mock_s3_client,
        )
        try:
            yield case
        finally:
            now = time.monotonic_ns()
            reports = {k: p.report(now) for k, p in case.probes.items()}
            (test_output_dir / "visibility.json").write_text(
                json.dumps(dict(bootstrap=case.bootstrap, tables=reports), indent=2) + "\n"
            )
            for probe in case.probes.values():
                probe.require_complete(now)


def test_ltap_scale_export(lab: Lab) -> None:
    primary = lab.primary
    env = primary.env
    shards = tenant_get_shards(env, env.initial_tenant)

    def sizes() -> list[int]:
        return [p.http_client().tenant_status(s)["current_physical_size"] for s, p in shards]

    before = sizes()
    source = lab.seed("items", 100_000)
    wait_for_last_flush_lsn(env, primary, env.initial_tenant, env.initial_timeline)
    for shard, server in shards:
        server.http_client().timeline_checkpoint(shard, env.initial_timeline)
    assert len(shards) == 2 and all(a > b for a, b in zip(sizes(), before, strict=True))
    assert primary.safe_psql("SELECT count(*) FROM items GROUP BY tableoid ORDER BY 1") == [
        (50_000,),
        (50_000,),
    ]
    with source.locked(ddl=True), pytest.raises(RuntimeError, match="tree busy"):
        lab.new(source)
    owner = lab.start(source, 100_000)
    probe = lab.probes["items"]
    initial = probe.expected[0]
    first = owner.head
    assert first and len(first.files) > 1
    with owner.reader() as pin:
        _check_read(pin("open"), first.snapshot, initial)
        # Move ten thousand rows into a leaf that already has these ids.
        moved = sorted((i + 30000, "moved/" + v) if i < 5000 else (i, v) for i, v in initial)
        lab.change(
            source, "UPDATE items SET id=id+30000,value='moved/'||value WHERE id<5000", moved
        )
        assert primary.safe_psql("SELECT count(*) FROM items GROUP BY tableoid ORDER BY 1") == [
            (40_000,),
            (60_000,),
        ]

        def commit_between_reads() -> None:
            # No count change. At READ COMMITTED the cursor would export the
            # new values with the previously read progress row.
            later = [(i, "late/" + v) if 30000 <= i < 35000 else (i, v) for i, v in moved]
            lab.change(
                source,
                "UPDATE items SET value='late/'||value WHERE id>=30000 AND id<35000",
                later,
            )
            assert primary.safe_psql_scalar("SELECT version FROM items_progress") == 2

        def check_ddl() -> None:
            with pytest.raises(RuntimeError, match="tree busy"), source.locked(ddl=True):
                pytest.fail("DDL entered during an export")

        prior = owner.publish(before_scan=commit_between_reads, staged=check_ddl)
        assert prior.version == 1 and len(probe.samples) == 2
        lab.check(owner, prior)
        assert probe.samples[1].observed_ns is None
        latest = owner.publish()
        assert latest.version == 2 and latest.parent == prior.snapshot
        lab.check(owner, latest)
        _check_read(pin("close"), first.snapshot, initial)

    # Out-of-envelope initialization must leave the catalog empty.
    peer = lab.seed("peer", 120_001)
    blocked = lab.new(peer)
    with pytest.raises(ValueError, match="full-copy limits"):
        blocked.publish()
    with peer.locked(ddl=True) as cur:
        cur.execute(
            "DELETE FROM peer; INSERT INTO peer SELECT i,repeat('x',1048576) FROM generate_series(1,65) i"
        )
        cur.execute("UPDATE peer_progress SET version=1")
        cur.connection.commit()
    with pytest.raises(ValueError, match="full-copy limits"):
        blocked.publish()
    assert not blocked.catalog.posts and blocked.head is None


def test_ltap_scale_evolution(lab: Lab) -> None:
    source = lab.seed("items", 300)
    previous = lab.start(source, 300)
    probe = lab.probes["items"]
    initial = probe.expected[0]
    assert previous.head
    with previous.reader() as pin:
        _check_read(pin("open"), previous.head.snapshot, initial)
        evolved = [(*r, 7) for r in initial]
        lab.change(
            source,
            "ALTER TABLE items ADD COLUMN rating integer NOT NULL DEFAULT 7",
            evolved,
            ddl=True,
        )
        with pytest.raises(ValueError, match="unsupported source schema"):
            previous.publish()
        successor = lab.new(replace(source, evolved=True))
        assert successor.uuid != previous.uuid
        lab.check(successor, successor.publish())
        lab.change(
            successor.source,
            "INSERT INTO items VALUES(32000,'new',9),(32000,'new',DEFAULT)",
            [*evolved, (32000, "new", 7), (32000, "new", 9)],
        )
        lab.check(successor, successor.publish())
        _check_read(pin("close"), previous.head.snapshot, initial)
        assert len(previous.catalog.posts) == 1


def test_ltap_scale_isolation(lab: Lab) -> None:
    from fixtures.ltap_open_reader import native_reader
    from pyiceberg.exceptions import ServiceUnavailableError

    a = lab.start(lab.seed("items", 64), 64)
    b = lab.start(lab.seed("peer", 64), 64)
    assert a.uuid != b.uuid
    changed = [(i, "changed") for i, _ in lab.probes["items"].expected[0]]
    peer = [(i, "peer") for i, _ in lab.probes["peer"].expected[0]]
    lab.change(a.source, "UPDATE items SET value='changed'", changed)
    probe = lab.probes["items"]
    probe.unavailable(time.monotonic_ns())
    a.catalog.unavailable = True
    try:
        with pytest.raises(ServiceUnavailableError, match="offline"):
            a.publish()
        lab.change(b.source, "UPDATE peer SET value='peer'", peer)
        lab.check(b, b.publish())
        assert probe.visible == 0 and len(a.catalog.posts) == 1
    finally:
        a.catalog.unavailable = False
    a.catalog.lose_response = True
    with pytest.raises(requests.ConnectionError):
        a.publish()
    assert not a.catalog.lose_response
    confirmed = a.reconcile()
    lab.check(a, confirmed)
    assert a.publish() == confirmed and len(a.catalog.posts) == 2
    assert probe.outages and probe.outages[0][1] is not None
    assert b.head
    checks = [(a.catalog, confirmed.snapshot, changed), (b.catalog, b.head.snapshot, peer)]
    for owner in (a, b):
        owner.abandon()
        for action in (owner.publish, owner.collect, owner.reconcile):
            with pytest.raises(RuntimeError, match="owner lost"):
                action()
        with pytest.raises(RuntimeError, match="owner lost"), owner.reader():
            pytest.fail("abandoned owner admitted a reader")
    lab.primary.stop()
    for catalog, snapshot, rows in checks:
        with native_reader(catalog, bags=True) as read:
            _check_read(read("fresh"), snapshot, rows)


def test_ltap_scale_maintenance(lab: Lab, monkeypatch: pytest.MonkeyPatch) -> None:
    from fixtures.ltap_open import NAME

    owner = lab.start(lab.seed("items", 10_000), 10_000)
    for duplicate in (copy, deepcopy, pickle.dumps):
        with pytest.raises(TypeError, match="cannot copy or serialize"):
            duplicate(owner)
    first = owner.head
    assert first and len(first.files) == 2
    catalog = owner.catalog
    io = catalog.client.load_table(NAME).io
    foreign = f"{owner.location}/data/{uuid4().hex}.parquet"
    with io.new_output(foreign).create() as stream:
        stream.write(b"foreign")

    def interrupted() -> None:
        with pytest.raises(RuntimeError, match="table busy"):
            owner.collect()
        with pytest.raises(RuntimeError, match="table busy"):
            owner.publish()
        raise InterruptedError("stopped")

    with pytest.raises(InterruptedError):
        owner.publish(compact=True, staged=interrupted)
    assert owner.head == first and len(catalog.posts) == 1
    with owner.reader() as pin:
        original = pin("open")
        _check_read(original, first.snapshot, lab.probes["items"].expected[0])
        catalog.lose_response = True
        with pytest.raises(requests.ConnectionError):
            owner.publish(compact=True)
        pending = owner.pending
        assert pending and pending.version == first.version
        with monkeypatch.context() as patch:
            patch.setattr(owner, "pending", replace(pending, attempt=first.attempt))
            with pytest.raises(ValueError, match="unconfirmed publication"):
                owner.reconcile()
        compact = owner.reconcile()
        assert compact.version == first.version and compact.parent == first.snapshot
        assert compact.attempt != first.attempt and len(compact.files) == 1
        assert compact.digest == first.digest and not compact.files & first.files
        lab.check(owner, compact)
        with pytest.raises(RuntimeError, match="table busy"):
            owner.collect()
        with pytest.raises(RuntimeError, match="table busy"):
            owner.abandon()
        _check_read(pin("close"), *original)
    assert len(catalog.client.load_table(NAME).snapshots()) == 2
    with monkeypatch.context() as patch:
        patch.setattr(owner, "uuid", uuid4())
        with pytest.raises(ValueError, match="unexpected destination"):
            owner.collect()

    def data_objects() -> set[str]:
        listing = lab.client.list_objects_v2(Bucket=owner.bucket)
        assert not listing["IsTruncated"]
        return {obj["Key"] for obj in listing["Contents"] if obj["Key"].endswith(".parquet")}

    objects = data_objects()
    assert len(objects) == 5  # two old files, orphan, compacted file, foreign object
    catalog.lose_response = True
    with pytest.raises(requests.ConnectionError):
        owner.collect()
    assert not catalog.lose_response
    assert [s.snapshot_id for s in catalog.client.load_table(NAME).snapshots()] == [
        compact.snapshot
    ]
    assert data_objects() == objects
    with pytest.raises(RuntimeError, match="unresolved catalog"):
        owner.publish()
    with pytest.raises(RuntimeError, match="unresolved catalog"), owner.reader():
        pytest.fail("reader admitted before resolving expiration")
    with pytest.raises(InterruptedError):
        owner.collect(before_delete=interrupted)
    assert len(catalog.client.load_table(NAME).snapshots()) == 1
    assert data_objects() == objects
    removed = owner.collect()
    assert first.files < removed and len(removed) == 3
    assert not any(io.new_input(path).exists() for path in removed)
    assert all(io.new_input(path).exists() for path in {*compact.files, foreign})
    lab.check(owner, compact)
    lab.change(owner.source, "DELETE FROM items", [])
    empty = owner.publish()
    assert owner.collect() == compact.files
    assert all(io.new_input(path).exists() for path in {*empty.files, foreign})
    lab.check(owner, empty)

    def timeout(*args: Any, **kwargs: Any) -> None:
        raise requests.Timeout("unknown commit status")

    # No acknowledgement of the POST. Even a GET of the old head does
    # not prove the request cannot complete later.
    with monkeypatch.context() as patch:
        patch.setattr(catalog.client, "commit_table", timeout)
        lab.change(owner.source, "INSERT INTO items VALUES(1,'a')", [(1, "a")])
        with pytest.raises(requests.Timeout):
            owner.publish()
    with pytest.raises(ValueError, match="unexpected destination"):
        owner.reconcile()
    for action in (owner.collect, owner.publish):
        with pytest.raises(RuntimeError, match="unresolved catalog"):
            action()
    # Abandon this owner and rebuild rather than retry an uncertain POST.
    owner.abandon()
    rebuilt = lab.new(owner.source)
    assert rebuilt.uuid != owner.uuid
    lab.check(rebuilt, rebuilt.publish())
