"""Crash, writer fencing and exact S3 reachability under catalog leases."""

from __future__ import annotations

import json
import os
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
from typing import TYPE_CHECKING

import psycopg2
import pytest
from fixtures.log_helper import log
from fixtures.utils import wait_until

if TYPE_CHECKING:
    from concurrent.futures import Future
    from pathlib import Path

    from fixtures.ltap_direct import Image
    from fixtures.neon_fixtures import NeonEnvBuilder, VanillaPostgres
    from fixtures.port_distributor import PortDistributor

pytestmark = pytest.mark.skipif(os.getenv("LTAP_SERVICE") != "1", reason="LTAP service")


def test_ltap_service(
    neon_env_builder: NeonEnvBuilder,
    port_distributor: PortDistributor,
    test_output_dir: Path,
    vanilla_pg: VanillaPostgres,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from fixtures.ltap_objects import BUCKET
    from fixtures.ltap_service import Service, service_env

    with service_env(neon_env_builder, port_distributor, test_output_dir, vanilla_pg) as (
        primary,
        old,
    ):
        store = old.catalog
        worker = old.worker

        def keys() -> set[str]:
            with closing(store.client()) as s3:
                return {
                    obj["Key"]
                    for obj in s3.list_objects_v2(Bucket=BUCKET, Prefix=store.prefix).get(
                        "Contents", []
                    )
                }

        nodes = {
            "controller",
            *(f"PS-{ps.id}" for _, ps in worker.shards),
            *(f"SK-{sk.id}" for sk in worker.env.safekeepers),
        }

        def check_http(*, opening: bool) -> None:
            delta = store.calls - prior
            for name in nodes:
                assert delta[f"{name}-open"] == int(opening), delta
                assert delta[f"{name}-response"] > 1, delta

        prior = store.calls.copy()
        first = old.refresh()
        check_http(opening=True)
        assert first.stats["wal_scans"] == 1 and first.stats["reread_bytes"] == 0
        assert first.stats["wal_bytes"] > 0
        initial = keys()
        assert len(initial) == store.calls["PUT"] > 0
        store.publish(first, old.epoch, worker.check)
        with pytest.raises(ValueError, match="conflicting retry"):
            store.publish(replace(first, anchor=first.anchor + 1), old.epoch, worker.check)
        primary.safe_psql("UPDATE items SET value='second' WHERE id=0")
        proposal = worker.refresh(first, batch=True)

        def fail(image: Image) -> None:
            raise RuntimeError("abort after PUT")

        def unlocked(**kwargs: object) -> None:
            with store._db() as cur:
                cur.execute("SELECT head FROM ltap_state FOR UPDATE NOWAIT")
                assert cur.fetchone() == (first.cut,)

        with closing(store.client()) as transfer:
            transfer.meta.events.register("before-call.s3.PutObject", unlocked)
            with pytest.raises(RuntimeError, match="abort after PUT"):
                replace(store, _s3=transfer).publish(proposal, old.epoch, fail)
        assert store.head() == first and len(keys() - initial) == 2
        with monkeypatch.context() as patch:
            sweep = store.client()
            sweep.meta.events.register("before-call.s3.ListObjectsV2", unlocked)
            sweep.meta.events.register("before-call.s3.DeleteObject", unlocked)
            patch.setattr(store, "client", lambda: sweep)
            assert store.collect() == (0, 2)
        assert keys() == initial
        # Even a failed unpin on a dead session must preserve the business error.
        with store._session() as session, pytest.raises(RuntimeError, match="original error"):
            with session.pin(first.cut, ttl=0):
                assert session._conn is not None
                pid = session._conn.get_backend_pid()
                assert vanilla_pg.safe_psql(f"SELECT pg_terminate_backend({pid},5000)") == [(True,)]
                raise RuntimeError("original error")
        assert store.pin_count() == 1
        assert store.collect() == (0, 0) and store.pin_count() == 0
        # Once pinned, a second connection can read through a concurrent
        # state row lock, including the post-download lease check.
        reader = replace(store, calls=Counter())
        with store.pin(first.cut) as held, store._locked(), reader._session() as session:
            assert session.check(held) == first.cut
            assert session.read(held) == first
            assert reader.calls["GET"] == len(first.groups)
        with store.pin(first.cut) as short, closing(reader.client()) as transfer:

            def expire(**kwargs: object) -> None:
                if reader.calls["GET"] != len(first.groups) + 1:
                    return
                with store._locked() as (cur, _, _):
                    cur.execute(
                        "UPDATE ltap_pins SET expiry=clock_timestamp() WHERE token=%s", (short,)
                    )
                    assert cur.rowcount == 1

            transfer.meta.events.register("after-call.s3.GetObject", expire)
            with pytest.raises(ValueError, match="expired pin"):
                replace(reader, _s3=transfer).read(short)
            assert reader.calls["GET"] == 2 * len(first.groups)
        with store.pin(first.cut) as pin:
            # Kill the backend between committed transactions. This scope
            # must fail without replacing its connection or losing the pin.
            before = store.calls["CONNECT"]
            with store._session() as session:
                with session._locked() as (cur, _, _):
                    backend = cur.connection.get_backend_pid()
                assert vanilla_pg.safe_psql(f"SELECT pg_terminate_backend({backend},5000)") == [
                    (True,)
                ]
                with pytest.raises(psycopg2.Error):
                    session.check(pin)
            assert store.calls["CONNECT"] == before + 1
            assert store._conn is None
            before = store.calls["CONNECT"]
            prior = store.calls.copy()
            second = old.refresh()
            check_http(opening=False)
            assert store.calls["CONNECT"] == before + 2
            assert second.parent == first.cut
            assert (0, "second") in second.rows("items")
            assert store.collect() == (0, 0) and store.read(pin) == first
            assert initial <= keys()
            with (
                store.pin(first.cut, ttl=0) as expired,
                pytest.raises(ValueError, match="expired pin"),
            ):
                store.read(expired)
        # Both tables share the initial visible batch. Only the replaced
        # physical group loses its last reference.
        dead = set(first.groups.values()) - set(second.groups.values())
        assert len(dead) == 1
        assert store.collect() == (1, len(dead))
        assert len(initial - keys()) == len(dead) and store.head() == second
        with pytest.raises(ValueError, match="stale parent"):
            store.publish(proposal, old.epoch, worker.check)
        with closing(Service(worker, store)) as new:
            assert new.epoch > old.epoch
            primary.safe_psql("UPDATE peer SET value='third' WHERE id=1")
            with pytest.raises(ValueError, match="fenced writer"):
                old.refresh()
            third = new.refresh()
            assert third.parent == second.cut and (1, "third") in third.rows("peer")
            new.process.kill()
            new.process.join(5)
            assert new.process.exitcode is not None and new.process.exitcode < 0
            with pytest.raises(RuntimeError, match="publisher channel"):
                new.refresh()
            assert new.channel.closed
            with pytest.raises(ValueError, match="closed"):
                new.process.is_alive()
        vanilla_pg.stop()
        vanilla_pg.start()
        with closing(Service(worker, store)) as replacement:
            assert store.head() == third
            fourth = replacement.refresh()
            assert fourth.parent == third.cut and fourth.stats["pages"] == 0

            def sessions() -> set[int]:
                rows = primary.safe_psql(f"""
                    SELECT a.pid, a.state, a.xact_start,
                           EXISTS (SELECT FROM pg_locks l WHERE l.pid=a.pid AND l.granted)
                    FROM pg_stat_activity a
                    WHERE a.application_name='ltap-publisher-{replacement.process.pid}'
                """)
                assert all(
                    (state, start, locked) == ("idle", None, False)
                    for _, state, start, locked in rows
                ), rows
                return {pid for pid, *_ in rows}

            original = sessions()
            # One autocommit connection and two nested tree-lock sessions.
            assert len(original) == 3
            # Drop just the collector connection between the PG lock and
            # the S3 response. A successor can now publish while LIST runs.
            collector = replace(store, dsn=vanilla_pg.connstr(application_name="lost-gc"))
            victim = collector.client()
            primary.safe_psql("UPDATE items SET value='survivor' WHERE id=0")

            def disconnected(**kwargs: object) -> None:
                assert vanilla_pg.safe_psql("""
                    SELECT pg_terminate_backend(pid,5000) FROM pg_stat_activity
                    WHERE application_name='lost-gc' AND state='idle in transaction'
                """) == [(True,)]
                replacement.refresh()

            victim.meta.events.register("before-call.s3.ListObjectsV2", disconnected)
            with monkeypatch.context() as patch:
                patch.setattr(collector, "client", lambda: victim)
                with pytest.raises(psycopg2.Error):
                    collector.collect()
            survivor = store.head()
            assert survivor and survivor.parent == fourth.cut
            assert (0, "survivor") in survivor.rows("items")
            assert sessions() == original
            assert primary.safe_psql(f"SELECT pg_terminate_backend({min(original)},5000)") == [
                (True,)
            ]
            with pytest.raises(ValueError, match="(?i)connection|terminat|server closed"):
                replacement.refresh()

            def drained() -> None:
                assert not sessions()

            wait_until(drained)
            assert store.head() == survivor
            prior = store.calls.copy()
            resumed = replacement.refresh()
            check_http(opening=True)
            assert resumed.parent == survivor.cut and (0, "survivor") in resumed.rows("items")
            fresh = sessions()
            assert len(fresh) == 3 and fresh.isdisjoint(original)
            # Advance the head and sweep after publication but before the caller
            # can inspect the reply. Only the publisher's handoff pin protects it.
            receive = replacement.channel.recv_bytes
            other = replace(store, calls=Counter())

            def advance(maxlength: int) -> bytes:
                reply = receive(maxlength)
                previous = other.head()
                assert previous and other.pin_count() == 1
                next_image = worker.refresh(previous, batch=True)
                other.publish(next_image, replacement.epoch, worker.check)
                other.collect()
                assert other.head() == next_image
                return reply

            with monkeypatch.context() as patch:
                patch.setattr(replacement.channel, "recv_bytes", advance)
                with replacement.pinned_refresh() as (pinned, token):
                    assert other.read(token) == pinned and pinned.parent == resumed.cut
                    assert other.pin_count() == 1
            assert other.pin_count() == 0 and other.collect() == (1, 0)

            # Make a collector LIST the first new key while its writer has
            # neither installed the manifest nor locked the singleton row.
            parent = other.head()
            assert parent
            primary.safe_psql("UPDATE items SET value='in-flight' WHERE id=0")
            pending = worker.refresh(parent, batch=True)
            gc = replace(other, dsn=vanilla_pg.connstr(application_name="racing-gc"))
            with closing(other.client()) as upload, ThreadPoolExecutor(max_workers=1) as pool:
                sweeps: list[Future[tuple[int, int]]] = []

                def uploading(**kwargs: object) -> None:
                    if sweeps:
                        return
                    assert other.head() == parent
                    sweeps.append(pool.submit(gc.collect))

                    def waiting() -> None:
                        assert vanilla_pg.safe_psql("""
                            SELECT count(*) FROM pg_locks l JOIN pg_stat_activity USING (pid)
                            WHERE application_name='racing-gc'
                            AND locktype='advisory' AND NOT granted
                        """) == [(1,)]

                    wait_until(waiting, timeout=5, interval=0.05)

                upload.meta.events.register("after-call.s3.PutObject", uploading)
                replace(other, _s3=upload).publish(pending, replacement.epoch, worker.check)
                assert len(sweeps) == 1 and sweeps[0].result(timeout=10) == (0, 0)
            assert other.head() == pending
            with other.pin_head() as current:
                assert current is not None and other.read(current) == pending
            with other._db() as cur:
                cur.execute("UPDATE ltap_state SET version=1")
            with pytest.raises(ValueError, match="wrong catalog generation"):
                other.head()
            with other._db() as cur:
                cur.execute("UPDATE ltap_state SET version=2")

            from fixtures.ltap_service import MAX_REPLY, _decode_reply, _encode_reply

            large = _encode_reply({"calls": {"x" * 5000: 1}, "error": "test"})
            assert 4096 < len(large) <= MAX_REPLY and _decode_reply(large)["error"] == "test"
            for bad in (b"[]", b'{"calls":[]}', b'{"calls":{},"cut":"1","token":"bad"}'):
                with pytest.raises(ValueError):
                    _decode_reply(bad)
            oversized = _encode_reply({"calls": {"x" * MAX_REPLY: 1}})
            assert len(oversized) <= MAX_REPLY and "error" in json.loads(oversized)
        assert store.pin_count() == 0
        with store._locked() as (cur, _, head):
            _, refs = store._manifest(cur, head)
        key, size, _ = next(iter(refs.values()))
        with closing(store.client()) as s3:
            s3.put_object(Bucket=BUCKET, Key=key, Body=bytes(size))
        with pytest.raises(ValueError, match="corrupt object"):
            store.head()
        assert store.calls["DELETE"] == 2 + len(dead) and store.calls["GET"] > 0
        log.info("physical object requests %s", store.calls)
