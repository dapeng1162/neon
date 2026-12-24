"""Serial publisher and independent Iceberg readers for the coexistence matrices."""

from __future__ import annotations

import hashlib
import json
import time
from dataclasses import asdict, replace
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
from performance.test_ltap_publish import CHANGE, DECODE, _by_key, _export

from fixtures import ltap_incremental as physical
from fixtures.common_types import Lsn, TimelineId
from fixtures.ltap import Rows, VisibilityProbe
from fixtures.ltap_open import NAME
from fixtures.ltap_open_catalog import test_catalog
from fixtures.ltap_open_reader import native_reader
from fixtures.ltap_publish import Publisher, State

if TYPE_CHECKING:
    from collections.abc import Callable
    from contextlib import ExitStack

    import pytest
    from mypy_boto3_s3 import S3Client
    from psycopg2.extensions import cursor

    from fixtures.neon_fixtures import Endpoint, NeonEnv
    from fixtures.remote_storage import MockS3Server

PAGES = {"P": 8, "Q": 32, "R": 128, "Y": 32, "I": 8, "J": 8}
SLOT = "SELECT datoid,confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='ltap_control'"


def traffic() -> int:
    """Read TX bytes from the caller's own network namespace."""
    (fields,) = [
        line.split()
        for line in Path("/proc/net/dev").read_text().splitlines()
        if line.lstrip().startswith("lo:")
    ]
    return int(fields[9])


def _observed(
    observation: tuple[int, list[tuple[int, str]]], state: State, expected: dict[int, str]
) -> dict[str, Any]:
    snapshot, rows = observation
    assert snapshot == state.snapshot_id and rows == sorted(expected.items())
    return dict(
        snapshot=snapshot,
        rows=len(rows),
        sha256=hashlib.sha256(json.dumps(rows).encode()).hexdigest(),
    )


class _Staged(Exception):
    """The last reversible point before the catalog transaction commits."""


class VisibilityLog:
    """The writer and the reader use separate lists and never wait on each other."""

    def __init__(self) -> None:
        self.commits: list[tuple[int, list[int], str]] = []
        self.observations: list[tuple[int, Rows]] = []
        self.failed_ns: int | None = None

    def save(self, directory: Path, initial: dict[int, str]) -> None:
        # Join the two workers first. Even a failed capture can be followed
        # by more successful writes that never reach the consumer.
        rows = initial.copy()
        probe = VisibilityProbe("items", sorted(rows.items()))
        actions: list[tuple[int, Callable[[], None]]] = []
        for version, (ack, keys, value) in enumerate(self.commits, 1):
            rows.update(dict.fromkeys(keys, value))
            actions.append((ack, partial(probe.commit, version, sorted(rows.items()), ack)))
        for version, (observed, actual) in enumerate(self.observations, 1):
            actions.append((observed, partial(probe.observe, version, actual, observed)))
        if self.failed_ns is not None:
            actions.append((self.failed_ns, partial(probe.unavailable, self.failed_ns)))
        for _, record in sorted(actions, key=lambda item: item[0]):
            record()
        report = probe.report(time.monotonic_ns())
        (directory / "visibility.json").write_text(json.dumps(report, indent=2) + "\n")


class _Historical:
    """D keeps one confirmed static endpoint and one unconfirmed candidate."""

    def __init__(
        self,
        stack: ExitStack,
        env: NeonEnv,
        reg: physical.Registration,
        cut: int,
        endpoints: list[dict[str, Any]],
    ):
        self.env = env
        self.reg = reg
        self.cut = cut
        self.timeline = TimelineId(reg.identity[-1])
        self.expiry = physical._lease(env, cut, self.timeline)
        assert self.expiry > datetime.now(UTC)
        start = time.monotonic_ns()
        self.ep = env.endpoints.create(
            "main", lsn=Lsn(cut), config_lines=["max_prepared_transactions=16"]
        )
        # stop_and_destroy clears endpoint_id on success. Keep the original
        # coordinates of this endpoint even if startup fails partway through.
        assert self.ep.endpoint_id is not None
        self.endpoint_id = self.ep.endpoint_id
        self.path = self.ep.endpoint_path()
        self.record = dict(
            endpoint=self.ep.endpoint_id,
            port=self.ep.pg_port,
            cut=cut,
            start_ns=start,
        )
        endpoints.append(self.record)
        # The outer stack covers a failed scan, publication or external read.
        stack.callback(self.close)
        self.ep.start()
        self.record["ready_ns"] = time.monotonic_ns()

    def scan(self, cut: int, expected: dict[int, str], proof: dict[str, Any]) -> dict[int, str]:
        assert cut == self.cut and self.ep.is_running()
        if "accepted_ns" in self.record:
            self.expiry = physical._lease(self.env, cut, self.timeline)
        assert self.expiry > datetime.now(UTC)
        start = time.monotonic_ns()
        with self.ep.cursor(autocommit=False) as cur:
            cur.connection.set_session(isolation_level="REPEATABLE READ", readonly=True)
            anchor = physical._checkpoint(cur, cut)
            identity = physical._identity(cur, self.env, self.timeline)
            assert identity == self.reg.identity
            cur.execute("""SELECT inet_server_port(),pg_backend_pid(),
                       (extract(epoch FROM pg_postmaster_start_time()) * 1000000)::bigint,
                       current_setting('recovery_target_lsn')::pg_lsn,
                       pg_last_wal_replay_lsn(),redo_lsn,
                       current_setting('transaction_isolation'),
                       current_setting('transaction_read_only'),
                       current_setting('neon.compute_mode') FROM pg_control_checkpoint()""")
            ((port, pid, boot, target, replay, redo, isolation, readonly, mode),) = cur.fetchall()
            assert port == self.ep.pg_port and pid == cur.connection.get_backend_pid()
            self.record.setdefault("boot_us", boot)
            assert self.record["boot_us"] == boot
            cur.execute("SELECT id,value FROM public.items ORDER BY id")
            rows = cur.fetchall()
        end = time.monotonic_ns()
        checked = datetime.now(UTC)
        assert checked < self.expiry and rows == sorted(expected.items())
        proof.update(
            endpoint=self.ep.endpoint_id,
            port=port,
            pid=pid,
            boot_us=boot,
            source=identity,
            cut=int(Lsn(target)),
            replay=int(Lsn(replay)),
            redo=int(Lsn(redo)),
            anchor=anchor,
            isolation=isolation,
            readonly=readonly,
            mode=mode,
            start_ns=start,
            end_ns=end,
            checked_us=int(checked.timestamp() * 1e6),
            lease_until_us=int(self.expiry.timestamp() * 1e6),
            rows=len(rows),
            sha256=hashlib.sha256(json.dumps(rows).encode()).hexdigest(),
        )
        return dict(rows)

    def accept(self, state: State) -> None:
        assert state.lsn == self.cut and "accepted_ns" not in self.record
        self.record.update(snapshot=state.snapshot_id, accepted_ns=time.monotonic_ns())

    def close(self) -> None:
        if "closed_ns" in self.record:
            return
        self.record["closing_ns"] = time.monotonic_ns()
        if self.ep.endpoint_id not in (self.endpoint_id, None):
            raise RuntimeError("historical endpoint identity changed")
        try:
            self.ep.stop_and_destroy()
        finally:
            # Startup may fail before releasing the running semaphore. A
            # failed stop can also consume it before the CLI has succeeded.
            # Keep the original exception even when the fallback succeeds.
            if self.path.exists():
                self.env.neon_cli.endpoint_stop(self.endpoint_id, destroy=True, mode="immediate")
            if self.path.exists() or self.ep.is_running():
                raise RuntimeError(f"historical endpoint remains: {self.endpoint_id}")
            self.record["closed_ns"] = time.monotonic_ns()


class _TimedPublisher(Publisher):
    """Use the publisher's post-commit hook, before reloading the committed state."""

    def publish(
        self,
        base: State | None,
        lsn: int,
        pending: dict[str, list[int]],
        groups: dict[int, list[tuple[int, str]]],
        **kwargs: Any,
    ) -> State:
        def committed() -> None:
            self.attempt.update(commit_ns=time.monotonic_ns(), commit_us=time.time_ns() // 1000)

        self.attempt.update(cut=lsn, groups={g: len(rows) for g, rows in groups.items()})
        return super().publish(base, lsn, pending, groups, after_commit=committed, **kwargs)

    attempt: dict[str, Any]


class Stream:
    """One registration and one linear history. Only the publisher thread advances them."""

    def __init__(
        self,
        stack: ExitStack,
        mode: str,
        primary: Endpoint,
        directory: Path,
        server: MockS3Server,
        client: S3Client,
        patch: pytest.MonkeyPatch,
        evidence: dict[str, Any],
        *,
        phase4: bool = False,
    ):
        self.mode = mode
        self.visibility = VisibilityLog() if phase4 else None
        method = "Y" if phase4 else mode
        self.stack = stack
        self.directory = directory
        self.primary = primary
        self.env = primary.env
        self.client = client
        self.bucket = f"ltap-{uuid4().hex}"
        self.client.create_bucket(Bucket=self.bucket)
        self.catalog = stack.enter_context(test_catalog(directory, server, self.bucket))
        self.read = stack.enter_context(native_reader(self.catalog))
        self.pin = stack.enter_context(native_reader(self.catalog))
        uuid = self.catalog.client.load_table(NAME).metadata.table_uuid
        self.reg = physical.register(self.env, primary, PAGES.get(method, 8))
        self.writer = _TimedPublisher(
            self.catalog.client,
            uuid,
            self.reg.source,
            uuid4().hex,
            batch_rows=1024 if method in ("X", "Y") else 128,
        )
        self.writer.attempt = {}
        self.evidence = evidence
        self.initial = dict.fromkeys(range(1, 6401), "x" * 240)
        if self.visibility:
            assert mode in ("I", "J")
            stack.callback(self.visibility.save, directory, self.initial)
        self.expected = self.initial.copy()
        self.parent: _Historical | None = None
        candidate = None
        if mode in PAGES:
            if mode in ("I", "J"):
                self._measure_static(patch)
            # Record even the failed attempt, for which advance cannot return a result.
            decode = physical._decode

            def measured(
                env: NeonEnv, reg: physical.Registration, base: State | None, cut: int, upper: int
            ) -> dict[str, Any]:
                start = time.monotonic_ns() if mode in ("I", "J") else None
                changes = decode(env, reg, base, cut, upper)
                if start is not None:
                    self.writer.attempt["startup"].update(
                        decode_start_ns=start,
                        decode_end_ns=time.monotonic_ns(),
                        decode_cut=cut,
                        decode_parent=base.lsn if base else reg.start,
                        anchor=upper,
                    )
                self.writer.attempt["changes"] = changes
                return changes

            patch.setattr(physical, "_decode", measured)
            result = physical.advance(self.env, self.reg, self.writer)
            assert result
            self.state = result.state
            if mode in ("I", "J"):
                evidence.update(
                    bootstrap_startup=self.writer.attempt["startup"],
                    bootstrap_commit_ns=self.writer.attempt["commit_ns"],
                    registered_start=self.reg.start,
                )
        else:
            if mode == "L":
                point, self.rows = _export(primary)
                evidence["slot"] = self._slot()
                assert evidence["slot"][0] == self.reg.identity[1]
            else:
                point = physical._cut(self.env, self.reg, self.reg.marker[0])
                if mode == "D":
                    candidate = _Historical(
                        stack, self.env, self.reg, point, evidence.setdefault("static", [])
                    )
                    self.rows = candidate.scan(
                        point, self.initial, evidence.setdefault("bootstrap_scan", {})
                    )
                else:
                    self.rows = dict(physical.reference_rows(self.env, point))
            assert self.rows == self.initial
            groups = (
                {0: sorted(self.rows.items())}
                if mode in ("F", "X")
                else _by_key(self.rows, set(self.rows))
            )
            self.state = self.writer.publish(None, point, {}, groups, anchor=self.reg.oldest)
        self.first = self.state
        self.last_captured = self.state.lsn
        self.objects = self._inventory()
        evidence.update(
            bootstrap=self._state(),
            bootstrap_groups=self.writer.attempt["groups"],
            batch_rows=self.writer.batch_rows,
            objects=self.objects,
            fresh=_observed(self.read("fresh"), self.state, self.initial),
            pinned=_observed(self.pin("open"), self.state, self.initial),
            pages=self.reg.pages if mode in PAGES else None,
            source=self.reg.identity,
            bucket=self.bucket,
        )
        if mode != "L":
            evidence["history"] = self.reg.history
        if candidate:
            evidence["bootstrap_commit_ns"] = self.writer.attempt["commit_ns"]
            evidence["bootstrap_verified_ns"] = time.monotonic_ns()
            candidate.accept(self.state)
            self.parent = candidate
        assert len(self.catalog.posts) == 1

    def _measure_static(self, patch: pytest.MonkeyPatch) -> None:
        """Associate compute startup metrics with the actual static SQL connection."""
        create = self.env.endpoints.create_start
        checkpoint = physical._checkpoint
        active: Endpoint | None = None

        def start(branch_name: str, **kwargs: Any) -> Endpoint:
            nonlocal active
            assert branch_name == "main" and isinstance(kwargs["lsn"], Lsn)
            begin = time.monotonic_ns()
            active = create(branch_name, **kwargs)
            self.writer.attempt["startup"] = dict(
                start_ns=begin,
                ready_ns=time.monotonic_ns(),
                requested=int(kwargs["lsn"]),
                endpoint=active.endpoint_id,
                port=active.pg_port,
                http_port=active.external_http_port,
            )
            return active

        def observe(cur: cursor, cut: int) -> int:
            # Run inside advance's try/finally so even a metrics failure closes the endpoint.
            assert active is not None
            anchor = checkpoint(cur, cut)
            cur.execute("""SELECT inet_server_port(), current_setting('recovery_target_lsn')::pg_lsn,
                                pg_last_wal_replay_lsn(), redo_lsn,
                                current_setting('neon.tenant_id'), current_setting('neon.timeline_id')
                           FROM pg_control_checkpoint()""")
            ((port, target, replay, redo, tenant, timeline),) = cur.fetchall()
            assert port == active.pg_port and cut == int(Lsn(target))
            client = active.http_client()
            metrics = client.metrics_json()
            self.writer.attempt["startup"].update(
                server_port=port,
                metrics_port=client.external_port,
                target=int(Lsn(target)),
                replay=int(Lsn(replay)),
                redo=int(Lsn(redo)),
                tenant=tenant,
                timeline=timeline,
                metrics=metrics,
                observed_ns=time.monotonic_ns(),
            )
            return anchor

        patch.setattr(self.env.endpoints, "create_start", start)
        patch.setattr(physical, "_checkpoint", observe)

    def capture(self, event: dict[str, Any]) -> physical._EventCut:
        # Only the serial source worker accesses last_captured. Publication
        # can still be several snapshots behind it.
        assert self.mode != "L"
        target = physical._EventCut.capture(self.env, self.reg, self.last_captured, event["flush"])
        self.last_captured = target.captured.cut
        event["target"] = asdict(target.captured)
        return target

    def _slot(self) -> tuple[int, int]:
        ((oid, lsn),) = self.primary.safe_psql(SLOT)
        return oid, int(Lsn(lsn))

    def _inventory(self) -> dict[str, int]:
        response = self.client.list_objects_v2(Bucket=self.bucket)
        assert not response.get("IsTruncated")
        return {o["Key"]: o["Size"] for o in response["Contents"]}

    def _state(self) -> dict[str, Any]:
        assert not self.state.pending
        return dict(
            snapshot=self.state.snapshot_id,
            lsn=self.state.lsn,
            posts=len(self.catalog.posts),
            live={
                p.removeprefix(f"s3://{self.bucket}/"): self.state.sizes[g]
                for g, p in self.state.files.items()
            },
        )

    def _logical(
        self, attempt: dict[str, Any], delta: dict[int, str]
    ) -> tuple[int, dict[int, str]]:
        attempt["before"] = self._slot()
        batch = self.primary.safe_psql(DECODE.format("peek"))
        assert batch[0][1] == "BEGIN" and batch[-1][1] == "COMMIT" and len(batch) == 102
        applied = {}
        for _, record in batch[1:-1]:
            match = CHANGE.fullmatch(record)
            assert match
            op, key, value = match.groups()
            assert (op == "UPDATE") == (int(key) in self.rows)
            applied[int(key)] = value
        assert applied == delta
        attempt["batch"] = batch
        return int(Lsn(batch[-1][0])), self.rows | applied

    def _revalidate(self, pinned: physical._EventAttempt, fail: Callable[[], None] | None) -> None:
        pinned.check(self.env, self.reg, self.writer.load())
        if fail:
            fail()

    def publish(
        self, event: dict[str, Any], target: physical._EventCut | None, inject: bool
    ) -> None:
        def abort() -> None:
            self.writer.attempt.update(
                staged_ns=time.monotonic_ns(), staged_us=time.time_ns() // 1000
            )
            raise _Staged

        delta = dict(event["delta"])
        attempts: list[dict[str, Any]] = []
        event["attempts"] = attempts
        previous = self.state
        assert (target is not None) == (self.mode != "L")
        if target is not None:
            assert target.flush == event["flush"] and target.captured.parent == previous.lsn
        first_bytes = traffic()
        for staged in [True, False] if inject else [False]:
            candidate = None
            attempt: dict[str, Any] = dict(
                start_us=time.time_ns() // 1000, start_ns=time.monotonic_ns()
            )
            self.writer.attempt = attempt
            attempts.append(attempt)
            fail = abort if staged else None
            pinned = physical._EventAttempt(target, previous) if target else None
            try:
                if self.mode in PAGES:
                    assert pinned is not None
                    version = physical._advance(
                        self.env, self.reg, self.writer, before_commit=fail, event=pinned
                    )
                    assert version
                    self.state = version.state
                else:
                    if self.mode == "L":
                        point, rows = self._logical(attempt, delta)
                        groups = _by_key(rows, set(delta))
                    else:
                        assert pinned is not None and self.writer.source == self.reg.source
                        point = pinned.check(self.env, self.reg, self.writer.load())
                        if self.mode == "D":
                            assert self.parent is not None
                            candidate = _Historical(
                                self.stack, self.env, self.reg, point, self.evidence["static"]
                            )
                            rows = candidate.scan(
                                point, self.expected | delta, attempt.setdefault("current_scan", {})
                            )
                            old = self.parent.scan(
                                previous.lsn, self.expected, attempt.setdefault("old_scan", {})
                            )
                            attempt["old_rows"] = len(old)
                            groups = _by_key(
                                rows,
                                {k for k in old.keys() | rows.keys() if old.get(k) != rows.get(k)},
                            )
                        else:
                            rows = dict(physical.reference_rows(self.env, point))
                            groups = {0: sorted(rows.items())}
                        attempt["current_rows"] = len(rows)

                    revalidate = partial(self._revalidate, pinned, fail) if pinned else fail
                    self.state = self.writer.publish(
                        previous, point, {}, groups, anchor=self.reg.oldest, after_upload=revalidate
                    )
                    if self.mode == "L":
                        self.rows = rows
                        attempt["consumed"] = self.primary.safe_psql(DECODE.format("get"))
                        assert attempt["consumed"] == attempt["batch"]
                        attempt["feedback_ns"] = time.monotonic_ns()
                        attempt["after"] = self._slot()
                assert not staged
            except _Staged:
                if candidate:
                    candidate.close()
                assert staged and self.writer.load() == previous
                attempt["unchanged"] = _observed(self.read("fresh"), previous, self.expected)
                if self.mode == "L":
                    attempt["rechecked"] = self.primary.safe_psql(DECODE.format("peek"))
                    assert attempt["rechecked"] == attempt["batch"]
                    attempt["after"] = self._slot()
                    assert attempt["before"] == attempt["after"]
                self.writer = replace(self.writer)
                assert self.writer.load() == previous
            if pinned:
                assert len(pinned.checks) == 2 and attempt["cut"] == pinned.target.captured.cut
                attempt["checks"] = [asdict(check) for check in pinned.checks]
                attempt["parent_snapshot"] = previous.snapshot_id
            if not staged:
                self.expected.update(delta)
                observation = self.read("fresh")
                # Wall-clock visibility is bracketed by the two monotonic
                # readings. For each publication attempt the order is reversed.
                event.update(done_us=time.time_ns() // 1000, done_ns=time.monotonic_ns())
                event["fresh"] = _observed(observation, self.state, self.expected)
                if self.visibility:
                    self.visibility.observations.append((event["done_ns"], observation[1]))
                if candidate:
                    assert self.parent is not None
                    event["verified_ns"] = time.monotonic_ns()
                    candidate.accept(self.state)
                    self.parent.close()
                    self.parent = candidate
            inventory = self._inventory()
            assert self.objects.items() <= inventory.items()
            attempt["added"] = {k: v for k, v in inventory.items() if k not in self.objects}
            attempt["state"] = self._state()
            self.objects = inventory
        event["loopback_bytes"] = traffic() - first_bytes

    def _footers(self) -> dict[str, Any]:
        """Download once, after the timed stream, including the aborted attempt."""
        folder = self.directory / "parquet"
        folder.mkdir()
        footers = {}
        for key, size in self.objects.items():
            if not key.endswith(".parquet"):
                continue
            with self.client.get_object(Bucket=self.bucket, Key=key)["Body"] as stream:
                raw = stream.read()
            assert len(raw) == size
            path = folder / Path(key).name
            with path.open("xb") as output:
                output.write(raw)
            metadata = pq.read_metadata(pa.BufferReader(raw))
            footers[key] = dict(
                bytes=size,
                rows=metadata.num_rows,
                columns=metadata.num_columns,
                metadata_bytes=metadata.serialized_size,
                row_groups=[metadata.row_group(i).num_rows for i in range(metadata.num_row_groups)],
                sha256=hashlib.sha256(raw).hexdigest(),
            )
        return footers

    def finish(self) -> None:
        if self.parent:
            self.parent.close()
        self.evidence["closed"] = _observed(self.pin("close"), self.first, self.initial)
        assert len(self.catalog.posts) == 7
        if self.mode == "L":
            assert not self.primary.safe_psql(DECODE.format("peek"))
            self.primary.safe_psql("SELECT pg_drop_replication_slot('ltap_control')")
            assert not self.primary.safe_psql(SLOT)
            self.evidence["slot_exhausted_and_dropped"] = True
        if self.visibility or self.mode not in ("I", "J"):
            self.evidence["footers"] = self._footers()
