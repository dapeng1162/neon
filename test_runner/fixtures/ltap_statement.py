"""One trusted, login-bound replica snapshot with a pinned analytical image."""

from __future__ import annotations

import json
import os
import resource
import secrets
import socket
import struct
import subprocess
import time
from concurrent.futures import CancelledError, ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from multiprocessing import get_context
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

from fixtures.common_types import Lsn
from fixtures.ltap import catch_up
from fixtures.ltap_consumers import ANALYSIS, REPORT, _authorize

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from concurrent.futures import Future
    from threading import Event

    from psycopg2.extensions import cursor

    from fixtures.ltap import Rows
    from fixtures.ltap_direct import Image
    from fixtures.ltap_service import Service, Store
    from fixtures.neon_fixtures import Endpoint


SQL = """SELECT value, n, total FROM pg_catalog.jsonb_to_recordset(
         public.ltap_statement(%s,%s)::jsonb) AS r(value text,n bigint,total bigint)
         ORDER BY value COLLATE "C" """


@dataclass(frozen=True)
class Limits:
    image: int = 64 << 20
    arrow: int = 16 << 20
    result: int = 4 << 20
    ipc: int = (4 << 20) + 5


DEFAULT_LIMITS = Limits()
MAX_ERROR_BYTES = 240


@contextmanager
def install(primary: Endpoint) -> Iterator[tuple[Endpoint, Path]]:
    """Install in a disposable tenant. Both computes run as the test user."""
    with TemporaryDirectory(dir="/tmp", prefix="ltap-") as directory:
        path = Path(directory)
        pg = Path(os.environ["POSTGRES_DISTRIB_DIR"]) / "v17/bin/pg_config"
        include = subprocess.check_output([pg, "--includedir-server"], text=True).strip()
        library = path / "statement.so"
        subprocess.run(
            [
                "cc",
                "-Wall",
                "-Werror",
                "-shared",
                "-fPIC",
                "-D_GNU_SOURCE",
                f'-DLTAP_DIR="{path}"',
                f"-DLTAP_PID={os.getpid()}",
                f"-I{include}",
                Path(__file__).resolve().parents[2] / "scripts/ltap_statement.c",
                "-o",
                library,
            ],
            check=True,
        )
        primary.safe_psql(f"""
            CREATE ROLE analyst LOGIN;
            CREATE ROLE denied LOGIN;
            GRANT SELECT ON items,peer TO analyst;
            CREATE FUNCTION public.ltap_statement(text,bigint) RETURNS text
            AS '{library}','ltap_statement' LANGUAGE C STRICT VOLATILE
            SECURITY INVOKER SET search_path = pg_catalog;
            REVOKE ALL ON FUNCTION public.ltap_statement(text,bigint) FROM PUBLIC;
            GRANT EXECUTE ON FUNCTION public.ltap_statement(text,bigint) TO analyst;
        """)
        replica = primary.env.endpoints.new_replica_start(
            primary, config_lines=["neon.running_xacts_overflow_policy=wait"]
        )
        with primary.cursor() as writer, replica.cursor() as monitor:
            # Cross the reserved nextXid range on the newly started standby.
            writer.execute("""DO $$ BEGIN FOR i IN 1..1025 LOOP
                              PERFORM pg_current_xact_id(); COMMIT;
                              END LOOP; END $$""")
            catch_up(writer, monitor)
        yield replica, path


def _result(rows, limits: Limits, detail: bool) -> bytes:
    data = bytearray(b"[")
    count = 0
    while row := rows.fetchone():
        count += 1
        obj = row if detail else dict(value=row[0], n=row[1], total=row[2])
        raw = json.dumps(obj, ensure_ascii=False).encode()
        if count > 65536 or len(data) + len(raw) + 1 + int(count > 1) > limits.result:
            raise ValueError("result limit")
        if count > 1:
            data.append(44)
        data.extend(raw)
    data.append(93)
    if len(data) > limits.result:
        raise ValueError("result limit")
    if len(data) + 5 > limits.ipc:
        raise ValueError("IPC limit")
    return bytes(data)


def _execute(
    channel: socket.socket, catalog: Store, token: str, cut: int, limits: Limits, detail: bool
) -> None:
    """A private engine with an address-space cap and bounded response frames."""
    import duckdb

    with channel:
        action = channel.recv(1)
        if not action:
            return
        try:
            with duckdb.connect(config={"threads": 1, "max_temp_directory_size": "0B"}) as engine:
                engine.execute("SET memory_limit='32MiB'")
                # Account for already mapped shared libraries and thread stacks.
                pages = int(Path("/proc/self/statm").read_text().split()[0])
                ceiling = pages * os.sysconf("SC_PAGE_SIZE") + (2 << 30)
                resource.setrlimit(resource.RLIMIT_AS, (ceiling, ceiling))
                image = catalog.read(token, max_bytes=limits.image)
                if image.cut != cut:
                    raise ValueError("wrong cut")
                size = sum(len(v) for k, v in image.groups.items() if k.endswith(".arrow"))
                if size > limits.arrow:
                    raise ValueError("Arrow limit")
                for name in ("items", "peer"):
                    engine.register(name, image.arrow(name))
                base_sql = (
                    (ANALYSIS if detail else REPORT)
                    .replace(' COLLATE "C"', "")
                    .replace("public.", "")
                )
                while action:
                    sql = base_sql
                    if action == b"C":
                        # A test-only mid-scan barrier guarantees cancellation during execution.
                        def scanning(key: int) -> int:
                            channel.sendall(b"S")
                            channel.recv(1)
                            return key

                        engine.create_function(
                            "scanning", scanning, [duckdb.sqltypes.INTEGER], duckdb.sqltypes.INTEGER
                        )
                        sql = (
                            sql.replace("SELECT a.id,", "SELECT scanning(a.id),")
                            if detail
                            else sql.replace("sum(b.id)", "sum(scanning(b.id))")
                        )
                    elif action != b"Q":
                        raise ValueError("invalid engine action")
                    data = _result(engine.execute(sql), limits, detail)
                    channel.sendall(b"R" + struct.pack("!I", len(data)) + data)
                    action = channel.recv(1)
        except Exception as exc:
            # Keep control frames bounded even when the result budget is tiny.
            msg = str(exc).encode(errors="replace")[:MAX_ERROR_BYTES]
            channel.sendall(b"E" + struct.pack("!I", len(msg)) + msg)


@contextmanager
def _engine(
    service: Service, token: str, cut: int, limits: Limits, *, detail: bool
) -> Iterator[socket.socket]:
    parent, child = socket.socketpair()
    with parent, child:
        proc = get_context("spawn").Process(
            target=_execute, args=(child, service.catalog, token, cut, limits, detail)
        )
        proc.start()
        child.close()
        try:
            yield parent
        finally:
            parent.close()
            if proc.is_alive():
                proc.kill()
            proc.join(5)
            if proc.is_alive():
                raise TimeoutError("engine not reaped")
            proc.close()


def _receive(
    channel: socket.socket,
    n: int,
    deadline: float,
    task: Future[None] | None,
    cancelled: Event | None,
) -> bytes:
    data = bytearray()
    while len(data) < n:
        if cancelled and cancelled.is_set():
            raise CancelledError
        if task and task.done():
            task.result()
            raise RuntimeError("premature backend completion")
        if time.monotonic() >= deadline:
            raise TimeoutError("report channel timeout")
        try:
            fragment = channel.recv(n - len(data))
        except TimeoutError:
            continue
        if not fragment:
            raise EOFError("lost report channel")
        data.extend(fragment)
    return bytes(data)


def _request(
    channel: socket.socket,
    limits: Limits,
    task: Future[None] | None = None,
    cancel: Callable[[], None] | None = None,
    cancelled: Event | None = None,
) -> bytes:
    deadline = time.monotonic() + 15
    channel.settimeout(0.05)
    channel.sendall(b"C" if cancel else b"Q")

    def receive(n: int) -> bytes:
        return _receive(channel, n, deadline, task, cancelled)

    code = receive(1)
    if code == b"S" and cancel:
        cancel()
        if task:
            task.result(timeout=5)
        if cancelled and cancelled.is_set():
            raise CancelledError
        raise RuntimeError("cancellation ineffective")
    if code not in (b"E", b"R"):
        raise ValueError("invalid engine frame")
    (size,) = struct.unpack("!I", receive(4))
    if code == b"E":
        if size > MAX_ERROR_BYTES:
            raise ValueError("oversize error frame")
        raise ValueError(receive(size).decode(errors="replace"))
    if size > limits.result or size + 5 > limits.ipc:
        raise ValueError("oversize response")
    return receive(size)


@dataclass
class Statement:
    service: Service
    reader: cursor
    path: Path
    image: Image
    role: str
    oid: int
    lxid: int
    token: str
    channel: socket.socket
    limits: Limits

    def _check_open(self) -> None:
        if self.channel.fileno() < 0:
            raise RuntimeError("invalidated report session")

    def _validate(self) -> None:
        worker = self.service.worker
        with worker._locked():
            worker.check(self.image)
            if _authorize(worker, self.role) != self.oid:
                raise PermissionError("role changed")
            if self.service.catalog.check(self.token) != self.image.cut:
                raise ValueError("pin changed")

    def analysis(
        self,
        limits: Limits = DEFAULT_LIMITS,
        *,
        cancelled: Event | None = None,
        on_scan: Callable[[], None] | None = None,
    ) -> Rows:
        self._check_open()
        with _engine(self.service, self.token, self.image.cut, limits, detail=True) as channel:
            data = _request(channel, limits, cancel=on_scan, cancelled=cancelled)
            self._validate()
            if cancelled and cancelled.is_set():
                raise CancelledError
            return [tuple(row) for row in json.loads(data)]

    def report(
        self,
        *,
        before_delivery: Callable[[], None] | None = None,
        cancel: Callable[[], None] | None = None,
    ) -> Rows:
        self._check_open()
        try:
            return self._report(before_delivery, cancel)
        except BaseException:
            # The persistent engine may already have sent a partial reply.
            self.channel.close()
            raise

    def _report(
        self, before_delivery: Callable[[], None] | None, cancel: Callable[[], None] | None
    ) -> Rows:
        pid = self.reader.connection.get_backend_pid()
        nonce = secrets.token_hex(16)
        address = self.path / str(pid)
        expected = struct.pack("!IIQI", pid, self.oid, self.image.cut, self.lxid) + nonce.encode()
        with socket.socket(socket.AF_UNIX) as listener:
            listener.bind(str(address))
            listener.listen(1)
            listener.settimeout(0.05)
            try:
                with ThreadPoolExecutor(max_workers=1) as pool:
                    task = pool.submit(self.reader.execute, SQL, (nonce, self.image.cut))
                    deadline = time.monotonic() + 5
                    while True:
                        try:
                            client, _ = listener.accept()
                            break
                        except TimeoutError:
                            if task.done():
                                task.result()
                                raise RuntimeError("missing report call") from None
                            if time.monotonic() > deadline:
                                raise TimeoutError("no report call") from None
                    with client:
                        client.settimeout(0.05)
                        peer = client.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12)
                        if struct.unpack("3i", peer)[:2] != (pid, os.geteuid()):
                            raise PermissionError("wrong backend")
                        request = _receive(client, len(expected), time.monotonic() + 2, task, None)
                        if request != expected:
                            raise PermissionError("wrong statement")
                        data = _request(self.channel, self.limits, task, cancel)
                        if before_delivery:
                            before_delivery()
                        self._validate()
                        client.settimeout(2)
                        client.sendall(struct.pack("!I", len(data)) + data)
                        task.result(timeout=5)
                        return self.reader.fetchall()
            finally:
                address.unlink()


@contextmanager
def snapshot(
    service: Service,
    replica: Endpoint,
    path: Path,
    *,
    role: str = "analyst",
    limits: Limits = DEFAULT_LIMITS,
    before_snapshot: Callable[[int], None] | None = None,
) -> Iterator[Statement]:
    worker = service.worker
    with ExitStack() as stack:
        with worker._locked(register=True) as barrier:
            oid = _authorize(worker, role)
            image, token = stack.enter_context(service.pinned_refresh())
            if before_snapshot:
                before_snapshot(barrier.connection.get_backend_pid())
            with replica.cursor() as monitor:
                deadline = time.monotonic() + 10
                while True:
                    monitor.execute(
                        "SELECT pg_last_wal_replay_lsn(),pg_get_wal_replay_pause_state()"
                    )
                    replay, state = monitor.fetchall()[0]
                    if state != "not paused" or time.monotonic() >= deadline:
                        raise TimeoutError("replica unavailable")
                    if replay and int(Lsn(replay)) >= image.cut:
                        break
                    time.sleep(0.01)
            reader = stack.enter_context(
                replica.cursor(user=role, options="-cstatement_timeout=20s")
            )
            reader.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            reader.execute("SET LOCAL search_path=pg_catalog")
            reader.execute("SET LOCAL max_parallel_workers_per_gather=0")
            reader.execute(
                "SELECT a.id,a.value,b.id,b.value FROM public.items a,public.peer b LIMIT 0"
            )
            reader.execute(
                """SELECT pg_is_in_recovery(),current_setting('neon.tenant_id'),
                current_setting('neon.timeline_id'), d.oid, r.oid,
                'public.items'::regclass::oid, 'public.peer'::regclass::oid
                FROM pg_roles r,pg_database d WHERE rolname=current_user
                  AND current_user=session_user AND current_user=%s
                  AND NOT rolsuper AND NOT rolbypassrls AND datname=current_database()""",
                (role,),
            )
            if reader.fetchone() != (
                True,
                str(worker.env.initial_tenant),
                str(worker.timeline),
                worker.database,
                oid,
                *(r[2] for r in worker.identity if r[4] == "p"),
            ):
                raise PermissionError("replica identity mismatch")
            reader.execute("""SELECT split_part(virtualtransaction,'/',2)::bigint
                FROM pg_locks WHERE pid=pg_backend_pid() AND locktype='virtualxid'
                AND mode='ExclusiveLock' AND granted""")
            [(lxid,)] = reader.fetchall()
            # A dead primary backend would silently release its SHARE locks
            # before the standby had frozen its snapshot. Confirm the handoff.
            barrier.execute("""SELECT relation FROM pg_locks WHERE pid=pg_backend_pid()
                AND locktype='relation' AND mode='ShareLock' AND granted""")
            if not {r[2] for r in worker.identity} <= {oid for (oid,) in barrier.fetchall()}:
                raise RuntimeError("lost primary barrier")
        channel = stack.enter_context(_engine(service, token, image.cut, limits, detail=False))
        yield Statement(service, reader, path, image, role, oid, lxid, token, channel, limits)
