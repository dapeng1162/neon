"""Bind an explicit replica report to the same physical pin as independent analysis."""

from __future__ import annotations

import json
import os
import socket
import struct
from concurrent.futures import CancelledError, ThreadPoolExecutor
from multiprocessing import active_children
from threading import Event
from typing import TYPE_CHECKING
from unittest.mock import Mock

import psycopg2
import pytest
from fixtures.ltap import catch_up
from fixtures.ltap_consumers import ANALYSIS, REPORT
from fixtures.utils import query_scalar, wait_until

if TYPE_CHECKING:
    from pathlib import Path

    from fixtures.neon_fixtures import Endpoint, NeonEnvBuilder, VanillaPostgres
    from fixtures.port_distributor import PortDistributor
    from psycopg2.extensions import cursor

pytestmark = pytest.mark.skipif(os.getenv("LTAP_SERVICE") != "1", reason="LTAP service")


def _error_frames() -> None:
    from fixtures.ltap_statement import Limits, _request

    # Every byte may arrive separately. A poll timeout is not end of frame.
    channel = Mock(spec=socket.socket)
    channel.recv.side_effect = [
        b"E",
        b"\0",
        TimeoutError(),
        b"\0",
        b"\0",
        b"\x03",
        b"e",
        TimeoutError(),
        b"r",
        b"r",
    ]
    with pytest.raises(ValueError, match="^err$"):
        _request(channel, Limits(ipc=1))
    channel.recv.side_effect = [b"E", struct.pack("!I", 241)]
    with pytest.raises(ValueError, match="oversize error"):
        _request(channel, Limits())
    for fragments in ([b"E", b"\0", b""], [b"E", struct.pack("!I", 2), b"a", b""]):
        channel.recv.side_effect = fragments
        with pytest.raises(EOFError, match="lost report channel"):
            _request(channel, Limits())


def _backend_frames(replica: Endpoint, monitor: cursor, path: Path) -> None:
    # The test coordinator has the expected PID and UID. Call the function
    # directly so neither JSON conversion nor libpq can mask malformed text.
    query = "SELECT octet_length(public.ltap_statement(repeat('0',32),1))"
    begin = "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"
    with replica.cursor(user="denied") as reader:
        reader.execute(begin)
        with pytest.raises(psycopg2.Error, match="unsupported LTAP report invocation"):
            reader.execute(query)
    with ThreadPoolExecutor(max_workers=1) as pool, replica.cursor(user="analyst") as reader:
        pid = reader.connection.get_backend_pid()
        address = path / str(pid)
        with socket.socket(socket.AF_UNIX) as listener:
            listener.bind(str(address))
            try:
                listener.listen(0)
                listener.settimeout(5)
                for payload in (b"a\x00b", b"\xff"):
                    reader.execute(begin)
                    task = pool.submit(reader.execute, query)
                    client, _ = listener.accept()
                    with client:
                        client.settimeout(5)
                        with client.makefile("rb") as stream:
                            assert len(stream.read(52)) == 52
                        client.sendall(struct.pack("!I", len(payload)) + payload)
                        with pytest.raises(psycopg2.Error, match="invalid LTAP response text"):
                            task.result(timeout=5)
                    reader.execute("ROLLBACK")

                # Linux allows one pending connection with backlog zero.
                with socket.socket(socket.AF_UNIX) as pending:
                    pending.settimeout(5)
                    pending.connect(str(address))
                    reader.execute(begin)
                    task = pool.submit(reader.execute, query)

                    def connecting() -> None:
                        assert query_scalar(
                            monitor,
                            f"""
                            SELECT wait_event_type='Extension' FROM pg_stat_activity
                            WHERE pid={pid} AND state='active'
                        """,
                        )

                    wait_until(connecting, timeout=5, interval=0.02)
                    assert query_scalar(monitor, f"SELECT pg_cancel_backend({pid})")
                    with pytest.raises(psycopg2.errors.QueryCanceled, match="user request"):
                        task.result(timeout=5)
            finally:
                address.unlink()


def test_ltap_statement(
    neon_env_builder: NeonEnvBuilder,
    port_distributor: PortDistributor,
    test_output_dir: Path,
    vanilla_pg: VanillaPostgres,
) -> None:
    from fixtures.ltap_service import service_env
    from fixtures.ltap_statement import SQL, Limits, install, snapshot

    _error_frames()
    with (
        service_env(neon_env_builder, port_distributor, test_output_dir, vanilla_pg) as (
            primary,
            service,
        ),
        install(primary) as (replica, path),
        primary.cursor() as writer,
        replica.cursor() as monitor,
    ):
        children = {p.pid for p in active_children()}

        def cleaned() -> None:
            assert service.catalog.pin_count() == 0
            assert {p.pid for p in active_children()} == children
            assert not any(p.is_socket() for p in path.iterdir())

        writer.execute("INSERT INTO items VALUES (0,'é'),(0,'é')")
        with snapshot(service, replica, path) as stmt:
            reader = stmt.reader
            reader.execute(REPORT)
            report = reader.fetchall()
            reader.execute(ANALYSIS)
            analysis = reader.fetchall()
            assert (0, "é", "v0") in analysis and ("é", 2, 0) in report
            writer.execute("UPDATE items SET value='new' WHERE id=0")
            catch_up(writer, monitor)
            assert stmt.report() == report and stmt.analysis() == analysis
            reader.execute(REPORT)
            assert reader.fetchall() == report
            assert replica.safe_psql(REPORT, user="analyst") != report
            with pytest.raises(psycopg2.Error, match="channel unavailable"):
                reader.execute(SQL, ("0" * 32, stmt.image.cut))
            reader.execute("ROLLBACK")
            reader.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            with pytest.raises(PermissionError, match="wrong statement"):
                stmt.report()
        cleaned()
        with (
            pytest.raises(psycopg2.errors.InsufficientPrivilege),
            snapshot(service, replica, path, role="denied"),
        ):
            pytest.fail("unauthorized reader")
        writer.execute("""
            ALTER ROLE denied BYPASSRLS;
            GRANT EXECUTE ON FUNCTION public.ltap_statement(text,bigint) TO denied
        """)
        catch_up(writer, monitor)
        _backend_frames(replica, monitor, path)
        cleaned()
        with (
            pytest.raises(psycopg2.errors.InsufficientPrivilege),
            snapshot(service, replica, path) as stmt,
        ):
            stmt.report(
                before_delivery=lambda: writer.execute("REVOKE SELECT ON peer FROM analyst")
            )
        cleaned()
        writer.execute("GRANT SELECT ON peer TO analyst")

        def lose_barrier(pid: int) -> None:
            assert query_scalar(writer, f"SELECT pg_terminate_backend({pid},5000)")
            writer.execute("UPDATE peer SET value='raced' WHERE id=0")
            catch_up(writer, monitor)

        with (
            pytest.raises(psycopg2.OperationalError),
            snapshot(service, replica, path, before_snapshot=lose_barrier),
        ):
            pytest.fail("lost lock accepted")
        cleaned()
        monitor.execute("SELECT pg_wal_replay_pause()")
        try:
            writer.execute("SELECT pg_logical_emit_message(false,'ltap','pause',true)")

            def paused() -> None:
                assert query_scalar(monitor, "SELECT pg_get_wal_replay_pause_state()") == "paused"

            wait_until(paused, interval=0.05)
            writer.execute("UPDATE peer SET value='changed' WHERE id=1")
            with (
                pytest.raises(TimeoutError, match="replica unavailable"),
                snapshot(service, replica, path),
            ):
                pytest.fail("stale snapshot")
        finally:
            monitor.execute("SELECT pg_wal_replay_resume()")
        catch_up(writer, monitor)
        for budget, message in (
            (Limits(image=1), "input image"),
            (Limits(arrow=1), "Arrow limit"),
            (Limits(result=1), "result limit"),
            (Limits(ipc=1), "IPC limit"),
        ):
            with (
                pytest.raises(ValueError, match=message),
                snapshot(service, replica, path, limits=budget) as stmt,
            ):
                stmt.report()
            cleaned()
        with snapshot(service, replica, path) as stmt:
            pid = stmt.reader.connection.get_backend_pid()

            def cancel() -> None:
                assert query_scalar(monitor, f"SELECT pg_cancel_backend({pid})")

            with pytest.raises(psycopg2.errors.QueryCanceled, match="user request"):
                stmt.report(cancel=cancel)
            with pytest.raises(RuntimeError, match="invalidated"):
                stmt.report()
            with pytest.raises(RuntimeError, match="invalidated"):
                stmt.analysis()
        cleaned()
        with snapshot(service, replica, path) as stmt:
            cancelled = Event()
            with pytest.raises(CancelledError):
                stmt.analysis(cancelled=cancelled, on_scan=cancelled.set)
            assert cancelled.is_set()
            expected = replica.safe_psql(ANALYSIS, user="analyst")
            payload = "[" + ",".join(json.dumps(row, ensure_ascii=False) for row in expected) + "]"
            size = len(payload.encode())
            # One success discriminator, four bytes of length, then the JSON payload.
            with pytest.raises(ValueError, match="IPC limit"):
                stmt.analysis(Limits(ipc=size + 4))
            assert stmt.report() == replica.safe_psql(REPORT, user="analyst")
            assert stmt.analysis(Limits(result=size, ipc=size + 5)) == expected
        cleaned()
        writer.execute("ALTER TABLE peer ENABLE ROW LEVEL SECURITY")
        with (
            pytest.raises(ValueError, match="unsupported source"),
            snapshot(service, replica, path),
        ):
            pytest.fail("RLS accepted")
        cleaned()
