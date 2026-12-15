"""Pause a real COMMIT after WAL flush and CLOG, immediately before CSNLOG."""

import argparse
import os
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

import psycopg2


def scalar(cur, sql):
    cur.execute(sql)
    return cur.fetchone()[0]


def wait_for(condition, message, job=None):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if job is not None and job.done():
            job.result()
            raise AssertionError(message)
        if condition():
            return
        time.sleep(0.01)
    raise AssertionError(message)


def check(bindir, test_server, root):
    data = root / "data"
    log = root / "postgres.log"
    held = data / "test-csn-held"

    def ctl(*args):
        subprocess.run([bindir / "pg_ctl", "-D", data, "-w", *args], check=True, timeout=60)

    def start():
        ctl("-p", test_server, "-l", log, "start")

    def episode(stack, prepared, crash):
        def connect(name="normal"):
            con = psycopg2.connect(
                host=str(root), dbname="postgres", application_name=name, connect_timeout=5
            )
            stack.callback(con.close)
            con.autocommit = True
            cur = con.cursor()
            cur.execute("SET statement_timeout = '12s'")
            return cur

        def durable(end):
            wait_for(
                lambda: scalar(tp, "SELECT pg_published_csn()") == end,
                "durable prefix did not catch up",
            )

        tp, ap, slow, cp = connect(), connect(), connect("csn_stall"), connect()
        tp.execute("TRUNCATE items")
        tp.execute("INSERT INTO items VALUES (0)")
        tp.execute("CHECKPOINT")
        before = scalar(tp, "SELECT pg_safe_csn()")
        durable(before)
        slow.execute("BEGIN")
        parent = scalar(slow, "INSERT INTO items VALUES (1) RETURNING xmin")
        slow.execute("SAVEPOINT keep")
        child = scalar(slow, "INSERT INTO items VALUES (2) RETURNING xmin")
        assert child != parent
        if prepared:
            slow.execute("PREPARE TRANSACTION 'prepublish'")
        rows = "SELECT array_agg(id ORDER BY id) FROM items"
        with ThreadPoolExecutor(3) as pool:
            (data / "test-csn-armed").touch()
            cmd = "COMMIT PREPARED 'prepublish'" if prepared else "COMMIT"
            pending = pool.submit(slow.execute, cmd)
            try:
                wait_for(held.is_file, "commit missed test barrier", pending)
                # All three XIDs normally share one CSNLOG page. An unfinished
                # writer must not serialize later writers even on this page.
                later = pool.submit(scalar, tp, "INSERT INTO items VALUES (3) RETURNING xmin")
                fast = later.result(timeout=5)
                end = scalar(tp, f"SELECT pg_xact_csn('{fast}')")
                assert end is not None and scalar(tp, f"SELECT '{end}'::pg_lsn > pg_safe_csn()")
                assert scalar(tp, rows) == [0, 3]
                assert scalar(tp, f"SELECT pg_xact_csn('{parent}')") is None
                assert scalar(tp, f"SELECT pg_xact_csn('{child}')") is None
                assert scalar(tp, "SELECT pg_csn_hole_seconds() > 0")
                tp.execute("SET csn_visibility=verify")
                assert scalar(tp, rows) == [0, 3]
                if not prepared and not crash:
                    # Keep the stalled lower XID active, so the visible successor
                    # must pass through the actual CSN and XID visibility tests.
                    fault = connect(f"csn_zero_{fast}")
                    mismatches = "SELECT csn_visibility_mismatch_total FROM pg_csn_stats()"
                    assert scalar(tp, mismatches) == 0
                    fault.execute("SET csn_visibility=legacy")
                    assert scalar(fault, rows) == [0, 3]
                    fault.execute("SET csn_visibility=csn")
                    assert scalar(fault, rows) == [0]
                    fault.execute("SET csn_visibility=verify")
                    try:
                        fault.execute(rows)
                    except psycopg2.errors.DataCorrupted as exc:
                        assert f"visibility mismatch for transaction {fast}" in str(exc), exc
                    else:
                        raise AssertionError("verify accepted a missing committed CSN")
                    assert scalar(tp, mismatches) == 1
                    assert scalar(tp, rows) == [0, 3]
                ap.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                ap.execute("SET LOCAL csn_read_safe=on")
                assert scalar(ap, rows) == [0]
                assert scalar(ap, "SELECT pg_snapshot_csn()") == before
                checkpoint = pool.submit(cp.execute, "CHECKPOINT")
                wait_for(
                    lambda: scalar(
                        tp,
                        "SELECT EXISTS (SELECT FROM pg_stat_activity "
                        "WHERE wait_event='CheckpointDelayStart')",
                    ),
                    "checkpoint did not wait for CSNLOG",
                    checkpoint,
                )
                assert scalar(tp, "SELECT pg_safe_csn()") == before
                assert scalar(tp, "SELECT pg_published_csn()") == before
                assert not pending.done()
                if crash:
                    # Neither a clean shutdown nor an accidental release may fill
                    # the gap before redo gets a chance to repair it.
                    ctl("-m", "immediate", "stop")
                    for job in (pending, checkpoint):
                        assert isinstance(job.exception(timeout=5), psycopg2.OperationalError)
            finally:
                held.unlink(missing_ok=True)
            if crash:
                start()
                tp = connect()
            else:
                pending.result(timeout=5)
                checkpoint.result(timeout=10)
                assert scalar(ap, rows) == [0]
                ap.execute("COMMIT")

        assert scalar(tp, rows) == [0, 1, 2, 3]
        assert scalar(tp, "SELECT count(*) FROM pg_prepared_xacts") == 0
        assert scalar(tp, f"SELECT pg_xact_csn('{parent}') = pg_xact_csn('{child}')")
        assert scalar(tp, f"SELECT pg_xact_csn('{parent}') < pg_xact_csn('{fast}')")
        assert scalar(tp, f"SELECT pg_xact_csn('{fast}')") == end
        assert scalar(tp, "SELECT pg_safe_csn()") == end
        assert scalar(tp, "SELECT pg_csn_hole_seconds()") == 0
        durable(end)

    subprocess.run(
        [bindir / "initdb", "-D", data, "-A", "trust", "--no-locale", "-E", "UTF8"],
        check=True,
        timeout=60,
    )
    with (data / "postgresql.conf").open("a") as config:
        config.write(f"""
listen_addresses = ''
unix_socket_directories = '{root}'
max_prepared_transactions = 5
shared_preload_libraries = 'neon_rmgr'
wal_writer_delay = '10ms'
autovacuum = off
""")
    try:
        start()
        with psycopg2.connect(host=str(root), dbname="postgres") as con:
            con.cursor().execute("CREATE TABLE items (id int PRIMARY KEY)")
        con.close()
        for prepared in (False, True):
            for crash in (False, True):
                with ExitStack() as stack:
                    episode(stack, prepared, crash)
        ctl("-m", "fast", "stop")
    except BaseException:
        if (data / "postmaster.pid").exists():
            ctl("-m", "immediate", "stop")
        if log.exists():
            print(log.read_text()[-4000:])
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bindir", type=Path)
    parser.add_argument("test_server", type=Path)
    args = parser.parse_args()
    if not __debug__ or os.geteuid() == 0:
        parser.error("run without -O as a non-root user")
    with tempfile.TemporaryDirectory(prefix="csn-publish-") as directory:
        check(args.bindir.resolve(), args.test_server.resolve(), Path(directory))
    print("CSNLOG concurrent publication, checkpoint interlock and crash replay checks passed")
