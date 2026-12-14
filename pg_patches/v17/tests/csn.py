"""Exercise an isolated patched PG17 installation. Run as a non-root user."""

import argparse
import concurrent.futures
import os
import subprocess
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path

import psycopg2


def check(bindir: Path, root: Path) -> None:
    data = root / "data"
    log = root / "postgres.log"

    def run(*args: str) -> None:
        subprocess.run([bindir / args[0], *args[1:]], check=True, timeout=60)

    def start() -> None:
        run("pg_ctl", "-D", str(data), "-l", str(log), "-w", "start")

    def stop(mode: str) -> None:
        run("pg_ctl", "-D", str(data), "-m", mode, "-w", "stop")

    run("initdb", "-D", str(data), "-A", "trust", "--no-locale", "-E", "UTF8")
    with (data / "postgresql.conf").open("a") as config:
        config.write(f"""
listen_addresses = ''
unix_socket_directories = '{root}'
max_prepared_transactions = 5
shared_preload_libraries = 'neon_rmgr'
synchronous_standby_names = 'missing_standby'
synchronous_commit = local
autovacuum = off
""")
    start()
    try:
        with ExitStack() as stack:
            def connect():
                db = psycopg2.connect(host=str(root), dbname="postgres", connect_timeout=5)
                stack.callback(db.close)
                db.autocommit = True
                cursor = db.cursor()
                cursor.execute("SET statement_timeout = '10s'")
                return cursor

            def scalar(cur, sql: str):
                cur.execute(sql)
                return cur.fetchone()[0]

            def wait_for_replication(pid: int) -> None:
                for _ in range(500):
                    if scalar(tp, f"SELECT wait_event = 'SyncRep' FROM pg_stat_activity WHERE pid={pid}"):
                        return
                    time.sleep(0.01)
                raise AssertionError("commit did not reach SyncRep")

            tp, slow, ap, observer = (connect() for _ in range(4))
            ap.execute("BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY DEFERRABLE")
            ap.execute("SET LOCAL csn_read_safe=on")
            ap.execute("SAVEPOINT before_snapshot")
            try:
                ap.execute("SELECT 1")
            except psycopg2.errors.FeatureNotSupported:
                ap.execute("ROLLBACK TO before_snapshot")
            else:
                raise AssertionError("serializable safe snapshot was accepted")
            ap.execute("SET LOCAL csn_read_safe=off")
            assert scalar(ap, "SELECT 1") == 1
            ap.execute("ROLLBACK")
            tp.execute("CREATE TABLE wide (id xid)")
            tp.execute("INSERT INTO wide VALUES ('3'), ('4294967299'), ('18446744073709551615')")
            tp.execute("CREATE INDEX wide_hash ON wide USING hash(id)")
            tp.execute("SET enable_seqscan=off")
            assert scalar(tp, "SELECT count(*) FROM wide WHERE id='3'::xid") == 1
            assert scalar(tp, "SELECT count(*) FROM wide WHERE id='4294967299'::xid") == 1
            assert scalar(tp, "SELECT count(*) FROM wide WHERE id='18446744073709551615'::xid") == 1
            assert scalar(tp, "SELECT pg_column_size('4294967299'::xid)") == 8
            assert scalar(tp, "SELECT '4294967299'::xid8::xid::text") == "4294967299"
            tp.execute("RESET enable_seqscan")
            tp.execute("CREATE TABLE items (id int PRIMARY KEY)")
            tp.execute("INSERT INTO items VALUES (0)")
            tp.execute("BEGIN")
            parent = scalar(tp, "SELECT pg_current_xact_id()")
            tp.execute("SAVEPOINT keep")
            child = scalar(tp, "INSERT INTO items VALUES (1) RETURNING xmin")
            tp.execute("SAVEPOINT discard")
            dead = scalar(tp, "INSERT INTO items VALUES (2) RETURNING xmin")
            tp.execute("ROLLBACK TO discard")
            tp.execute("COMMIT")
            before = scalar(tp, "SELECT pg_safe_csn()")
            for xid in (child, parent):
                assert scalar(tp, f"SELECT pg_xact_csn('{xid}')") == before
            assert scalar(tp, f"SELECT pg_xact_csn('{dead}')") is None
            tp.execute("CHECKPOINT")
            # B obtains an older XID but reserves its WAL position after A.
            tp.execute("BEGIN")
            b = scalar(tp, "DELETE FROM items WHERE id=0 RETURNING xmax")
            slow.execute("BEGIN")
            slow.execute("SET LOCAL synchronous_commit=on")
            a = scalar(slow, "INSERT INTO items VALUES (3) RETURNING xmin")
            pool = concurrent.futures.ThreadPoolExecutor(1)
            stack.callback(pool.shutdown)
            pid = slow.connection.get_backend_pid()
            pending = pool.submit(slow.execute, "COMMIT")
            try:
                wait_for_replication(pid)
                tp.execute("INSERT INTO items VALUES (4)")
                tp.execute("COMMIT")
                assert not pending.done()
                end = scalar(tp, f"SELECT pg_xact_csn('{b}')")
                assert end is not None
                assert scalar(tp, f"SELECT '{end}'::pg_lsn > pg_safe_csn()")
                assert scalar(tp, "SELECT pg_safe_csn()") == before
                assert scalar(tp, "SELECT pg_csn_hole_seconds() > 0")
                rows = "SELECT array_agg(id ORDER BY id) FROM items"
                assert scalar(tp, rows) == [1, 4]
                observer.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
                assert scalar(observer, rows) == [1, 4]
                tp.execute("VACUUM FREEZE items")
                ap.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                ap.execute("SET LOCAL csn_read_safe=on")
                assert scalar(ap, rows) == [0, 1]
                ap.execute("SAVEPOINT before_list")
                try:
                    ap.execute("SELECT pg_current_snapshot()")
                except psycopg2.errors.FeatureNotSupported:
                    ap.execute("ROLLBACK TO before_list")
                else:
                    raise AssertionError("CSN snapshot was exposed as a misleading XID list")
            finally:
                # Cancel only the replication wait. A is locally committed.
                try:
                    tp.execute(f"SELECT pg_cancel_backend({pid})")
                    pending.result(timeout=10)
                finally:
                    if not pending.done():
                        stop("immediate")
            assert scalar(tp, f"SELECT pg_xact_csn('{a}') < pg_xact_csn('{b}')")
            assert scalar(tp, "SELECT pg_safe_csn()") == end
            assert scalar(tp, "SELECT pg_csn_hole_seconds()") == 0
            assert scalar(tp, rows) == [1, 3, 4]
            assert scalar(observer, rows) == [1, 4]
            assert scalar(ap, rows) == [0, 1]
            assert scalar(ap, "SELECT pg_snapshot_csn()") == before
            ap.execute("COMMIT")
            ap.execute("BEGIN READ ONLY")
            ap.execute("SET LOCAL csn_read_safe=on")
            assert scalar(ap, "SELECT pg_snapshot_csn()") == end
            ap.execute("COMMIT")
            ap.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
            assert scalar(ap, "SELECT pg_snapshot_csn()") is None
            ap.execute("COMMIT")
            observer.execute("COMMIT")

            tp.execute("BEGIN")
            prepared = scalar(tp, "INSERT INTO items VALUES (5) RETURNING xmin")
            tp.execute("PREPARE TRANSACTION 'csn'")
            assert scalar(tp, f"SELECT pg_xact_csn('{prepared}')") is None
            tp.execute("COMMIT PREPARED 'csn'")
            assert scalar(tp, f"SELECT pg_xact_csn('{prepared}') = pg_safe_csn()")
            # Cross a CSN page boundary without waiting for a checkpoint.
            tp.execute("SET synchronous_commit=off")
            for _ in range(1050):
                tp.execute("SELECT pg_current_xact_id()")
            tp.execute("SET synchronous_commit=local")
            # Leave a real in-flight reservation when killing the postmaster.
            slow.execute("BEGIN")
            slow.execute("SET LOCAL synchronous_commit=on")
            blocked = scalar(slow, "INSERT INTO items VALUES (7) RETURNING xmin")
            pid = slow.connection.get_backend_pid()
            stalled = pool.submit(slow.execute, "COMMIT")
            try:
                wait_for_replication(pid)
                final = scalar(tp, "INSERT INTO items VALUES (6) RETURNING xmin")
                tail = scalar(tp, f"SELECT pg_xact_csn('{final}')")
                assert not stalled.done()
                assert scalar(tp, f"SELECT pg_safe_csn() < '{tail}'::pg_lsn")
            finally:
                # SyncRep has no statement timeout. Release the blocked worker
                # even when a test assertion fails before the intended crash.
                stop("immediate")
            try:
                stalled.result(timeout=10)
            except psycopg2.OperationalError:
                pass
            start()
            tp = connect()
            assert scalar(tp, f"SELECT pg_xact_csn('{blocked}') < pg_xact_csn('{final}')")
            assert scalar(tp, "SELECT pg_safe_csn()") == tail
            assert scalar(tp, f"SELECT pg_xact_csn('{final}')") == tail
            assert scalar(tp, f"SELECT pg_xact_csn('{b}')") == end
            assert scalar(tp, rows) == [1, 3, 4, 5, 6, 7]
            tp.execute("CHECKPOINT")
            stop("fast")
            start()
            tp = connect()
            assert scalar(tp, "SELECT pg_safe_csn()") == tail
            assert scalar(tp, f"SELECT pg_xact_csn('{final}')") == tail
            assert scalar(tp, "SELECT pg_csn_hole_seconds()") == 0
            assert any((data / "pg_csnlog").iterdir())
            print("CSN commit, snapshot, retention and recovery checks passed")
    except BaseException:
        print(log.read_text()[-4000:])
        raise
    finally:
        if (data / "postmaster.pid").exists():
            stop("immediate")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bindir", type=Path)
    args = parser.parse_args()
    if not __debug__ or os.geteuid() == 0:
        parser.error("run without -O as a non-root user")
    with tempfile.TemporaryDirectory(prefix="csn-pg-") as temp:
        check(args.bindir.resolve(), Path(temp))
