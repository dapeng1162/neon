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
from csn_visibility import check_visibility


def check_temp_visibility(connect, scalar, wait_for_replication, stop, control):
    """A TEMP delete can commit beyond a hole in the same session's next safe read."""
    owner, slow, older = (connect() for _ in range(3))
    owner.execute("CREATE TEMP TABLE temp_gap AS SELECT generate_series(1, 10000) AS id")
    owner.execute("CREATE TEMP TABLE temp_late AS TABLE temp_gap")
    slow.execute("CREATE TABLE temp_sync (id int)")
    before = scalar(owner, "SELECT pg_safe_csn()")
    older.execute("BEGIN")
    older.execute("SELECT pg_current_xact_id()")
    slow.execute("BEGIN")
    slow.execute("SET LOCAL synchronous_commit=on")
    slow.execute("INSERT INTO temp_sync VALUES (1)")
    pid = slow.connection.get_backend_pid()

    def begin_safe():
        owner.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        owner.execute("SET LOCAL csn_read_safe=on")

    count = "SELECT count(*) FROM temp_gap"
    late = "SELECT count(*) FROM temp_late"
    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        pending = pool.submit(slow.execute, "COMMIT")
        try:
            wait_for_replication(pid)
            owner.execute("BEGIN")
            delete = scalar(owner, "SELECT pg_current_xact_id()")
            for table in ("temp_gap", "temp_late"):
                owner.execute(f"DELETE FROM {table}")
                assert owner.rowcount == 10000
            owner.execute("COMMIT")
            assert scalar(owner, f"SELECT pg_xact_csn('{delete}') > pg_safe_csn()")
            # A TP scan can opportunistically prune most of these full pages.
            assert scalar(owner, count) == 0
            begin_safe()
            assert scalar(owner, "SELECT pg_snapshot_csn()") == before
            visible = scalar(owner, count)
            assert visible == 10000, visible
            owner.execute("COMMIT")

            owner.execute("VACUUM FREEZE temp_gap")
            begin_safe()
            assert scalar(owner, count) == 10000
            assert scalar(owner, "SELECT pg_snapshot_csn()") == before
            assert not pending.done()
        finally:
            try:
                control.execute(f"SELECT pg_cancel_backend({pid})")
                pending.result(timeout=10)
            finally:
                if not pending.done():
                    stop("immediate")

    assert scalar(control, f"SELECT pg_safe_csn() >= pg_xact_csn('{delete}')")
    # Force horizon recomputation after retirement. The registered snapshot
    # still needs the old rows even after the session changes its GUC.
    owner.execute("SET LOCAL csn_read_safe=off")
    owner.execute("ANALYZE temp_gap")
    assert scalar(owner, "SELECT pg_snapshot_csn()") == before
    assert scalar(owner, count) == scalar(owner, late) == 10000
    owner.execute("COMMIT")
    begin_safe()
    assert scalar(owner, count) == scalar(owner, late) == 0
    owner.execute("COMMIT")
    # An unrelated old XID must not pin TEMP storage in a normal VACUUM.
    owner.execute("VACUUM (FREEZE, TRUNCATE ON) temp_gap, temp_late")
    for table in ("temp_gap", "temp_late"):
        assert scalar(owner, f"SELECT pg_relation_size('{table}')") == 0
    older.execute("ROLLBACK")


def check_index_visibility(connect, scalar, wait_for_replication, stop, tp, ap, reindex):
    """A later safe reader can still need a row excluded by index validation."""
    table = "ap_reindex" if reindex else "ap_cic"
    index = f"{table}_idx"
    tp.execute(f"CREATE TABLE {table} (id int)")
    tp.execute(f"INSERT INTO {table} VALUES (1), (2)")
    if reindex:
        tp.execute(f"CREATE INDEX {index} ON {table} (id)")
        command = f"REINDEX INDEX CONCURRENTLY {index}"
    else:
        command = f"CREATE INDEX CONCURRENTLY {index} ON {table} (id)"

    older, first, later = (connect("template1") for _ in range(3))
    first.execute(f"CREATE TABLE {table}_sync (id int)")
    ddl = connect()
    ddl.execute("SET statement_timeout = '30s'")
    ddl_pid = ddl.connection.get_backend_pid()
    ap_pid = ap.connection.get_backend_pid()

    def scan(indexed):
        ap.execute("SET LOCAL enable_bitmapscan=off")
        ap.execute("SET LOCAL enable_indexonlyscan=off")
        ap.execute("SET LOCAL enable_indexscan=" + ("on" if indexed else "off"))
        ap.execute("SET LOCAL enable_seqscan=" + ("off" if indexed else "on"))
        sql = f"SELECT id FROM {table} WHERE id >= 1 ORDER BY id"
        ap.execute(f"EXPLAIN (COSTS OFF) {sql}")
        plan = " ".join(row[0] for row in ap.fetchall())
        expected = f"Index Scan using {index}" if indexed else "Seq Scan"
        assert expected in plan, plan
        ap.execute(sql)
        return [row[0] for row in ap.fetchall()]

    def begin_ap():
        ap.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        ap.execute("SET LOCAL csn_read_safe=on")

    with concurrent.futures.ThreadPoolExecutor(3) as pool:
        blocked = []

        def block_commit(cur):
            cur.execute("BEGIN")
            cur.execute("SET LOCAL synchronous_commit=on")
            cur.execute(f"INSERT INTO {table}_sync VALUES (1)")
            pid = cur.connection.get_backend_pid()
            pending = pool.submit(cur.execute, "COMMIT")
            blocked.append((pid, pending))
            wait_for_replication(pid)

        def release():
            pid, pending = blocked[0]
            tp.execute(f"SELECT pg_cancel_backend({pid})")
            pending.result(timeout=10)
            blocked.pop(0)

        def build():
            job = pool.submit(ddl.execute, command)
            for _ in range(500):
                if job.done():
                    job.result()
                    return job
                if scalar(
                    tp,
                    "SELECT wait_event = 'CsnIndexVisibility' AND backend_xmin IS NULL "
                    f"FROM pg_stat_activity WHERE pid={ddl_pid}",
                ):
                    return job
                time.sleep(0.01)
            raise AssertionError(f"{command} did not wait for its validation CSN")

        try:
            # Force a reference xmin older than the xmin of a later AP snapshot.
            older.execute("BEGIN")
            pin = int(scalar(older, "SELECT pg_current_xact_id()"))
            block_commit(first)
            tp.execute(f"DELETE FROM {table} WHERE id=1")
            job = build()
            if not reindex and not job.done():
                # Cancellation must unwind the wait and leave a droppable invalid index.
                tp.execute(f"SELECT pg_cancel_backend({ddl_pid})")
                try:
                    job.result(timeout=5)
                except psycopg2.errors.QueryCanceled:
                    pass
                else:
                    raise AssertionError("CSN index wait ignored cancellation")
                tp.execute(f"DROP INDEX {index}")
                job = build()

            older.execute("ROLLBACK")
            begin_ap()
            rows = scan(False)
            assert rows == [1, 2], rows
            if job.done():
                job.result()
                return f"{command} became valid too early: seq={rows} index={scan(True)}"
            ap_xmin = scalar(
                tp, f"SELECT backend_xmin::text FROM pg_stat_activity WHERE pid={ap_pid}"
            )
            assert int(ap_xmin) > pin

            # A new hole and TP writes after validation cannot move the fixed fence.
            block_commit(later)
            tp.execute(f"INSERT INTO {table} VALUES (3)")
            assert scalar(tp, f"SELECT array_agg(id ORDER BY id) FROM {table}") == [2, 3]
            assert not job.done()
            release()
            for _ in range(500):
                if scalar(
                    tp,
                    "SELECT EXISTS (SELECT FROM pg_stat_progress_create_index "
                    f"WHERE pid={ddl_pid} AND current_locker_pid={ap_pid} "
                    "AND phase='waiting for old snapshots')",
                ):
                    break
                time.sleep(0.01)
            else:
                raise AssertionError(f"{command} missed the late AP snapshot")
            assert not job.done()
            assert scan(False) == [1, 2]
            ap.execute("COMMIT")
            job.result(timeout=5)
            assert not blocked[0][1].done()
            release()
            begin_ap()
            assert scan(True) == scan(False) == [2, 3]
            ap.execute("COMMIT")
        finally:
            try:
                if (
                    ap.connection.get_transaction_status()
                    != psycopg2.extensions.TRANSACTION_STATUS_IDLE
                ):
                    ap.execute("ROLLBACK")
                while blocked:
                    release()
            finally:
                # SyncRep ignores statement_timeout. Never hang in pool shutdown on error.
                if blocked:
                    stop("immediate")


def check_detach_visibility(connect, scalar, wait_for_replication, stop, control, retry):
    """A DETACH marker beyond the AP cutoff must not hide a partition."""
    parent = "ap_detach_retry" if retry else "ap_detach"
    part = parent + "_two"
    ddl, old, cached, late = (connect() for _ in range(4))
    first, later = (connect("template1") for _ in range(2))
    ddl_pid = ddl.connection.get_backend_pid()
    first.execute(f"CREATE TABLE {parent}_sync (i int)")
    control.execute(f"CREATE TABLE {parent} (i int) PARTITION BY LIST(i)")
    control.execute(f"CREATE TABLE {parent}_one PARTITION OF {parent} FOR VALUES IN (1)")
    control.execute(f"CREATE TABLE {part} PARTITION OF {parent} FOR VALUES IN (2)")
    control.execute(f"INSERT INTO {parent} VALUES (1), (2)")
    cutoff = scalar(control, "SELECT pg_safe_csn()")
    rows = f"SELECT array_agg(i ORDER BY i) FROM {parent}"
    command = f"ALTER TABLE {parent} DETACH PARTITION {part} "

    def snapshot(cur):
        cur.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        cur.execute("SET LOCAL csn_read_safe=on")
        assert scalar(cur, "SELECT pg_snapshot_csn()") == cutoff

    with concurrent.futures.ThreadPoolExecutor(3) as pool:
        blocked = []

        def hold(cur):
            cur.execute("BEGIN")
            cur.execute("SET LOCAL synchronous_commit=on")
            cur.execute(f"INSERT INTO {parent}_sync VALUES (1)")
            pid = cur.connection.get_backend_pid()
            blocked.append((pid, pool.submit(cur.execute, "COMMIT")))
            wait_for_replication(pid)

        def release():
            pid, future = blocked[0]
            control.execute(f"SELECT pg_cancel_backend({pid})")
            future.result(timeout=5)
            blocked.pop(0)

        def detach(mode):
            job = pool.submit(ddl.execute, command + mode)
            for _ in range(500):
                if job.done():
                    job.result()
                    raise AssertionError("DETACH completed before its marker was safe")
                if scalar(
                    control,
                    "SELECT wait_event='CsnPartitionVisibility' "
                    f"FROM pg_stat_activity WHERE pid={ddl_pid}",
                ):
                    return job
                time.sleep(0.01)
            raise AssertionError("DETACH failed to reach its CSN fence")

        try:
            snapshot(old)
            assert scalar(old, rows) == [1, 2]
            hold(first)
            job = detach("CONCURRENTLY")
            assert scalar(old, rows) == [1, 2]
            old.execute("COMMIT")
            # A generic plan and the cached descriptor built by TP omit the
            # partition. The same session must replan at the older AP cutoff.
            cached.execute("PREPARE scan_pending AS " + rows)
            assert scalar(cached, "EXECUTE scan_pending") == [1]
            snapshot(cached)
            assert scalar(cached, "EXECUTE scan_pending") == [1, 2]
            assert scalar(cached, rows) == [1, 2]
            cached.execute("COMMIT")
            assert scalar(cached, "EXECUTE scan_pending") == [1]

            # No lock yet on the parent. Closing the hole must protect this
            # snapshot even if it first touches the partition afterwards.
            snapshot(late)
            hold(later)
            if retry:
                control.execute(f"SELECT pg_cancel_backend({ddl_pid})")
                try:
                    job.result(timeout=5)
                except psycopg2.errors.QueryCanceled:
                    pass
                else:
                    raise AssertionError("DETACH did not handle cancellation")
                job = detach("FINALIZE")
            release()
            assert not job.done()
            assert scalar(late, rows) == [1, 2]
            late.execute("COMMIT")
            # An unrelated, later hole must not extend either fence.
            job.result(timeout=5)
            assert not blocked[0][1].done()
            release()
            assert scalar(control, rows) == [1]
        finally:
            try:
                for reader in (old, cached, late):
                    reader.execute("ROLLBACK")
                while blocked:
                    release()
            finally:
                if blocked:
                    stop("immediate")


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

            def connect(dbname="postgres"):
                db = psycopg2.connect(host=str(root), dbname=dbname, connect_timeout=5)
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
                    if scalar(
                        tp, f"SELECT wait_event = 'SyncRep' FROM pg_stat_activity WHERE pid={pid}"
                    ):
                        return
                    time.sleep(0.01)
                raise AssertionError("commit did not reach SyncRep")

            tp, slow, ap, observer = (connect() for _ in range(4))
            check_visibility(connect, scalar, wait_for_replication, stop, tp)
            results = [
                check_index_visibility(connect, scalar, wait_for_replication, stop, tp, ap, reindex)
                for reindex in (False, True)
            ]
            assert not any(results), results
            check_temp_visibility(connect, scalar, wait_for_replication, stop, tp)
            for retry in (False, True):
                check_detach_visibility(connect, scalar, wait_for_replication, stop, tp, retry)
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
                # A reserved COMMIT with no completed successor has no lag yet.
                assert scalar(
                    observer,
                    "SELECT csn_inflight_count=1 AND csn_hole_count=0 "
                    "AND csn_safe_lsn=csn_max_published_lsn AND csn_safe_lag_bytes=0 "
                    "AND csn_safe_lag_seconds=0 FROM pg_catalog.pg_csn_stats()",
                )
                tp.execute("INSERT INTO items VALUES (4)")
                tp.execute("COMMIT")
                assert not pending.done()
                end = scalar(tp, f"SELECT pg_xact_csn('{b}')")
                assert end is not None
                assert scalar(tp, f"SELECT '{end}'::pg_lsn > pg_safe_csn()")
                assert scalar(tp, "SELECT pg_safe_csn()") == before
                assert scalar(tp, "SELECT pg_csn_hole_seconds() > 0")
                assert scalar(
                    tp,
                    f"SELECT csn_safe_lsn='{before}' AND csn_max_published_lsn='{end}' "
                    "AND csn_inflight_count=1 AND csn_hole_count=1 "
                    "AND csn_oldest_hole_seconds>0 AND csn_safe_lag_seconds>0 "
                    "AND csn_safe_lag_bytes=csn_max_published_lsn-csn_safe_lsn "
                    "AND csn_durable_lsn<=csn_safe_lsn AND csn_visibility_mismatch_total=0 "
                    "FROM pg_catalog.pg_csn_stats()",
                )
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
            assert scalar(
                tp,
                f"SELECT csn_safe_lsn='{tail}' AND csn_max_published_lsn=csn_safe_lsn "
                "AND csn_inflight_count=0 AND csn_hole_count=0 AND csn_oldest_hole_seconds=0 "
                "AND csn_safe_lag_seconds=0 AND csn_safe_lag_bytes=0 "
                "FROM pg_catalog.pg_csn_stats()",
            )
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
