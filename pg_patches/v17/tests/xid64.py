"""Exercise native PG17 full XIDs, short heap XIDs and recovery on a disposable cluster."""

import argparse
import io
import os
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

import psycopg2


def scalar(cur, sql: str):
    cur.execute(sql)
    return cur.fetchone()[0]


def eventually(cur, sql: str) -> None:
    for _ in range(500):
        if scalar(cur, sql):
            return
        time.sleep(0.02)
    raise AssertionError(sql)


def verify_delete_identity(cur):
    # An assertion in DecodeNeonDelete also checks the reconstructed tuple
    # length, since trailing bytes are invisible in test_decoding's output.
    cur.execute("CREATE TABLE del_identity (id int PRIMARY KEY, payload text)")
    cur.execute("INSERT INTO del_identity VALUES (1, 'key'), (2, 'full'), (3, 'none')")
    cur.execute("SELECT pg_create_logical_replication_slot('del_slot', 'test_decoding', true)")
    cur.execute("DELETE FROM del_identity WHERE id = 1")
    cur.execute("ALTER TABLE del_identity REPLICA IDENTITY FULL")
    cur.execute("DELETE FROM del_identity WHERE id = 2")
    cur.execute("ALTER TABLE del_identity REPLICA IDENTITY NOTHING")
    cur.execute("DELETE FROM del_identity WHERE id = 3")
    cur.execute("""
        SELECT data FROM pg_logical_slot_get_changes('del_slot', NULL, NULL)
        WHERE data LIKE 'table %'
    """)
    assert cur.fetchall() == [
        ("table public.del_identity: DELETE: id[integer]:1",),
        ("table public.del_identity: DELETE: id[integer]:2 payload[text]:'full'",),
        ("table public.del_identity: DELETE: (no-tuple-data)",),
    ]
    cur.execute("SELECT pg_drop_replication_slot('del_slot')")


def commit_tree(cur):
    cur.execute("CREATE TABLE tree (i int PRIMARY KEY)")
    cur.execute("CHECKPOINT")
    first = scalar(cur, "SELECT pg_current_wal_insert_lsn()")
    cur.execute("BEGIN")
    top = scalar(cur, "INSERT INTO tree VALUES (0) RETURNING xmin::text")
    committed = [top]
    aborted = []
    for i in range(1, 2051):
        # Leave gaps between siblings. A page update must not fill the
        # interval from its first XID to its last indiscriminately.
        if i in (512, 1024, 1536):
            cur.execute("SAVEPOINT discard")
            aborted.append(scalar(cur, f"INSERT INTO tree VALUES (-{i}) RETURNING xmin::text"))
            cur.execute("ROLLBACK TO discard; RELEASE discard")
        cur.execute("SAVEPOINT child")
        committed.append(scalar(cur, f"INSERT INTO tree VALUES ({i}) RETURNING xmin::text"))
        cur.execute("RELEASE child")
    cur.execute("COMMIT")
    assert len(set(committed + aborted)) == 2054
    assert len({int(xid) // 1024 for xid in committed[1:]}) >= 3
    cur.execute(f"""
        SELECT end_lsn FROM pg_get_wal_records_info('{first}', pg_current_wal_flush_lsn())
        WHERE xid = '{top}' AND record_type = 'COMMIT'
    """)
    [(end,)] = cur.fetchall()
    return committed, aborted, end


def verify_tree(cur, committed, aborted, end):
    eventually(cur, f"SELECT pg_safe_csn() >= '{end}'::pg_lsn")
    cur.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
    cur.execute("SET LOCAL csn_read_safe=on")
    cur.execute("""
        SELECT i, xmin::text, pg_xact_csn(xmin::text::xid8), pg_xact_status(xmin::text::xid8)
        FROM tree ORDER BY i
    """)
    assert cur.fetchall() == [(i, xid, end, "committed") for i, xid in enumerate(committed)]
    for xid in aborted:
        cur.execute(f"SELECT pg_xact_status('{xid}'), pg_xact_csn('{xid}')")
        assert cur.fetchone() == ("aborted", None), xid
    cur.execute("COMMIT")


def verify_tree_files(data, committed, aborted, end):
    # pg_xact_csn checks CLOG before CSNLOG, so SQL alone cannot detect
    # accidental CSN writes to the aborted siblings. Inspect the stopped DB.
    hi, lo = end.split("/")
    csn = (int(hi, 16) << 32) | int(lo, 16)
    segments = {}
    for xids, value in ((committed, csn), (aborted, 0)):
        for xid in xids:
            segno, slot = divmod(int(xid), 32 * 1024)
            if segno not in segments:
                segments[segno] = (data / "pg_csnlog" / f"{segno:015X}").read_bytes()
            entry = segments[segno][slot * 8 : (slot + 1) * 8]
            assert entry == value.to_bytes(8, sys.byteorder), (xid, entry, value)


def verify_exhaustion(cur):
    for sql in ("SELECT pg_current_xact_id()", "INSERT INTO exhaustion VALUES (2)"):
        try:
            cur.execute(sql)
        except psycopg2.Error as exc:
            assert exc.pgcode == "54000", exc
            assert "64-bit transaction ID allocation limit reached" in str(exc), exc
            assert "vacuum" not in str(exc).lower(), exc
        else:
            raise AssertionError(f"allocated an XID at the absolute stop limit: {sql}")
    assert scalar(cur, "SELECT array_agg(i) FROM exhaustion") == [1]


def check(bindir: Path, root: Path) -> None:
    data, log = root / "primary", root / "postgres.log"
    env = dict(os.environ, PGHOST=str(root), PGDATABASE="postgres", PGPORT="5432", LC_ALL="C")

    def run(name: str, *args: str, reject=False):
        result = subprocess.run(
            [bindir / name, *args], capture_output=True, text=True, timeout=90, env=env
        )
        assert (result.returncode != 0) == reject, (args, result.stdout, result.stderr)
        return result.stderr if reject else result.stdout

    def reset(*args, reject=False):
        return run("pg_resetwal", *args, str(data), reject=reject)

    def start():
        run("pg_ctl", "-D", str(data), "-l", str(log), "-w", "start")
        return connect()

    def stop(mode="fast"):
        run("pg_ctl", "-D", str(data), "-m", mode, "-w", "stop")

    def connect():
        db = psycopg2.connect(host=str(root), dbname="postgres", port=5432, connect_timeout=5)
        stack.callback(db.close)
        db.autocommit = True
        cur = db.cursor()
        cur.execute("SET statement_timeout = '30s'")
        return cur

    def items(name: str):
        return f"heap_page_items(get_raw_page('{name}', 0))"

    def validate(cur, table):
        cur.execute(f"SELECT * FROM verify_heapam('{table}', check_toast => true)")
        assert (problems := cur.fetchall()) == [], problems

    run("initdb", "-D", str(data), "-A", "trust", "--no-locale", "-E", "UTF8", "-k")
    with (data / "postgresql.conf").open("a") as config:
        config.write(f"""
listen_addresses = ''
unix_socket_directories = '{root}'
port = 5432
shared_preload_libraries = 'neon_rmgr'
max_prepared_transactions = 10
track_commit_timestamp = on
wal_level = logical
wal_writer_delay = 20
autovacuum = off
full_page_writes = off
bgwriter_lru_maxpages = 0
""")
    try:
        with ExitStack() as stack:
            tp = start()
            for ext in ("pageinspect", "amcheck", "pg_visibility", "pgrowlocks", "pg_walinspect"):
                tp.execute(f"CREATE EXTENSION {ext}")
            verify_delete_identity(tp)
            tp.execute("CREATE TABLE prepared (i int)")
            tp.execute("CREATE TABLE reused (i int primary key)")
            tp.execute("INSERT INTO reused VALUES (0)")
            tp.execute("DELETE FROM reused")
            tp.execute("VACUUM (TRUNCATE OFF, INDEX_CLEANUP ON) reused")
            assert scalar(tp, f"SELECT array_agg(lp_flags) FROM {items('reused')}") == [0]
            tp.execute("CREATE TABLE anchored (i int primary key, v int)")
            tp.execute("INSERT INTO anchored VALUES (1, 10), (2, 20)")
            tp.execute("CREATE TABLE frozen (i int primary key)")
            tp.execute("INSERT INTO frozen VALUES (1)")
            tp.execute("VACUUM FREEZE frozen")
            stop()

            # Validate both input forms. A low word of 0, 1 or 2 is not special.
            for flags in [
                ("-e", "4294967296"),
                ("-x", " -1"),
                ("-c", "4,-5"),
                ("-e", "1", "-x", "4294967296"),
                ("-x", "18446744073709551616"),
            ]:
                assert "error:" in reset("-n", *flags, reject=True)
            for low in range(3):
                assert str(2**32 + low) in reset("-n", "-e", "1", "-x", str(low))
            reset("-x", "0", "-e", "1")
            assert "cannot reuse" in reset("-n", "-x", "4294967295", reject=True)
            tp = start()
            tp.execute("BEGIN")
            xid = scalar(tp, "INSERT INTO prepared VALUES (1) RETURNING xmin::text")
            assert int(xid) == 2**32, xid
            tp.execute("PREPARE TRANSACTION 'zero_low_word'")
            tp.execute("CHECKPOINT")
            assert (data / "pg_twophase" / f"{int(xid):016X}").is_file()
            stop()
            for args in (("-n", "-x", str(2**54)), ("-e", "123456789")):
                assert "nonempty pg_twophase" in reset(*args, reject=True)
            tp = start()
            assert scalar(tp, "SELECT transaction::text FROM pg_prepared_xacts") == xid
            assert scalar(tp, f"SELECT count(*) FROM pg_locks WHERE transactionid='{xid}'") == 1
            index = connect()
            pid = index.connection.get_backend_pid()
            with ThreadPoolExecutor(max_workers=1) as pool:
                building = pool.submit(
                    index.execute, "CREATE INDEX CONCURRENTLY pin ON prepared(i)"
                )
                try:
                    eventually(
                        tp,
                        f"SELECT EXISTS (SELECT FROM pg_locks WHERE pid={pid} "
                        f"AND NOT granted AND transactionid='{xid}')",
                    )
                    assert not building.done()
                finally:
                    tp.execute("COMMIT PREPARED 'zero_low_word'")
                building.result(timeout=20)
            assert scalar(tp, "SELECT xmin::text FROM prepared") == xid
            assert scalar(tp, f"SELECT pg_xact_csn('{xid}') IS NOT NULL")
            assert scalar(tp, f"SELECT pg_xact_commit_timestamp('{xid}') IS NOT NULL")
            stop()

            # A >32-bit gap forces a real rebase, a singleton updater MultiXact,
            # and a WILL_INIT multi-insert onto a reused page with one LP_UNUSED.
            high = 2**54 + 32768 - 2
            reset("-x", str(high))
            tp = start()
            tp.execute("CHECKPOINT")
            first = scalar(tp, "SELECT pg_current_wal_insert_lsn()")
            tp.copy_expert("COPY reused FROM STDIN", io.StringIO("10\n11\n"))
            assert scalar(tp, "SELECT array_agg(ctid::text ORDER BY i) FROM reused") == [
                "(0,1)",
                "(0,2)",
            ]
            assert int(scalar(tp, "SELECT xmin::text FROM reused LIMIT 1")) == high
            assert int(scalar(tp, "INSERT INTO frozen VALUES (2) RETURNING xmin::text")) == high + 1
            assert scalar(
                tp,
                "SELECT heap_xid_base_shift_total>0 AND heap_xid_base_shift_seconds>=0 "
                "FROM pg_csn_stats()",
            )
            assert scalar(tp, "SELECT array_agg(i ORDER BY i) FROM frozen") == [1, 2]
            rr = connect()
            rr.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            vals = "SELECT array_agg(v ORDER BY i) FROM anchored"
            assert scalar(rr, vals) == [10, 20]
            updated = scalar(tp, "UPDATE anchored SET v=11 WHERE i=1 RETURNING xmin::text")
            assert int(updated) == high + 2, updated
            assert scalar(tp, "SELECT heap_xid_base_failure_total>0 FROM pg_csn_stats()")
            old_mxid = scalar(tp, f"SELECT t_xmax::text FROM {items('anchored')} WHERE lp=1")
            assert (
                scalar(tp, f"SELECT xid::text FROM pg_get_multixact_members('{old_mxid}')")
                == updated
            )
            for _ in range(2):
                tp.execute("VACUUM FREEZE anchored")
                assert scalar(rr, vals) == [10, 20]
                assert scalar(tp, vals) == [11, 20]
                mxid = scalar(tp, f"SELECT t_xmax::text FROM {items('anchored')} WHERE lp=1")
                cutoff = scalar(
                    tp, "SELECT relminmxid::text FROM pg_class WHERE oid='anchored'::regclass"
                )
                assert int(mxid) >= int(cutoff) and int(mxid) > int(old_mxid), (mxid, cutoff)
                assert (
                    scalar(tp, f"SELECT xid::text FROM pg_get_multixact_members('{mxid}')")
                    == updated
                )
            rr.execute("COMMIT")
            assert scalar(tp, "SELECT heap_xid_base_freeze_total>0 FROM pg_csn_stats()")
            tp.execute(
                "SELECT heap_xid_base_shift_total, heap_xid_base_shift_seconds, "
                "heap_xid_base_freeze_total, heap_xid_base_failure_total FROM pg_csn_stats()"
            )
            shifts, elapsed, freezes, failures = tp.fetchone()
            print(
                f"Heap XID base shifts={shifts} seconds={elapsed} "
                f"freezes={freezes} failures={failures}"
            )
            end = scalar(tp, f"SELECT pg_xact_csn('{updated}')")
            eventually(tp, f"SELECT pg_published_csn() >= '{end}'::pg_lsn")
            last = scalar(tp, "SELECT pg_current_wal_insert_lsn()")
            tp.execute("SELECT pg_switch_wal()")
            wal = run(
                "pg_waldump",
                "-p",
                str(data / "pg_wal"),
                "-r",
                "HeapXidBase",
                "-s",
                first,
                "-e",
                last,
            )
            assert "REBASE old_base 0" in wal and "FPW" not in wal, wal
            stop("immediate")
            tp = start()
            assert scalar(tp, "SELECT array_agg(i ORDER BY i) FROM reused") == [10, 11]
            assert int(scalar(tp, "SELECT xmin::text FROM reused LIMIT 1")) == high
            assert scalar(tp, "SELECT array_agg(i ORDER BY i) FROM frozen") == [1, 2]
            assert scalar(tp, vals) == [11, 20]
            assert scalar(tp, f"SELECT pg_xact_csn('{updated}')") == end
            assert scalar(tp, "SELECT pg_csn_hole_seconds()") == 0
            for table in ("reused", "frozen", "anchored", "prepared"):
                validate(tp, table)
            tp.execute("VACUUM FREEZE anchored")
            tp.execute("CREATE TABLE spill (i int PRIMARY KEY, t text)")
            tp.execute(
                "INSERT INTO spill SELECT i, md5(i::text) FROM generate_series(10000,1,-1) i"
            )
            tp.execute("SET maintenance_work_mem='1MB'")
            tp.execute("SET enable_indexscan=off")
            tp.execute("CLUSTER spill USING spill_pkey")
            tp.execute("UPDATE spill SET t=t || '!' WHERE i%2=0")
            tp.execute("VACUUM (FREEZE, ANALYZE) spill")
            assert scalar(
                tp,
                "SELECT bool_and(t=md5(i::text) || CASE WHEN i%2=0 THEN '!' ELSE '' END) FROM spill",
            )
            validate(tp, "spill")
            frozen = scalar(
                tp, "SELECT relfrozenxid::text FROM pg_class WHERE oid='spill'::regclass"
            )
            assert int(frozen) > high
            dump = run("pg_dump", "--binary-upgrade", "--schema-only", "--table=spill")
            assert f"relfrozenxid = '{frozen}'" in dump
            # Exercise the unsigned half of the ID space, including the actual
            # COMMIT end LSN reported by the server's WAL reader.
            stop()
            sign_bit = 2**63 + 4097
            reset("-x", str(sign_bit))
            tp = start()
            first = scalar(tp, "SELECT pg_current_wal_insert_lsn()")
            tp.execute("BEGIN")
            top = scalar(tp, "INSERT INTO prepared VALUES (2) RETURNING xmin::text")
            assert int(top) == sign_bit
            assert scalar(tp, "SELECT pg_current_xact_id()::xid::text") == top
            tp.execute("SAVEPOINT write")
            sub = scalar(tp, "INSERT INTO prepared VALUES (3) RETURNING xmin::text")
            assert int(sub) > int(top)
            assert scalar(tp, "SELECT xid64_current::text FROM pg_csn_stats()") == sub
            tp.execute("COMMIT")
            end = scalar(tp, f"SELECT pg_xact_csn('{top}')")
            assert scalar(tp, f"SELECT pg_xact_csn('{sub}')") == end
            tp.execute(f"""
                SELECT end_lsn FROM pg_get_wal_records_info('{first}', pg_current_wal_flush_lsn())
                WHERE xid = '{top}' AND record_type = 'COMMIT'
            """)
            assert tp.fetchall() == [(end,)]
            assert scalar(tp, f"SELECT pg_xact_status('{sub}')") == "committed"
            stop("immediate")
            tp = start()
            assert scalar(tp, f"SELECT pg_xact_csn('{top}')") == end
            assert scalar(tp, f"SELECT pg_xact_csn('{sub}')") == end
            tp.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            tp.execute("SET LOCAL csn_read_safe=on")
            assert scalar(tp, "SELECT array_agg(i ORDER BY i) FROM prepared") == [1, 2, 3]
            tp.execute("COMMIT")
            print(
                f"Native XID, 2PC, COPY, rebase, MXID, VACUUM, CLUSTER and pg_dump passed at XID {updated}"
            )
            print(f"Full unsigned XID {top} and child {sub} recovered at COMMIT end {end}")

            tree = commit_tree(tp)
            verify_tree(tp, *tree)
            stop("immediate")
            tp = start()
            verify_tree(tp, *tree)
            tp.execute("CREATE TABLE exhaustion (i int)")
            stop()
            verify_tree_files(data, *tree)
            print(f"2050 released and 3 aborted subtransactions recovered at COMMIT end {tree[2]}")

            # Forced autovacuum can still consume XIDs. Enter each region
            # independently instead of racing another backend for the last ID.
            warn_limit = 2**64 - 1 - 40_000_000
            stop_limit = 2**64 - 1 - 3_000_000
            reset("-x", str(warn_limit))
            tp = start()
            tp.execute("SET client_min_messages = warning")
            tp.connection.notices.clear()
            warned = scalar(tp, "INSERT INTO exhaustion VALUES (1) RETURNING xmin::text")
            assert warn_limit <= int(warned) < stop_limit, warned
            notices = "".join(tp.connection.notices)
            assert "64-bit transaction ID space is nearly exhausted" in notices, notices
            assert "vacuum" not in notices.lower(), notices
            stop()
            reset("-x", str(stop_limit))
            tp = start()
            verify_exhaustion(tp)
            print(f"XID {warned} warned and committed, allocation stopped at {stop_limit}")
    except BaseException:
        print(log.read_text()[-3000:])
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
    with tempfile.TemporaryDirectory(prefix="xid64-") as temp:
        check(args.bindir.resolve(), Path(temp))
