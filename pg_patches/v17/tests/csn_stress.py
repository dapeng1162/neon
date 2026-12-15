"""Stress a long pre-publication hole with 99 reusable PostgreSQL writer slots.

Run as a non-root Linux user after make postgres-check-csn-unit-v17. Pass
pg_install/csn/v17/bin and build/csn/v17/src/backend/test-csn-postgres.
The GNU ld test backend pauses one real COMMIT between CLOG and CSNLOG for
at most 30 seconds. This optional test must release it before that timeout.
"""

import argparse
import os
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import ExitStack
from pathlib import Path
from threading import Barrier

import psycopg2

WRITERS = 99
RR = "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"
AP = RR + "; SET LOCAL csn_read_safe=on"
ROWS = "SELECT pg_snapshot_csn(), count(*), min(id), max(id), bool_or(id=1) FROM fanout"
MEMORY = "SELECT sum(total_bytes)::bigint FROM pg_backend_memory_contexts"


def query(cur, sql, *args):
    cur.execute(sql, args)
    return cur.fetchone()


def shared_bytes(cur):
    cur.execute(
        "SELECT name, allocated_size FROM pg_shmem_allocations "
        "WHERE name IN ('CSN progress', 'CSN counters', 'commit sequence')"
    )
    sizes = dict(cur.fetchall())
    assert len(sizes) == 3 and min(sizes.values()) > 0, sizes
    return sizes


def stats(cur):
    return query(cur, "SELECT row_to_json(s) FROM pg_catalog.pg_csn_stats() s")[0]


def lsn(value):
    hi, lo = value.split("/")
    return (int(hi, 16) << 32) + int(lo, 16)


def exceptions(cur, data, safe, read):
    """Check the retained snapshot representation independently of the SQL counters."""
    token = query(cur, "SELECT pg_export_snapshot()")[0]
    lines = (data / "pg_snapshots" / token).read_text().splitlines()
    fields = dict(line.split(":", 1) for line in lines)
    holes = [int(line.split(":")[1]) for line in lines if line.startswith("hole:")]
    assert int(fields["safe"]) == lsn(safe) and int(fields["read"]) == lsn(read), fields
    assert int(fields["ncsn"]) == len(holes), fields
    return holes


def confirm_published(cur, end):
    deadline = time.monotonic() + 10
    while query(cur, "SELECT pg_published_csn()") != (end,):
        assert time.monotonic() < deadline, ("publication not at", end)
        time.sleep(0.01)


def compare_tp(cur, completed):
    # Same RR snapshot in every mode, with all successors and no stalled row.
    for mode in ("legacy", "csn", "verify"):
        cur.execute(f"SET LOCAL csn_visibility={mode}")
        actual = query(cur, ROWS)
        assert actual == (None, completed + 1, 0, completed + 1, False), (mode, actual)


def stress(data, stack, seconds):
    def connect(name):
        conn = psycopg2.connect(
            host=str(data.parent), dbname="postgres", application_name=name, connect_timeout=5
        )
        stack.callback(conn.close)
        conn.autocommit = True
        return conn.cursor()

    tp, ap, old_tp, slow = (connect(name) for name in ("observer", "ap", "old_tp", "csn_stall"))
    writers = [connect(f"writer_{i}") for i in range(WRITERS)]
    assert len({cur.connection.get_backend_pid() for cur in writers}) == WRITERS
    tp.execute("SET csn_visibility=verify")
    tp.execute("CREATE TABLE fanout(id int PRIMARY KEY)")
    tp.execute("INSERT INTO fanout VALUES (0)")
    tp.execute("CHECKPOINT")
    before = query(tp, "SELECT pg_safe_csn()")[0]
    confirm_published(tp, before)
    initial = shared_bytes(tp)
    baseline = stats(tp)["csn_visibility_checks_total"]
    expected_ap = (before, 1, 0, 0, False)

    # All writers must hold distinct transactions before the first wave commits.
    ready = Barrier(WRITERS, timeout=8)

    def write(cur, key):
        first_wave = key <= WRITERS + 1
        if first_wave:
            cur.execute("BEGIN")
        cur.execute("INSERT INTO fanout VALUES (%s)", (key,))
        if first_wave:
            ready.wait()
            cur.execute("COMMIT")

    slow.execute("SET statement_timeout='40s'")
    slow.execute("BEGIN")
    blocked = query(slow, "INSERT INTO fanout VALUES (1) RETURNING xmin::text")[0]
    armed, held = data / "test-csn-armed", data / "test-csn-held"
    with ThreadPoolExecutor(WRITERS + 1) as pool:
        armed.touch()
        started = time.monotonic()
        pending = pool.submit(slow.execute, "COMMIT")
        try:
            while not held.is_file():
                assert not pending.done() and time.monotonic() - started < 5, "missed CSN barrier"
                time.sleep(0.01)
            start = time.monotonic()
            next_check = start
            completed, lag, peak_growth = 0, 0, 0
            checks = baseline
            while True:
                jobs = [pool.submit(write, cur, completed + i + 2) for i, cur in enumerate(writers)]
                _, waiting = wait(jobs, timeout=10)
                assert not waiting, f"{len(waiting)} successors stalled behind T1"
                for job in jobs:
                    job.result()
                completed += WRITERS
                assert not pending.done() and time.monotonic() - started < 27
                done = time.monotonic() - start >= seconds and completed >= WRITERS * 3
                if time.monotonic() < next_check and not done:
                    continue

                if completed == WRITERS:
                    ap.execute(AP)
                    ap.execute("SET LOCAL csn_visibility=legacy")
                    old_tp.execute(RR)
                    compare_tp(old_tp, WRITERS)
                assert query(ap, ROWS) == expected_ap
                tp.execute(AP)
                assert query(tp, ROWS) == expected_ap
                assert exceptions(tp, data, before, before) == []
                tp.execute("COMMIT")

                tp.execute(RR)
                compare_tp(tp, completed)
                assert query(tp, "SELECT pg_xact_csn(%s)", blocked) == (None,)
                sample = stats(tp)
                tail = sample["csn_max_published_lsn"]
                assert sample["csn_safe_lsn"] == sample["csn_durable_lsn"] == before, sample
                assert sample["csn_inflight_count"] == sample["csn_hole_count"] == 1, sample
                assert sample["csn_safe_lag_bytes"] == lsn(tail) - lsn(before) > lag, sample
                assert sample["csn_oldest_hole_seconds"] > 0, sample
                assert sample["csn_visibility_checks_total"] >= checks + completed, sample
                assert sample["csn_visibility_mismatch_total"] == 0, sample
                holes = exceptions(tp, data, before, tail)
                if completed == WRITERS:
                    (hole,) = holes
                    assert lsn(before) < hole < lsn(tail)
                assert holes == [hole], holes
                tp.execute("COMMIT")

                # Compare the same idle writer sessions after each completed wave.
                # The shared structures and the single exception cannot grow with
                # the number of later commits. Also report private allocator drift.
                assert shared_bytes(tp) == initial
                probes = [pool.submit(query, cur, MEMORY) for cur in writers]
                sizes = [probe.result(timeout=10)[0] for probe in probes]
                if completed == WRITERS:
                    warm = sizes
                peak_growth = max(
                    peak_growth, max(n - base for n, base in zip(sizes, warm, strict=True))
                )
                lag = sample["csn_safe_lag_bytes"]
                checks = sample["csn_visibility_checks_total"]
                print(
                    f"held={sample['csn_oldest_hole_seconds']:.2f}s commits={completed} "
                    f"lag={lag} writer_bytes={min(sizes)}..{max(sizes)} peak_growth={peak_growth}",
                    flush=True,
                )
                if done:
                    break
                next_check = time.monotonic() + 1

            distinct, first, last = query(
                tp,
                "SELECT count(DISTINCT csn), min(csn), max(csn) FROM "
                "(SELECT pg_xact_csn(xmin::text::xid8) AS csn FROM fanout WHERE id>1) t",
            )
            assert (distinct, last) == (completed, tail), (distinct, last, completed, tail)
            assert hole < lsn(first)
            assert query(tp, "SELECT pg_safe_csn(), pg_published_csn()") == (before, before)
            # The wrapper's 30 s escape hatch cannot be what freed the writers.
            assert not pending.done() and time.monotonic() - started < 27
        finally:
            armed.unlink(missing_ok=True)
            held.unlink(missing_ok=True)
        pending.result(timeout=5)

    assert lsn(query(tp, "SELECT pg_xact_csn(%s)", blocked)[0]) == hole
    confirm_published(tp, tail)
    assert query(ap, ROWS) == expected_ap
    compare_tp(old_tp, WRITERS)
    old_tp.execute("COMMIT")
    ap.execute("COMMIT")
    for begin, cutoff in ((RR, None), (AP, tail)):
        tp.execute(begin)
        assert query(tp, ROWS) == (cutoff, completed + 2, 0, completed + 1, True)
        assert exceptions(tp, data, tail, tail) == []
        tp.execute("COMMIT")
    drained = stats(tp)
    assert drained["csn_safe_lsn"] == drained["csn_durable_lsn"] == tail, drained
    assert drained["csn_max_published_lsn"] == tail, drained
    assert drained["csn_inflight_count"] == drained["csn_hole_count"] == 0, drained
    assert drained["csn_safe_lag_bytes"] == drained["csn_oldest_hole_seconds"] == 0, drained
    assert drained["csn_visibility_mismatch_total"] == 0, drained
    assert shared_bytes(tp) == initial
    print(
        f"CSN prefix {before} -> {tail}, commits={completed}, "
        f"checks={drained['csn_visibility_checks_total'] - baseline}, mismatches=0"
    )
    print(f"fixed shmem={initial}, writers={WRITERS}, peak context growth={peak_growth} bytes")


def check(bindir, server, root, seconds):
    data, log = root / "data", root / "postgres.log"

    def ctl(*args):
        subprocess.run([bindir / "pg_ctl", "-D", data, "-w", *args], check=True, timeout=60)

    subprocess.run(
        [
            bindir / "initdb",
            "-D",
            data,
            "--auth-local=peer",
            "--auth-host=reject",
            "--no-locale",
            "-E",
            "UTF8",
        ],
        check=True,
        timeout=60,
    )
    with (data / "postgresql.conf").open("a") as config:
        config.write(f"""
listen_addresses = ''
unix_socket_directories = '{str(root).replace("'", "''")}'
unix_socket_permissions = 0700
max_connections = 120
shared_preload_libraries = 'neon_rmgr'
wal_writer_delay = '10ms'
synchronous_commit = on
statement_timeout = '10s'
autovacuum = off
""")
    try:
        ctl("-p", server, "-l", log, "start")
        with ExitStack() as stack:
            stress(data, stack, seconds)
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
    parser.add_argument("--seconds", type=int, default=12, choices=range(1, 21))
    args = parser.parse_args()
    if not __debug__ or os.geteuid() == 0:
        parser.error("run without -O as a non-root user")
    for key in tuple(os.environ):
        if key.startswith("PG"):
            del os.environ[key]
    with tempfile.TemporaryDirectory(prefix="csn-stress-") as root:
        check(args.bindir.resolve(), args.test_server.resolve(), Path(root), args.seconds)
    print("CSN long-hole stress passed")
