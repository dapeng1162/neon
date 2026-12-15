"""Check the CSN lookup horizon on a PG17 primary and a streaming standby."""

import argparse
import os
import subprocess
import tempfile
import time
from contextlib import closing
from pathlib import Path

import psycopg2


def check(bindir: Path, root: Path, *, shutdown: bool) -> None:
    primary, standby = root / "primary", root / "standby"

    def run(program, *args):
        subprocess.run([bindir / program, *args], check=True, timeout=90)

    def start(data):
        run("pg_ctl", "-D", data, "-l", data.with_suffix(".log"), "-w", "start")

    def stop(data, mode="fast"):
        run("pg_ctl", "-D", data, "-m", mode, "-w", "stop")

    def query(data, sql, *args, db="postgres"):
        with closing(
            psycopg2.connect(
                host=str(data.with_suffix(".sock")),
                port=5432,
                dbname=db,
                connect_timeout=5,
            )
        ) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute(sql, args)
                return cur.fetchone() if cur.description else None

    def catch_up():
        (target,) = query(primary, "SELECT pg_current_wal_flush_lsn()")
        deadline = time.monotonic() + 20
        while query(standby, "SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn", target) != (True,):
            assert time.monotonic() < deadline, f"standby did not reach {target}"
            time.sleep(0.02)

    def configure(data):
        data.with_suffix(".sock").mkdir()
        with (data / "postgresql.conf").open("a") as config:
            config.write(f"""
listen_addresses = ''
unix_socket_directories = '{data.with_suffix(".sock")}'
shared_preload_libraries = 'neon_rmgr'
autovacuum = off
checkpoint_timeout = '30min'
statement_timeout = '20s'
""")

    run(
        "initdb",
        "-D",
        primary,
        "--auth-local=peer",
        "--auth-host=reject",
        "--no-locale",
        "-E",
        "UTF8",
    )
    configure(primary)
    try:
        start(primary)
        query(primary, "ALTER DATABASE template0 ALLOW_CONNECTIONS true")
        query(primary, "CREATE TABLE history (id int)")
        insert = "INSERT INTO history VALUES (%s) RETURNING xmin::text"
        (old,) = query(primary, insert, 1)
        (old_csn,) = query(primary, "SELECT pg_xact_csn(%s)", old)
        assert old_csn is not None
        run(
            "pg_basebackup",
            "-h",
            primary.with_suffix(".sock"),
            "-p",
            "5432",
            "-D",
            standby,
            "-R",
            "-c",
            "fast",
        )
        configure(standby)
        start(standby)

        # Advance datfrozenxid in every database without leaving the first
        # CSNLOG segment. No CLOG_TRUNCATE advertises this new horizon.
        for db in ("postgres", "template1", "template0"):
            query(primary, "VACUUM (FREEZE, DISABLE_PAGE_SKIPPING)", db=db)
        (kept,) = query(primary, insert, 2)
        (kept_csn,) = query(primary, "SELECT pg_xact_csn(%s)", kept)
        assert kept_csn is not None and int(old) < int(kept) < 32768
        (frozen,) = query(primary, "SELECT min(datfrozenxid::text::bigint) FROM pg_database")
        assert int(old) < frozen <= int(kept)
        lookup = "SELECT pg_xact_status(%s), pg_xact_csn(%s), pg_xact_csn(%s)"
        checkpoint = "SELECT oldest_xid::text::bigint FROM pg_control_checkpoint()"
        catch_up()
        for data in (primary, standby):
            assert query(data, lookup, old, old, kept) == (
                "committed",
                old_csn,
                kept_csn,
            )

        if shutdown:
            # Leave the standby running across the primary restart. It must
            # consume the shutdown record even without a local restartpoint.
            stop(primary)
            start(primary)
        else:
            query(primary, "CHECKPOINT")
        query(primary, insert, 3)
        catch_up()
        assert query(primary, checkpoint) == (frozen,)
        # The standby must follow CHECKPOINT replay before its own restartpoint.
        assert query(standby, checkpoint)[0] <= int(old)
        for data in (primary, standby):
            observed = query(data, lookup, old, old, kept)
            status = None if shutdown and data == primary else "committed"
            assert observed == (status, None, kept_csn), (data, observed)
        stop(standby)

        # Startup advances oldestClogXid too, but CSN answers must stay stable.
        if not shutdown:
            for mode in ("immediate", "fast"):
                stop(primary, mode)
                start(primary)
                assert query(primary, lookup, old, old, kept) == (None, None, kept_csn)
        stop(primary)
    except BaseException:
        for data in (standby, primary):
            if (data / "postmaster.pid").exists():
                stop(data, "immediate")
            log = data.with_suffix(".log")
            if log.exists():
                print(log.read_text()[-4000:])
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bindir", type=Path)
    args = parser.parse_args()
    if not __debug__ or os.geteuid() == 0:
        parser.error("run without -O as a non-root user")
    for shutdown in (False, True):
        with tempfile.TemporaryDirectory(prefix="csn-horizon-") as tmp:
            check(args.bindir.resolve(), Path(tmp), shutdown=shutdown)
    print("CSN checkpoint horizon passed")
