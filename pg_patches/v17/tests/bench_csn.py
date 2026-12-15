"""Interleave isolated, disposable PG17 pgbench runs for the V3 A–E comparison.

The root must contain installations named perf-A to perf-D. D and E use the
same production binary. B and C must be built with bench_controls.py. Each
trial creates a fresh local cluster. Run as an unprivileged user on an idle
machine. Use a memory-backed --log-dir to keep logging away from the WAL disk.
"""

import argparse
import hashlib
import json
import math
import os
import re
import shlex
import statistics
import subprocess
import tempfile
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, wait
from pathlib import Path
from typing import Any

import psycopg2

MODES = {"A": None, "B": "legacy", "C": "legacy", "D": "legacy", "E": "csn"}
CONTROL_VERSIONS = {"A": 1700, "B": 17062, "C": 17063, "D": 17052, "E": 17052}


def psql(cur, sql):
    cur.execute(sql)
    return cur.fetchone()[0]


def quantiles(logs: Path, expected: int, hist_file: Path | None = None) -> dict[str, int]:
    histogram: Counter[int] = Counter()
    for path in logs.glob("txn.*"):
        with path.open("rb") as samples:
            for line in samples:
                histogram[int(line.split(maxsplit=3)[2])] += 1
    if not expected or histogram.total() != expected:
        raise ValueError(f"expected {expected} pgbench samples, saw {histogram.total()}")
    result: dict[str, int] = {}
    cumulative = 0
    bins = sorted(histogram.items())
    for usec, n in bins:
        cumulative += n
        for pct in (50, 95, 99):
            if cumulative >= math.ceil(expected * pct / 100):
                result.setdefault(f"p{pct}_us", usec)
    # Preserve exact microsecond counts before the per-transaction logs disappear.
    if hist_file is not None:
        hist_file.write_text(json.dumps(bins, separators=(",", ":")) + "\n")
    return result


def pgbench_field(output: str, pattern: str) -> str:
    match = re.search(pattern, output)
    if not match:
        raise ValueError(f"missing pgbench field {pattern!r} in {output!r}")
    return match[1]


def build_info(binary: Path) -> dict[str, Any]:
    env = {**os.environ, "LC_ALL": "C", "LD_LIBRARY_PATH": str(binary.parent / "lib")}

    def output(*cmd):
        return subprocess.check_output(cmd, text=True, env=env).strip()

    version = output(binary / "pgbench", "--version")
    if version != "pgbench (PostgreSQL) 17.5" or output(binary / "pg_config", "--version") != (
        "PostgreSQL 17.5"
    ):
        raise ValueError(f"unexpected pgbench or PostgreSQL version at {binary}")
    flags = shlex.split(output(binary / "pg_config", "--configure"))
    return {
        "configure": [flag for flag in flags if not flag.startswith("--prefix=")],
        "pgbench": version,
        "sha256": {
            name: hashlib.sha256((binary / name).read_bytes()).hexdigest()
            for name in ("pgbench", "postgres", "initdb")
        },
    }


def sample(cur, mode: str) -> dict[str, Any]:
    # This is a sample of LWLock waiters. It cannot measure spinlock contention
    # inside WAL reservation, or holes that open and close between two samples.
    csn = (
        "SELECT 0 AS csn_hole_count, 0 AS csn_oldest_hole_seconds"
        if mode == "A"
        else "SELECT csn_hole_count, csn_oldest_hole_seconds FROM pg_csn_stats()"
    )
    row = psql(
        cur,
        "SELECT json_build_object('clients', clients, 'wal_insert_waiters', wal_insert, "
        "'wal_write_waiters', wal_write, 'holes', csn_hole_count, "
        "'oldest_hole_seconds', csn_oldest_hole_seconds) FROM "
        "(SELECT count(*) AS clients, count(*) FILTER (WHERE wait_event_type = 'LWLock' "
        "AND wait_event = 'WALInsert') AS wal_insert, count(*) FILTER "
        "(WHERE wait_event_type = 'LWLock' AND wait_event = 'WALWrite') AS wal_write "
        "FROM pg_stat_activity WHERE application_name = 'pgbench') AS activity "
        f"CROSS JOIN ({csn}) AS progress",
    )
    if not isinstance(row, dict):
        raise ValueError(f"invalid wait sample: {row!r}")
    return row


def stats(cur, mode: str) -> dict[str, Any]:
    data = {
        "wal": psql(cur, "SELECT (pg_current_wal_insert_lsn() - '0/0')::bigint"),
        "history": psql(cur, "SELECT count(*) FROM pgbench_history"),
        "accounts_bytes": psql(cur, "SELECT pg_relation_size('pgbench_accounts')"),
        "slru": psql(
            cur,
            "SELECT json_object_agg(name, json_build_array(blks_hit, blks_read, blks_written)) "
            "FROM pg_stat_slru",
        ),
    }
    if mode != "A":
        data["csn"] = psql(cur, "SELECT row_to_json(s) FROM pg_catalog.pg_csn_stats() s")
    return data


def footprint(cur):
    cur.execute("CREATE TABLE bench_toast(i int, data text)")
    cur.execute("ALTER TABLE bench_toast ALTER COLUMN data SET STORAGE EXTERNAL")
    cur.execute(
        "INSERT INTO bench_toast SELECT i, repeat(md5(i::text),128) FROM generate_series(1,10000) i"
    )
    return psql(
        cur,
        "SELECT json_build_object('rows',10000,'heap_bytes',pg_relation_size(oid),"
        "'toast_bytes',pg_relation_size(reltoastrelid)) "
        "FROM pg_class WHERE oid='bench_toast'::regclass",
    )


def trial(args, mode, clients, iteration, work: Path, logs: Path):
    binary = args.root / ("perf-" + ("D" if mode == "E" else mode)) / "bin"
    label = f"{mode}-{clients}-{iteration}"
    data = work / "data"
    server_log = args.output / f"{label}.log"
    env = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
    env.update(PGHOST=str(work), PGPORT="5432", PGDATABASE="postgres", LC_ALL="C")
    env["LD_LIBRARY_PATH"] = str(binary.parent / "lib")
    ctl = [binary / "pg_ctl", "-D", data, "-w"]
    pgbench = [binary / "pgbench", "-n", "-M", "prepared", "-b", args.workload]
    pgbench += ["-c", str(clients), "-j", str(min(clients, 8))]
    seed = 170005 + 2 * iteration

    def run(cmd, timeout=300):
        return subprocess.run(
            cmd, env=env, check=True, text=True, stdout=subprocess.PIPE, timeout=timeout
        ).stdout

    run([binary / "initdb", "-A", "trust", "--no-locale", "-E", "UTF8", "-D", data])
    settings = [
        "listen_addresses=''",
        "unix_socket_permissions=0700",
        f"unix_socket_directories='{str(work).replace(chr(39), chr(39) * 2)}'",
        f"max_connections={max(clients + 8, 100)}",
        "shared_buffers='1GB'",
        "checkpoint_timeout='30min'",
        "max_wal_size='4GB'",
        "autovacuum=off",
        "fsync=on",
        "full_page_writes=on",
        "synchronous_commit=on",
    ]
    if mode != "A":
        settings.extend(["shared_preload_libraries='neon_rmgr'", f"csn_visibility={MODES[mode]}"])
    with (data / "postgresql.conf").open("a") as config:
        config.write("\n" + "\n".join(settings) + "\n")
    run([*ctl, "-l", server_log, "start"])
    try:
        run([binary / "pgbench", "-i", "-I", "dtGvp", "-s", str(args.scale)])
        conn = psycopg2.connect(host=str(work), port=5432, dbname="postgres")
        conn.autocommit = True
        try:
            with conn.cursor() as cur:
                if mode != "A":
                    assert psql(cur, "SHOW csn_visibility") == MODES[mode]
                else:
                    assert psql(cur, "SELECT to_regprocedure('pg_csn_stats()')") is None
                assert psql(cur, "SHOW server_version_num") == "170005"
                control = psql(cur, "SELECT pg_control_version FROM pg_control_system()")
                if control != CONTROL_VERSIONS[mode]:
                    raise ValueError(f"unexpected control version {control} in mode {mode}")
                sizes = footprint(cur)
                sizes["initial_accounts_bytes"] = psql(
                    cur, "SELECT pg_relation_size('pgbench_accounts')"
                )
                sizes["block_size"] = int(psql(cur, "SHOW block_size"))
                cur.execute("CHECKPOINT")
                assert psql(cur, "SELECT sum(abalance) FROM pgbench_accounts") == 0
                run(
                    [*pgbench, "--random-seed", str(seed), "-T", str(args.warmup)],
                    timeout=args.warmup + 120,
                )
                before = stats(cur, mode)
                started = time.time()
                measured = [*pgbench, "--random-seed", str(seed + 1), "-T", str(args.seconds)]
                measured.extend(["-l", f"--log-prefix={logs / 'txn'}"])
                samples = []
                with ThreadPoolExecutor(max_workers=1) as pool:
                    task = pool.submit(run, measured, timeout=args.seconds + 120)
                    while not wait([task], timeout=0.2).done:
                        samples.append(sample(cur, mode))
                    output = task.result()
                after = stats(cur, mode)
                (args.output / f"{label}.txt").write_text(output)
                count = int(pgbench_field(output, r"actually processed: (\d+)"))
                assert int(pgbench_field(output, r"failed transactions: (\d+)")) == 0
                assert after["history"] - before["history"] == (
                    0 if args.workload == "select-only" else count
                )
                if mode != "A":
                    csn = after["csn"]
                    # Differential correctness is tested separately in verify mode.
                    assert csn["csn_visibility_checks_total"] == 0
                    assert csn["csn_hole_count"] == csn["csn_inflight_count"] == 0
                    assert (csn["csn_safe_lsn"] == "0/0") == (mode in ("B", "C"))
                    if args.workload != "select-only":
                        assert psql(
                            cur,
                            "SELECT pg_xact_csn(xmin::text::xid8) IS NOT NULL "
                            "FROM pgbench_history LIMIT 1",
                        ) == (mode != "B")
                return {
                    "mode": mode,
                    "iteration": iteration,
                    "clients": clients,
                    "workload": args.workload,
                    "started": started,
                    "control_version": control,
                    "seed": seed + 1,
                    "samples": samples,
                    "transactions": count,
                    "tps": float(pgbench_field(output, r"tps = ([0-9.]+)")),
                    **quantiles(logs, count, args.output / f"{label}.hist.json"),
                    "wal_per_tx": (after["wal"] - before["wal"]) / count,
                    "footprint": sizes,
                    "before": before,
                    "after": after,
                }
        finally:
            conn.close()
    finally:
        run([*ctl, "-m", "fast", "stop"])


def summarize(rows):
    groups: dict[tuple[int, str], list[dict[str, Any]]] = {}
    for row in rows:
        groups.setdefault((row["clients"], row["mode"]), []).append(row)
    return [
        {
            "clients": clients,
            "mode": mode,
            "trials": len(values),
            **{
                key: statistics.median(x[key] for x in values)
                for key in ("tps", "p50_us", "p95_us", "p99_us", "wal_per_tx")
            },
        }
        for (clients, mode), values in sorted(groups.items())
    ]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--log-dir", type=Path, default=Path("/dev/shm"))
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--warmup", type=int, default=10)
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--scale", type=int, default=10)
    parser.add_argument("--clients", type=int, nargs="+", default=[1, 16, 64])
    parser.add_argument("--modes", choices=MODES, nargs="+", default=list(MODES))
    parser.add_argument(
        "--workload", choices=["simple-update", "tpcb-like", "select-only"], default="simple-update"
    )
    args = parser.parse_args()
    if not __debug__:
        parser.error("this benchmark requires Python assertions to validate each trial")
    if len(set(args.modes)) != len(args.modes) or len(set(args.clients)) != len(args.clients):
        parser.error("choose distinct modes and client counts")
    if min(args.rounds, args.warmup, args.seconds, args.scale, *args.clients) <= 0:
        parser.error("rounds, durations, scale and clients must be positive")
    args.root = args.root.resolve()
    args.output = args.output.resolve()
    args.output.mkdir(mode=0o700)
    metadata = dict(vars(args))
    installations = sorted({"D" if mode == "E" else mode for mode in args.modes})
    builds = {m: build_info(args.root / f"perf-{m}/bin") for m in installations}
    if len({tuple(build["configure"]) for build in builds.values()}) != 1:
        parser.error("different pg_config --configure options between benchmark builds")
    metadata["builds"] = builds
    (args.output / "config.json").write_text(json.dumps(metadata, default=str, indent=2))
    rows = []
    for i in range(args.rounds):
        for clients in args.clients:
            # Each mode occupies each place once per complete rotation.
            offset = i % len(args.modes)
            for mode in args.modes[offset:] + args.modes[:offset]:
                with (
                    tempfile.TemporaryDirectory(dir=args.root, prefix="trial-") as work,
                    tempfile.TemporaryDirectory(dir=args.log_dir, prefix="samples-") as logs,
                ):
                    row = trial(args, mode, clients, i, Path(work), Path(logs))
                rows.append(row)
                with (args.output / "results.jsonl").open("a") as result:
                    print(json.dumps(row), file=result)
                print(i, clients, mode, row["tps"], row["p99_us"], flush=True)
                (args.output / "medians.json").write_text(json.dumps(summarize(rows), indent=2))


if __name__ == "__main__":
    main()
