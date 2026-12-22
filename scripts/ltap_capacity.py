#!/usr/bin/env python3
"""Collect or independently replay the PG17 ff30 retained-version diagnostic."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import tempfile
from bisect import bisect_left
from collections import Counter
from pathlib import Path
from typing import Any

from ltap_baseline import check_cases, check_report, run_cases
from ltap_engine_mix import (
    DEFERRED_BINARIES,
    HELD_VERSION,
    PAGE_COUNTERS,
    check_barriers,
    check_mappings,
    position,
    provider_installation,
    valid_xid,
)
from ltap_guard_mix import BASES, _identity
from ltap_scan import SMALL, _expected

CASE = "test_ltap_capacity"
PATH = f"test_runner/performance/{CASE}.py"
SOURCES = (
    PATH,
    "scripts/ltap_capacity.py",
    "test_runner/performance/test_ltap_engine_mix.py",
    "scripts/ltap_engine_mix.py",
    "test_runner/fixtures/ltap_cache.py",
)
US = 1_000_000
# Only the original prepared collector predates the writer's byte observation.
V1_COLLECTOR = "99199899b18884e90d0f57619689e007940db8ac313cb8e70cfb5bbf8c4f189f"
BUFFER_BYTES = {"256MB": 256 << 20, "16GB": 16 << 30}
# Freeze the exact SQL independently of the live fixture for offline replay.
PREPARED_REPORT = """PREPARE ltap_capacity_report AS SELECT fact.bucket, sum(amount * weight)
              FROM public.fact JOIN public.weights ON fact.bucket=weights.bucket
              GROUP BY fact.bucket ORDER BY fact.bucket"""


def require(ok: bool, message: str) -> None:
    if not ok:
        raise ValueError(message)


def ordered(*times: int) -> None:
    require(
        all(type(t) is int and t > 0 for t in times) and list(times) == sorted(times),
        "Inconsistent event order",
    )


def run(seconds: int, large: bool = False) -> Path:
    parent = Path(os.getenv("TEST_OUTPUT", "test_output")).resolve()
    parent.mkdir(parents=True, exist_ok=True)
    root = Path(tempfile.mkdtemp(prefix="capacity-", dir=parent))
    print(f"Capacity evidence under {root}", flush=True)
    pg = Path(os.environ["POSTGRES_DISTRIB_DIR"]).resolve()
    services = Path(os.environ["NEON_BIN"]).resolve()
    server = _identity(services, BASES["B"] if seconds == 1800 else None)
    installation = provider_installation(pg, True)
    buffers = "16GB" if large else "256MB"
    manifest = dict(
        version=2,
        primary_buffer_bytes=BUFFER_BYTES[buffers],
        seconds=seconds,
        layout="ff30",
        pg=installation,
        server=server,
        suffix="-std-fs" if os.getenv("PAGESERVER_VIRTUAL_FILE_IO_ENGINE") == "std-fs" else "",
        sources={p: hashlib.sha256(Path(p).read_bytes()).hexdigest() for p in SOURCES},
    )
    (root / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    os.environ.update(
        TEST_OUTPUT=str(root), LTAP_CAPACITY=str(seconds), LTAP_CAPACITY_BUFFERS=buffers
    )
    run_cases({PATH: (CASE,)}, lfc=True)
    require(
        installation == provider_installation(pg, True) and server == _identity(services, None),
        "Build changed",
    )
    return root


def read(root: Path, seconds: int) -> tuple[Path, dict[str, Any]]:
    m = json.loads((root / "manifest.json").read_text())
    require(
        type(m["version"]) is int
        and m["version"] in (1, 2)
        and m["seconds"] == seconds
        and m["layout"] == "ff30"
        and m["suffix"] in ("", "-std-fs"),
        "Wrong capacity profile",
    )
    hashes = [m["sources"][k] for k in SOURCES] + [m["pg"][k] for k in DEFERRED_BINARIES]
    for binary in ("pageserver", "safekeeper"):
        hashes.append(m["server"][binary + "_sha256"])
        require(
            '"testing"' in m["server"][binary]
            and (seconds == 30 or BASES["B"] in m["server"][binary]),
            "Wrong service",
        )
    require(all(re.fullmatch("[0-9a-f]{64}", h) for h in hashes), "Missing build identity")
    (folder,) = root.glob("ltap-*")
    expected = [f"{PATH}::{CASE}[release-pg17{m['suffix']}]"]
    check_cases(
        expected, [s for s in (folder / "collection.txt").read_text().splitlines() if "::" in s]
    )
    check_report(expected, folder / "results.xml")
    (path,) = folder.glob(f"{CASE}*/capacity.json")
    data = json.loads(path.read_text())
    header = (path.parent / "pgbench_init.stdout").read_text().splitlines()[0]
    require(
        header == f"# {m['pg']['prefix']}/v17/bin/pgbench -i -s1 -I dtGvp -F30 {data['dsn']}",
        "Wrong initialization command",
    )
    return path.parent, data


def check_buffers(manifest: dict[str, Any], data: dict[str, Any], large: bool) -> None:
    buffers = "16GB" if large else "256MB"
    require(
        data["layout"] == [buffers, 0, "on", "off", ["fillfactor=30"]],
        "Wrong primary layout",
    )
    collector = manifest["sources"][PATH]
    if manifest["version"] == 1:
        require(
            not large
            and collector == V1_COLLECTOR
            and "primary_buffer_bytes" not in manifest
            and "writer_buffers" not in data,
            "Invalid legacy buffer evidence",
        )
        return
    expected = BUFFER_BYTES[buffers]
    observed = data.get("writer_buffers")
    require(
        manifest["version"] == 2
        and collector != V1_COLLECTOR
        and type(manifest.get("primary_buffer_bytes")) is int
        and manifest["primary_buffer_bytes"] == expected
        and observed
        == dict(
            pid=data["writer_pid"], port=data["ports"]["primary"], xid=data["xid"], bytes=expected
        )
        and all(type(observed[k]) is int for k in ("pid", "port", "bytes")),
        "Buffer profile does not match the held writer",
    )


def check_identity(directory: Path, data: dict[str, Any]) -> None:
    ports = data["ports"]
    endpoints = data["endpoints"]
    require(
        all(re.fullmatch("[a-f0-9]{32}", data[k]) for k in ("tenant", "timeline"))
        and set(ports) == set(endpoints) == {"primary", "replica"}
        and all(type(p) is int and 0 < p <= 65535 for p in ports.values())
        and ports["primary"] != ports["replica"],
        "Invalid endpoint identities",
    )
    for role, port in ports.items():
        endpoint = endpoints[role]
        require(
            endpoint["tenant"] == data["tenant"]
            and endpoint["timeline"] == data["timeline"]
            and endpoint["port"] == port
            and endpoint["recovery"] is (role == "replica"),
            f"Wrong {role} endpoint",
        )
    # The archive can move. The original log prefix and the fixture's primary
    # connection string must still match every recorded pgbench command.
    output = Path(data["output_dir"])
    require(
        output.is_absolute()
        and ".." not in output.parts
        and output.parts[-2:] == directory.parts[-2:]
        and data["dsn"]
        == f"host=localhost port={ports['primary']} user=cloud_admin "
        "dbname=postgres options='-cstatement_timeout=120s '",
        "Wrong collection directory or primary DSN",
    )


def percentile(hist: Counter[int]) -> int:
    rank = (sum(hist.values()) * 99 + 99) // 100
    for latency in sorted(hist):
        rank -= hist[latency]
        if rank <= 0:
            return latency
    raise ValueError("No completions in observation interval")


def _edge(path: Path) -> tuple[int, int]:
    # Each worker owns four clients. Only their first records can define
    # the earliest start. PG17 logs the completion time in the last fields.
    seen = set()
    first = 1 << 63
    with path.open("rb") as f:
        for line in f:
            client, _, latency, _, sec, us = map(int, line.split())
            if client not in seen:
                first = min(first, sec * US + us - latency)
                seen.add(client)
                if len(seen) == 4:
                    break
        f.seek(max(0, path.stat().st_size - 256))
        *_, sec, us = map(int, f.read().splitlines()[-1].split())
    return first, sec * US + us


def transactions(
    directory: Path, data: dict[str, Any], name: str, starts: list[int]
) -> dict[str, Any]:
    run = data[name]
    pid = run["pid"]
    require(type(pid) is int and pid > 0, "Invalid pgbench PID")
    seconds = data["seconds"]
    main = name == "stream"
    duration = f"-T{seconds}" if main else "-t625"
    init = (directory / "pgbench_init.stdout").read_text().splitlines()[0]
    binary, sep, dsn = init.partition(" -i -s1 -I dtGvp -F30 ")
    lines = (directory / f"pgbench_{name}.stdout").read_text().splitlines()
    prefix = Path(data["output_dir"]) / name
    require(
        bool(sep and dsn)
        and dsn == data["dsn"]
        and lines[0]
        == f"{binary} -N -n -c16 -j4 --random-seed=42 {duration} -l --log-prefix={prefix} {dsn}",
        "Wrong pgbench command",
    )
    require(
        {
            "transaction type: <builtin: simple update>",
            "scaling factor: 1",
            "number of clients: 16",
            "number of threads: 4",
            "number of failed transactions: 0 (0.000%)",
            f"duration: {seconds} s" if main else "number of transactions per client: 625",
        }.issubset(lines),
        "Wrong workload",
    )
    paths = [directory / f"{name}.{pid}{'.' + str(i) if i else ''}" for i in range(4)]
    require(set(directory.glob(name + ".*")) == set(paths), "Missing or extra worker log")
    edges = list(map(_edge, paths))
    first = min(e[0] for e in edges)
    last = max(e[1] for e in edges)
    ordered(run["start_us"], first, last, run["end_us"])
    counts = [0] * 16
    client_ends = [0] * 16
    covered = [False] * len(starts)
    bounds = (
        [first + (5 if seconds == 30 else 300) * US, first + (15 if seconds == 30 else 900) * US]
        if main
        else []
    )
    histograms: list[Counter[int]] = [Counter() for _ in range(len(bounds) + 1)]
    opening: Counter[int] = Counter()
    closing: Counter[int] = Counter()
    for worker, path in enumerate(paths):
        previous = 0
        with path.open("rb") as raw:
            for line in raw:
                client, seq, latency, script, sec, us = map(int, line.split())
                end = sec * US + us
                # PG17 doLog reads the monotonic clock after measuring latency
                # and before the next transaction starts. Its constant epoch
                # shift cancels here. Equal microsecond timestamps are valid.
                begin = end - latency
                if (
                    client // 4 != worker
                    or seq != counts[client] + 1
                    or begin < client_ends[client]
                    or latency <= 0
                    or script != 0
                    or not 0 <= us < US
                    or end < previous
                    or begin < first
                    or end > last
                ):
                    raise ValueError("Invalid transaction sequence, latency or time")
                counts[client] = seq
                client_ends[client] = end
                previous = end
                if main:
                    slot = bisect_left(starts, begin)
                    while slot < len(starts) and starts[slot] <= end:
                        covered[slot] = True
                        slot += 1
                    if end < first + 5 * US:
                        opening[latency] += 1
                    if end > last - 5 * US:
                        closing[latency] += 1
                    index = 0 if end < bounds[0] else 1 if end < bounds[1] else 2
                else:
                    index = 0
                histograms[index][latency] += 1
    total = sum(counts)
    expected = str(total) if main else "10000/10000"
    require(
        min(counts) > 0
        and (main or counts == [625] * 16)
        and f"number of transactions actually processed: {expected}" in lines,
        "Transaction count mismatch",
    )
    require(all(covered), "Report started outside actual transactions")
    (rate,) = [
        float(m[1])
        for line in lines
        if (m := re.fullmatch(r"tps = ([\d.]+) \(without initial connection time\)", line))
    ]
    (connect,) = [
        float(m[1])
        for line in lines
        if (m := re.fullmatch(r"initial connection time = ([\d.]+) ms", line))
    ]
    require(
        rate > 0
        and abs(total * US / rate - (last - first)) <= 100000
        and total * US / rate + connect * 1000 <= run["elapsed_us"] + 5,
        "Printed transaction rate or elapsed time mismatch",
    )
    result: dict[str, Any] = dict(
        first_us=first, last_us=last, clients=counts, count=total, tps=rate
    )

    def metrics(counter: Counter[int], span: int) -> dict[str, Any]:
        n = sum(counter.values())
        return dict(count=n, tps=n * US / span, p99_us=percentile(counter))

    if main:
        require(
            run["elapsed_us"] >= seconds * US
            and total * US / rate + connect * 1000 >= seconds * US - 5,
            "Truncated timed run",
        )
        require(first < bounds[0] < bounds[1] < last, "Incomplete interval")
        result.update(
            opening=metrics(opening, 5 * US),
            closing=metrics(closing, 5 * US),
            intervals=[
                metrics(h, b - a)
                for h, a, b in zip(histograms, [first, *bounds], [*bounds, last], strict=True)
            ],
        )
    else:
        result["p99_us"] = percentile(histograms[0])
    return result


def reports(data: dict[str, Any], seconds: int) -> list[int]:
    samples = data["reports"]
    phases = ["build", "pending", *(["held"] * (seconds * 2)), "resolved"]
    require([s["phase"] for s in samples] == phases, "Incomplete report cadence")
    require(data["plan"].get("Custom Plan Provider") == "LTAPReport", "Missing accelerated plan")
    check_mappings(data, False)
    reader = data["mappings"]["after_first"]["reader"]["pid"]
    proof = data.get("prepared")
    require(
        data.get("explain") == "EXPLAIN (FORMAT JSON) EXECUTE ltap_capacity_report"
        and proof
        == dict(
            pid=reader,
            name="ltap_capacity_report",
            statement=PREPARED_REPORT,
            generic_plans=64 if seconds == 30 else 3604,
            custom_plans=0,
        )
        and all(type(proof[key]) is int for key in ("pid", "generic_plans", "custom_plans")),
        "Wrong prepared report or plan counts",
    )
    expected = [[k, v * 528] for k, v in _expected(SMALL)]
    previous = 0
    starts = []
    for i, s in enumerate(samples):
        phase = s["phase"]
        start = s["start_us"]
        ordered(previous + 1, start, s["end_us"])
        previous = s["end_us"]
        stats = s["stats"]
        groups = stats["groups"]
        action = s["action"]
        if action == "bypass":
            # collect_heap emits private 32768-row batches for the facts.
            batches = 2
            require(
                all(stats[k] == 0 for k in ("groups", "batches", "max_batch", "refreshed")),
                "Invalid bypass",
            )
        else:
            batches = groups
            require(
                2 <= groups <= 4
                and groups == stats["batches"]
                and 4096 <= stats["max_batch"] <= 128 * 291
                and groups * stats["max_batch"] >= SMALL,
                "Invalid cached batches",
            )
            if action in ("hit", "pending_hit"):
                require(stats["refreshed"] == stats["events"] == 0, "Invalid cache hit")
            elif action in ("build", "rebuild", "overflow"):
                require(stats["refreshed"] == groups, "Missing full refresh")
            else:
                require(
                    action in ("refresh", "pending_refresh") and 0 < stats["refreshed"] <= groups,
                    "Unknown report action",
                )
        require(
            s["pid"] == reader
            and s.get("query") == "EXECUTE ltap_capacity_report"
            and s["rows"] == expected
            and all(type(v) is int and v >= 0 for v in [*stats.values(), *s["engine"].values()])
            and stats["facts"] == SMALL
            and stats["products"] == 32
            and s["engine"]
            == dict(
                fact_rows=SMALL,
                fact_batches=batches,
                weight_rows=1024,
                weight_batches=1,
                join_rows=32,
            ),
            "Wrong report, provider path or image",
        )
        if phase == "held":
            due = data["stream"]["start_us"] + 250000 + (i - 2) * 500000
            require(due <= start <= due + 200000, "Missed scheduled report")
            starts.append(start)
    return starts


def observations(data: dict[str, Any], seconds: int) -> list[dict[str, Any]]:
    pid = data["writer_pid"]
    xid = data["xid"]
    monitor = data["mappings"]["before_plan"]["monitor"]["pid"]
    require(
        valid_xid(xid)
        and type(pid) is int
        and pid > 0
        and len({pid, monitor, data["reports"][0]["pid"]}) == 3,
        "Invalid backend identities",
    )
    waits = data["waits"]
    require([w["phase"] for w in waits] == ["init", "pending", "resolved"], "Incomplete fences")
    check_barriers(waits, HELD_VERSION, 1 << 64)
    for w in waits:
        require(
            w["monitor_pid"] == monitor and position(w["flush_lsn"]) < position(w["target"]),
            "Wrong replay fence",
        )
    require(
        waits[2]["start_ns"] - waits[1]["start_ns"] - waits[1]["elapsed_ns"]
        >= data["stream"]["elapsed_us"] * 1000,
        "Replay barriers do not cover the stream",
    )
    points = data["points"]
    cuts = [0, 5, 15, 30] if seconds == 30 else [0, 300, 900, 1800]
    require([p["point"] for p in points] == cuts, "Missing retention checkpoint")
    previous = position(waits[1]["polls"][-1]["replay_lsn"])
    stats = []
    for p in points:
        state = p["writer"]
        visible = p["visibility"]
        current = p["stats"]
        ordered(
            p["start_us"], state["at_us"], visible["start_us"], visible["end_us"], current["at_us"]
        )
        require(
            state["pid"] == pid
            and state["state"] == "idle in transaction"
            and state["assigned_xid"] == state["backend_xid"] == state["snapshot_xmin"] == xid,
            "Writer lost or horizon advanced",
        )
        actual = position(visible["replay_lsn"])
        require(
            visible["monitor_pid"] == monitor
            and visible["rows"] == [-2]
            and previous <= actual <= position(current["flush_lsn"]),
            "Wrong pending visibility",
        )
        if p["point"] not in (0, seconds):
            due = data["stream"]["start_us"] + p["point"] * US
            ordered(due, p["start_us"], current["at_us"], due + 2 * US)
        previous = actual
        stats.append(current)
    held = data["full"]["writer"]
    require(
        held["pid"] == pid
        and held["state"] == "idle in transaction"
        and held["backend_xid"] == held["assigned_xid"] == held["snapshot_xmin"] == xid,
        "Writer not held through page sampling",
    )
    end = data["released"]
    both = data["both"]
    require(
        end["pid"] == pid
        and end["state"] == "idle"
        and all(end[k] is None for k in ("assigned_xid", "backend_xid", "backend_xmin"))
        and valid_xid(end["snapshot_xmin"])
        and int(xid) < int(end["snapshot_xmin"]) <= 0xFFFFFFFF,
        "Writer not released",
    )
    require(
        both["monitor_pid"] == monitor
        and both["rows"] == [-2, -1]
        and previous <= position(waits[2]["polls"][0]["replay_lsn"])
        and position(data["full"]["stats"]["flush_lsn"]) < position(waits[2]["flush_lsn"])
        and position(waits[2]["polls"][-1]["replay_lsn"]) <= position(both["replay_lsn"]),
        "Missing resolved rows or replay",
    )
    samples = data["reports"]
    ordered(
        data["init"]["end_us"],
        waits[0]["at_us"],
        samples[0]["start_us"],
        samples[0]["end_us"],
        waits[1]["at_us"],
        points[0]["start_us"],
        stats[0]["at_us"],
        samples[1]["start_us"],
        samples[1]["end_us"],
        data["stream"]["start_us"],
        samples[-2]["end_us"],
        data["stream"]["end_us"],
        points[-1]["start_us"],
        stats[-1]["at_us"],
        data["full"]["start_us"],
        data["full"]["end_us"],
        data["full"]["stats"]["at_us"],
        held["at_us"],
        data["commit_start_us"],
        data["commit_end_us"],
        waits[2]["at_us"],
        both["start_us"],
        both["end_us"],
        end["at_us"],
        samples[-1]["start_us"],
        samples[-1]["end_us"],
        data["vacuum_start_us"],
        data["vacuum_end_us"],
        data["clean"]["start_us"],
        data["clean"]["end_us"],
        data["clean"]["stats"]["at_us"],
        data["reuse"]["start_us"],
        data["reuse"]["end_us"],
        data["reused"]["start_us"],
        data["reused"]["end_us"],
        data["reused"]["stats"]["at_us"],
    )
    return stats


def counters(data: dict[str, Any], stats: list[dict[str, Any]], total: int) -> list[dict[str, Any]]:
    more = [data[k]["stats"] for k in ("full", "clean", "reused")]
    fields = PAGE_COUNTERS | {
        "n_tup_upd",
        "n_tup_hot_upd",
        "n_tup_newpage_upd",
        "vacuum_count",
        "autovacuum_count",
    }
    all_stats = stats + more
    for sample in all_stats:
        require(
            sample["autovacuum"] == "on"
            and all(
                type(sample[k]) is int and sample[k] > 0 and sample[k] % 8192 == 0
                for k in ("heap_bytes", "index_bytes")
            )
            and all(
                str(sample[k]).isdigit() and int(sample[k]) > 0 and sample[k] == stats[0][k]
                for k in ("oid", "file")
            ),
            "Changed relation, allocation or autovacuum",
        )
        for k in fields | {"n_dead_tup"}:
            v = sample[k]
            require(
                (
                    type(v) is int
                    or (k == "getpage_wait_seconds_sum" and type(v) is float and math.isfinite(v))
                )
                and v >= 0,
                "Invalid account or getpage counter",
            )
    result = []
    for i, (a, b) in enumerate(zip(all_stats[:-1], all_stats[1:], strict=True)):
        delta = {k: b[k] - a[k] for k in fields}
        require(
            min(delta.values()) >= 0
            and position(b["flush_lsn"]) >= position(a["flush_lsn"])
            and delta["n_tup_hot_upd"] + delta["n_tup_newpage_upd"] <= delta["n_tup_upd"],
            "Counter or WAL regression",
        )
        if i < 3:
            require(
                delta["n_tup_upd"] > 0 and delta["heap_blks_hit"] + delta["heap_blks_read"] > 0,
                "No observed interval activity",
            )
            result.append(
                dict(
                    delta,
                    hot_fraction=delta["n_tup_hot_upd"] / delta["n_tup_upd"],
                    heap_growth=b["heap_bytes"] - a["heap_bytes"],
                    index_growth=b["index_bytes"] - a["index_bytes"],
                )
            )
    require(
        stats[0]["n_tup_upd"] == 0
        and [s["n_tup_upd"] for s in [stats[-1], *more]] == [total, total, total, total + 10000],
        "Updates do not match completions",
    )
    require(
        data["vacuum"] == "VACUUM"
        and data["vacuum_end_us"] > data["vacuum_start_us"]
        and more[1]["vacuum_count"] == more[0]["vacuum_count"] + 1,
        "Manual vacuum missing",
    )
    return result


def cleanup(data: dict[str, Any], total: int) -> dict[str, Any]:
    for key, n in (("before", total), ("after", total), ("final", total + 10000)):
        balance = data[key]
        require(
            balance["rows"] == 100000
            and balance["min"] == 1
            and balance["max"] == 100000
            and balance["history"] == n
            and balance["errors"] == 0
            and balance["delta"] == balance["balance"],
            "Account or history mismatch",
        )
    require(data["before"] == data["after"], "VACUUM changed balances")
    stages = [data[k] for k in ("full", "clean", "reused")]
    require(all(len(s["pages"]) == 2048 for s in stages), "Missing page anchors")
    recovered: dict[int, int] = {}
    reused: set[int] = set()
    for i, triple in enumerate(zip(*(s["pages"] for s in stages), strict=True)):
        for stage, p in zip(stages, triple, strict=True):
            require(
                p["aid"] == 1 + i * 47
                and 0 <= p["block"] < stage["stats"]["heap_bytes"] // 8192
                and 24 + 4 * p["offset"] <= p["lower"] <= p["upper"] <= 8192
                and p["lower"] % 4 == p["upper"] % 8 == 0
                and p["offset"] > 0
                and 0 <= p["old"] <= (p["lower"] - 24) // 4
                and type(p["length"]) is int
                and 24 <= p["length"] <= 8192 - p["upper"]
                and valid_xid(p["xmin"]),
                "Invalid anchor or page header",
            )
        full, clean, again = triple
        require(
            all(full[k] == clean[k] for k in ("block", "offset", "xmin", "length")),
            "Vacuum moved a live row",
        )
        occupied = (full["length"] + 7) // 8 * 8
        old, free, new = (p["upper"] - p["lower"] for p in triple)
        block = full["block"]
        if old < occupied <= free and full["old"] > clean["old"]:
            recovered[block] = free - old
            if (
                again["block"] == block
                and again["offset"] != clean["offset"]
                and int(again["xmin"]) >= int(data["released"]["snapshot_xmin"])
                and int(again["xmin"]) > int(clean["xmin"])
                and free - new >= occupied
            ):
                reused.add(block)
    require(bool(reused), "No measured reuse of reclaimed space on previously full pages")
    return dict(
        recovered_pages=len(recovered),
        recovered_bytes=sum(recovered.values()),
        reused_pages=len(reused),
        vacuum_us=data["vacuum_end_us"] - data["vacuum_start_us"],
        reuse_us=data["reuse"]["elapsed_us"],
        reuse_heap_growth=stages[2]["stats"]["heap_bytes"] - stages[1]["stats"]["heap_bytes"],
    )


def capacity_failures(stream: dict[str, Any], samples: list[dict[str, Any]]) -> list[str]:
    failures = []
    for name, metric in zip(
        ("first interval", "second interval", "last interval", "closing"),
        [*stream["intervals"], stream["closing"]],
        strict=True,
    ):
        loss = 100 * (1 - metric["tps"] / stream["opening"]["tps"])
        if loss > 20:
            failures.append(f"{name} TPS lost {loss:.3f}% against first five seconds")
    bad = Counter(
        s["action"]
        for s in samples
        if s["action"] != {"build": "build", "resolved": "hit"}.get(s["phase"], "pending_hit")
    )
    if bad:
        failures.append(f"Unexpected report actions {dict(bad)}")
    return failures


def validate(
    directory: Path, data: dict[str, Any], seconds: int, large: bool = False
) -> dict[str, Any]:
    check_identity(directory, data)
    manifest = json.loads((directory.parent.parent / "manifest.json").read_text())
    check_buffers(manifest, data, large)
    require(
        seconds in (30, 1800)
        and data["seconds"] == seconds
        and data["replica"] == ["32MB", 256 << 20, "read committed", "on", "on"]
        and "done in " in (directory / "pgbench_init.stderr").read_text(),
        "Invalid setup or duration",
    )
    for name in ("init", "stream", "reuse"):
        r = data[name]
        require(
            0 < r["elapsed_us"] and abs(r["end_us"] - r["start_us"] - r["elapsed_us"]) <= 10000,
            "Inconsistent pgbench clocks",
        )
    starts = reports(data, seconds)
    stats = observations(data, seconds)
    stream = transactions(directory, data, "stream", starts)
    reuse = transactions(directory, data, "reuse", [])
    delta = counters(data, stats, stream["count"])
    summary = cleanup(data, stream["count"])
    latency = Counter(s["end_us"] - s["start_us"] for s in data["reports"] if s["phase"] == "held")
    result = dict(
        seconds=seconds,
        tenant=data["tenant"],
        timeline=data["timeline"],
        ports=data["ports"],
        prepared=data["prepared"],
        stream=stream,
        reuse=reuse,
        cleanup=summary,
        counters=delta,
        actions=dict(Counter(s["action"] for s in data["reports"])),
        report_p99_us=percentile(latency),
        failures=capacity_failures(stream, data["reports"]),
    )
    if manifest["version"] == 2:
        result["primary_buffer_bytes"] = data["writer_buffers"]["bytes"]
    return result


def summarize(root: Path, seconds: int, large: bool = False) -> dict[str, Any]:
    directory, data = read(root, seconds)
    return validate(directory, data, seconds, large)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument(
        "--large", action="store_true", help="Use the isolated 16 GiB primary profile"
    )
    parser.add_argument("--replay", type=Path)
    args = parser.parse_args()
    seconds = 30 if args.smoke else 1800
    root = args.replay or run(seconds, args.large)
    result = summarize(root, seconds, args.large)
    path = root / "summary.json"
    if args.replay:
        require(json.loads(path.read_text()) == result, "Stored summary differs from raw evidence")
    else:
        path.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))
