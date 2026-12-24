#!/usr/bin/env python3
"""Run or replay the PG17 publication coexistence matrix."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import statistics
import tempfile
from bisect import bisect_left
from pathlib import Path
from typing import Any

from ltap_baseline import PHASE4_BASES, check_cases, check_report, run_cases
from ltap_engine_mix import (
    DEFERRED_BINARIES,
    PROMPT_VERSION,
    check_barriers,
    check_mappings,
    provider_installation,
)
from ltap_guard_mix import BASES, _identity, _lsn
from ltap_prototypes import HIGHER, LOWER
from ltap_scan import SMALL, _expected

CASE = "test_runner/performance/test_ltap_coexist.py"
NAME = "test_ltap_coexist"
PAGES = {"P": 8, "Q": 32, "R": 128, "Y": 32, "I": 8, "J": 8}
RECORD = re.compile(
    r"table public.items: (INSERT|UPDATE): id\[integer\]:(\d+) value\[text\]:'([a-z]+)'"
)
Data = dict[str, Any]


def require(condition: object, message: str) -> None:
    if not condition:
        raise ValueError(message)


def _sha(path: Path) -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def _clock(data: Data, first: tuple[int, int]) -> int:
    """Check the two independent startup brackets and every PG17 log projection."""
    clock = data["clock"]
    before, after = clock["anchors"]
    for left, mono, right in (before, after):
        require(
            all(type(t) is int and t > 0 for t in (left, mono, right))
            and 0 <= right - left <= 50_000,
            "invalid startup clock bracket",
        )
    lo = max(before[0] - before[1], after[0] - after[1])
    hi = min(before[2] - before[1], after[2] - after[1])
    offset = clock["offset_us"]
    require(
        lo <= hi
        and type(offset) is int
        and offset == (lo + hi) // 2000
        and before[2] < after[0]
        and before[1] == data["origin_ns"] < after[1] <= before[1] + 1_000_000_000
        and data["wall_origin_us"] == before[2] // 1000
        and before[1] // 1000 + (hi + 999) // 1000 < first[0]
        and first[1] <= after[1] // 1000 + lo // 1000,
        "unmatched pgbench startup clocks or first transaction",
    )

    def check(record: Data, *fields: str) -> None:
        for field in fields:
            ns, us = record[field + "_ns"], record[field + "_us"]
            wall = record["wall_" + field + "_us"]
            require(
                all(type(t) is int and t > 0 for t in (ns, us, wall)) and us == ns // 1000 + offset,
                "incorrect pgbench time projection",
            )

    check(data, "origin")
    for event in data["events"]:
        check(event, "ack")
        if "attempts" in event:
            check(event, "done")
            for attempt in event["attempts"]:
                check(attempt, "start", "commit")
    if "reports" in data:
        proof = data["reports"]
        for sample in (proof["first"], proof["repeat"], *proof["samples"]):
            check(sample, "start", "inner_start", "inner_end", "end")
            require(
                sample["start_ns"]
                <= sample["inner_start_ns"]
                < sample["inner_end_ns"]
                <= sample["end_ns"],
                "unordered report monotonic bounds",
            )
    # Allow for truncation of both clocks to microseconds, in either order.
    return int(max(offset - lo // 1000, (hi + 999) // 1000 - offset)) + 1


def transactions(directory: Path, data: Data) -> tuple[Data, list[tuple[int, int]]]:
    """Match all three invocations, including the database used by pgbench -i."""
    port = data["port"]
    output = Path(data["output_dir"])
    # Archives may move. Preserve the run and case suffix and compare all
    # command lines with the original absolute path and primary DSN.
    require(
        type(port) is int
        and 0 < port <= 65535
        and data["endpoints"] == {k: [port, False, "cloud_admin"] for k in ("workload", "source")}
        and output.is_absolute()
        and ".." not in output.parts
        and output.parts[-2:] == directory.parts[-2:]
        and data["dsn"]
        == f"host=localhost port={port} user=cloud_admin dbname={data['workload'][0]} "
        "options='-cstatement_timeout=120s '",
        "wrong primary, port, DSN or original output directory",
    )
    headers: dict[str, str] = {}
    for path in directory.glob("pgbench_*.*"):
        lines = path.read_text().splitlines()
        if path.suffix in (".stderr", ".stdout") and lines:
            previous = headers.setdefault(path.stem, lines[0])
            require(previous == lines[0], "mismatched pgbench headers")
    require(len(headers) == 3, "unexpected pgbench invocation")
    (init,) = [h for h in headers.values() if " -i " in h]
    (init_log,) = [
        path for path in directory.glob("pgbench_*.stderr") if headers.get(path.stem) == init
    ]
    require(
        any(line.startswith("done in ") for line in init_log.read_text().splitlines()),
        "incomplete pgbench initialization",
    )
    prefix, dsn = init.split(" -i -s1 -I dtGvp -F30 ")
    require(
        prefix == f"# {data['build']['pg']}/v17/bin/pgbench" and dsn == data["dsn"],
        "wrong pgbench binary or database",
    )
    cmd = f"{prefix} -N -n -c4 -j1 --random-seed=42"
    count = data["transactions"]
    seconds = data["seconds"]
    for suffix, expected in [
        ("-t250", "1000/1000"),
        (f"-T{seconds} -l --log-prefix={output}/txn", str(count)),
    ]:
        (stem,) = [key for key, h in headers.items() if h == f"{cmd} {suffix} {dsn}"]
        lines = (directory / f"{stem}.stdout").read_text().splitlines()
        require(
            {
                "transaction type: <builtin: simple update>",
                "scaling factor: 1",
                "number of clients: 4",
                "number of threads: 1",
                "number of failed transactions: 0 (0.000%)",
                f"number of transactions actually processed: {expected}",
            }.issubset(lines),
            "wrong pgbench workload",
        )
    (tps,) = [
        float(m[1])
        for line in lines
        if (m := re.fullmatch(r"tps = ([0-9.]+) \(without initial connection time\)", line))
    ]
    require(f"duration: {seconds} s" in lines, "wrong timed duration")
    (connection_ms,) = [
        float(m[1])
        for line in lines
        if (m := re.fullmatch(r"initial connection time = (\d+\.\d+) ms", line))
    ]
    (raw,) = directory.glob("txn.*")
    require(
        re.fullmatch(r"txn\.[1-9][0-9]*", raw.name)
        and data["transaction_log"] == str(output / raw.name),
        "missing or renamed pgbench transaction log",
    )
    samples = []
    periods: list[tuple[int, int]] = []
    seen = [0] * 4
    ends = [0] * 4
    with raw.open() as file:
        for line in file:
            if not periods and data["build"].get("profile") == "phase4":
                require(line == data["clock"]["first_line"], "wrong startup transaction")
            client, seq, latency, script, sec, us = map(int, line.split())
            require(
                0 <= client < 4
                and seq == seen[client] + 1
                and latency > 0
                and script == 0
                and sec > 0
                and 0 <= us < 1_000_000,
                f"bad transaction in {raw}",
            )
            seen[client] += 1
            samples.append(latency)
            end = sec * 1_000_000 + us
            require(
                end - latency >= ends[client] and (not periods or end >= periods[-1][1]),
                "overlapping client transactions or unordered completions",
            )
            ends[client] = end
            periods.append((end - latency, end))
    require(len(periods) == count and min(seen) > 0, "incomplete PG17 stream")
    elapsed = data["elapsed_ns"]
    require(tps > 0, "invalid TPS")
    run_us = count * 1_000_000 / tps
    # Match the existing steady-stream checks, including PG17 rate rounding.
    require(
        seconds * 1_000_000 - 5 <= run_us + connection_ms * 1000 <= elapsed / 1000 + 5
        and abs(max(ends) - min(periods)[0] - run_us) <= 100_000,
        "incorrect pgbench alarm or transaction span",
    )
    require(
        data["warmup"] == 1000
        and elapsed >= seconds * 1e9
        and data["loopback_bytes"] > 0
        and data["origin_us"]
        <= min(periods)[0]
        < max(p[1] for p in periods)
        <= data["origin_us"] + elapsed / 1000,
        "invalid TP timing",
    )
    low, high = data["flush"]
    first, last = data["last_record"]
    require(
        0 < low <= first < high <= last and list(map(_lsn, data["flush_lsn"])) == [low, high],
        "invalid WAL positions",
    )
    before, after = data["counters"]
    for counter in (
        "pageserver_wal_ingest_bytes_received_total",
        "pageserver_wal_ingest_records_committed_total",
    ):
        delta = after[counter] - before[counter]
        require(math.isfinite(delta) and before[counter] >= 0 and delta > 0, "no ingestion")
    samples.sort()
    metrics = dict(
        tps=tps,
        wal_bytes_per_commit=(high - low) / count,
        ingest_bytes_per_second=(high - low) * 1e9 / elapsed,
        loopback_bytes=data["loopback_bytes"],
        primary_ms=data["primary_ns"] / 1e6,
        **{f"p{p}_us": samples[(p * count - 1) // 100] for p in (50, 95, 99)},
    )
    require(all(math.isfinite(v) and v > 0 for v in metrics.values()), "invalid TP metric")
    return metrics, periods


def _read(state: Data, expected: dict[int, str]) -> Data:
    rows = sorted(expected.items())
    return dict(
        snapshot=state["snapshot"],
        rows=len(rows),
        sha256=hashlib.sha256(json.dumps(rows).encode()).hexdigest(),
    )


def _logical(attempt: Data, event: Data, staged: bool, slot: list[int]) -> int:
    batch = attempt["batch"]
    require(
        len(batch) == 102
        and batch[0][1] == "BEGIN"
        and batch[-1][1] == "COMMIT"
        and _lsn(batch[-1][0]) == attempt["cut"]
        and attempt["before"] == slot,
        "invalid logical transaction",
    )
    op = "INSERT" if event["scenario"] == "append" else "UPDATE"
    rows = []
    for _, text in batch[1:-1]:
        match = RECORD.fullmatch(text)
        if not match or match[1] != op:
            raise ValueError("invalid logical message")
        rows.append([int(match[2]), match[3]])
    require(sorted(rows) == event["delta"], "wrong logical keys or values")
    if staged:
        require(
            attempt["after"] == slot
            and attempt["rechecked"] == batch
            and "consumed" not in attempt,
            "premature feedback",
        )
    else:
        require(
            attempt["consumed"] == batch
            and attempt["commit_ns"] < attempt["feedback_ns"] < event["done_ns"]
            and attempt["after"][0] == slot[0]
            and slot[1] < attempt["cut"] <= attempt["after"][1],
            "unverified feedback",
        )
    # A peek and a second read (recheck on abort, consumption on success).
    return 2 * sum(len(text.encode()) for _, text in batch)


def _attempt_cost(
    mode: str,
    attempt: Data,
    event: Data,
    staged: bool,
    slot: list[int],
    old_size: int,
    size: int,
    base_lsn: int,
) -> tuple[int, int, int]:
    groups = attempt["groups"]
    if mode in PAGES:
        changes = attempt["changes"]
        # ltap_wal begins after any page header at the parent boundary.
        start = base_lsn
        if start % 8192 == 0:
            start += 40 if start % (1 << 24) == 0 else 24
        require(
            base_lsn % 8 == attempt["cut"] % 8 == 0
            and 0 < changes["wal_bytes"] == attempt["cut"] - start
            and changes["modified"] == changes["candidates"]
            and changes["candidates"] == sorted(set(changes["candidates"]))
            and changes["records"] > 0
            and changes["candidates"]
            and not changes["pending"]
            and set(groups) == {str(b // PAGES[mode]) for b in changes["candidates"]},
            "missing physical changes",
        )
        return sum(groups.values()), changes["wal_bytes"], 0
    if mode in ("F", "X"):
        require(groups == {"0": size} and attempt["current_rows"] == size, "partial full copy")
        return size, 0, 0
    require(
        set(groups) == {str(k // 512) for k, _ in event["delta"]}, "incorrect affected key ranges"
    )
    if mode == "D":
        require(
            attempt["current_rows"] == size and attempt["old_rows"] == old_size,
            "missing historical read",
        )
        return size + old_size, 0, 0
    return 0, 0, _logical(attempt, event, staged, slot)


def _work(
    mode: str,
    event: Data,
    previous: Data,
    rows: dict[int, str],
    inventory: dict[str, int],
    slot: list[int],
    periods: list[tuple[int, int]],
    margin: int = 0,
) -> Data:
    attempts = event["attempts"]
    require(
        all(type(event[name]) is int and event[name] > 0 for name in ("done_ns", "done_us"))
        and (event["done_us"] - event["ack_us"] - 1) * 1000 <= event["done_ns"] - event["ack_ns"],
        "visibility shorter than the enclosed wall-clock interval",
    )
    old_read = _read(previous, rows)
    old_size = len(rows)
    rows.update(event["delta"])
    scanned = wal = logical = written = files = 0
    for i, attempt in enumerate(attempts):
        staged = i + 1 < len(attempts)
        stop = "staged" if staged else "commit"
        wall = attempt[stop + "_us"] - attempt["start_us"]
        duration = attempt[stop + "_ns"] - attempt["start_ns"]
        require(
            type(wall) is int and type(duration) is int and 0 < duration <= (wall + 1) * 1000,
            "invalid publication interval",
        )
        added = attempt["added"]
        parquet = {k: v for k, v in added.items() if k.endswith(".parquet")}
        require(
            parquet
            and not inventory.keys() & added.keys()
            and min(added.values()) > 0
            and len(parquet) == len(attempt["groups"]),
            "missing or duplicated staged objects",
        )
        inventory.update(added)
        written += sum(parquet.values())
        files += len(parquet)
        state = attempt["state"]
        require(
            event["ack_ns"] <= attempt["start_ns"] < event["done_ns"]
            and event["ack_us"] <= attempt["start_us"]
            and previous["lsn"] < attempt["cut"]
            and (mode == "L" or event["flush"] <= attempt["cut"]),
            "invalid publication cut or timing",
        )
        count, input_bytes, decoded = _attempt_cost(
            mode, attempt, event, staged, slot, old_size, len(rows), previous["lsn"]
        )
        scanned += count
        wal += input_bytes
        logical += decoded
        if staged:
            require(
                state == previous
                and "commit_ns" not in attempt
                and "commit_us" not in attempt
                and attempt["unchanged"] == old_read
                and attempt["start_ns"] < attempt["staged_ns"] < attempts[i + 1]["start_ns"]
                and any(
                    max(lo, attempt["start_us"]) < min(hi, attempt["staged_us"])
                    for lo, hi in periods
                )
                and (mode != "L" or attempt["batch"] == attempts[i + 1]["batch"]),
                "failed publication changed the head or slot",
            )
        else:
            require(
                state["posts"] == previous["posts"] + 1
                and state["lsn"] == attempt["cut"]
                and state["live"].items() <= inventory.items()
                and state["live"].items() - previous["live"].items() == parquet.items()
                and event["fresh"] == _read(state, rows),
                "unverified external read or live files",
            )
            start, end = attempt["start_us"], attempt["commit_us"]
            require(
                attempt["start_ns"] < attempt["commit_ns"] < event["done_ns"]
                and start < end < event["done_us"]
                and any(max(lo, start + margin) < min(hi, end - margin) for lo, hi in periods),
                "publication did not overlap raw transactions",
            )
    live = state["live"]
    retained = {k: v for k, v in inventory.items() if k.endswith(".parquet") and k not in live}
    require(retained and event["loopback_bytes"] > 0, "missing retention or traffic")
    return dict(
        scenario=event["scenario"],
        source_rows_read=scanned,
        wal_stream_bytes=wal,
        logical_message_bytes=logical,
        parquet_bytes=written,
        parquet_files=files,
        live_bytes=sum(live.values()),
        live_files=len(live),
        retained_bytes=sum(retained.values()),
        retained_files=len(retained),
        all_objects=len(inventory),
        all_bytes=sum(inventory.values()),
        loopback_bytes=event["loopback_bytes"],
        catalog_ms=(attempts[-1]["commit_ns"] - event["ack_ns"]) / 1e6,
        visibility_ms=(event["done_ns"] - event["ack_ns"]) / 1e6,
    )


def _files(directory: Path, footers: Data) -> None:
    """Read archived objects independently of the publisher's group counts."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    archive = directory / "parquet"
    paths = {Path(name).name for name in footers}
    require(
        len(paths) == len(footers) and paths == {p.name for p in archive.iterdir()},
        "missing or extra Parquet evidence",
    )
    for name, details in footers.items():
        raw = (archive / Path(name).name).read_bytes()
        footer = pq.read_metadata(pa.BufferReader(raw))
        require(
            raw[:4] == raw[-4:] == b"PAR1"
            and int.from_bytes(raw[-8:-4], "little") == footer.serialized_size
            and details
            == dict(
                bytes=len(raw),
                rows=footer.num_rows,
                columns=footer.num_columns,
                metadata_bytes=footer.serialized_size,
                sha256=hashlib.sha256(raw).hexdigest(),
                row_groups=[footer.row_group(i).num_rows for i in range(footer.num_row_groups)],
            ),
            "footer differs from stored Parquet object",
        )


def _boundaries(publication: Data, data: Data, cap: int) -> None:
    footers = publication["footers"]
    seen = set()
    batches: set[str] = set()
    encodings = [(publication["objects"], publication["bootstrap_groups"])]
    for event in data["events"]:
        encodings.extend((a["added"], a["groups"]) for a in event["attempts"])
    for objects, groups in encodings:
        files = {name: size for name, size in objects.items() if name.endswith(".parquet")}
        actual = set()
        batch_ids = set()
        for name, size in files.items():
            match = re.fullmatch(r".*/data/(\d+)-([a-f0-9]{32})\.parquet", name)
            if not match or match[1] not in groups or name not in footers:
                raise ValueError("missing encoded group or footer")
            actual.add(match[1])
            batch_ids.add(match[2])
            rows = groups[match[1]]
            proof = footers[name]
            require(
                name not in seen
                and proof["bytes"] == size
                and proof["rows"] == rows
                and proof["columns"] == 2
                and 0 < proof["metadata_bytes"] < size
                and proof["row_groups"] == [min(cap, rows - i) for i in range(0, rows, cap)],
                "wrong Parquet row group cap, size or row count",
            )
            seen.add(name)
        require(
            actual == set(groups)
            and len(files) == len(groups)
            and len(batch_ids) == 1
            and not batches & batch_ids,
            "wrong publication file set or reused batch",
        )
        batches.update(batch_ids)
    require(
        seen == set(footers)
        and sum(publication["bootstrap_groups"].values()) == 6400
        and max(publication["bootstrap_groups"].values()) > 128,
        "incomplete Parquet evidence",
    )


def _event_cut(
    event: Data,
    previous: Data,
    history: str,
    deadline: int,
    next_start: int,
    *,
    phase4: bool = False,
) -> None:
    """Check the original source boundary and every renewal through the CAS."""
    wall = "wall_" if phase4 else ""
    target = event["target"]
    cut = target["cut"]
    parent = previous["lsn"]
    require(
        type(cut) is int
        and parent % 8 == cut % 8 == 0
        and 0 < parent < event["flush"] <= cut == target["last"]
        and event["ack_ns"] < target["checked_ns"] < min(deadline, next_start)
        and event[wall + "ack_us"] <= target["checked_us"]
        and history,
        "late or invalid event capture",
    )
    retained = parent
    if parent % 8192 == 0:
        retained += 40 if parent % (1 << 24) == 0 else 24
    checks = [target]
    for attempt in event["attempts"]:
        before, after = attempt["checks"]
        stop = "staged" if "staged_ns" in attempt else "commit"
        require(
            attempt["cut"] == cut
            and attempt["parent_snapshot"] == previous["snapshot"]
            and checks[-1]["checked_ns"]
            < attempt["start_ns"]
            < before["checked_ns"]
            < after["checked_ns"]
            < attempt[stop + "_ns"]
            and checks[-1]["checked_us"]
            <= attempt[wall + "start_us"]
            <= before["checked_us"]
            <= after["checked_us"]
            <= attempt[wall + stop + "_us"],
            "changed retry cut, missing parent or mistimed revalidation",
        )
        checks.extend([before, after])
    for check in checks:
        require(
            all(type(v) is int and v >= 0 for k, v in check.items() if k != "history")
            and check["history"] == history
            and check["parent"] == parent
            and check["cut"] == cut <= min(check["last"], check["durable"])
            and check["cutoff"] <= retained
            and min(check["parent_until_us"], check["cut_until_us"]) > checks[-1]["checked_us"],
            "unretained, uncommitted or expired event cut",
        )


def _double_reads(data: Data) -> None:
    """Trace D's two live endpoints through the failed upload and final release."""
    pub = data["publication"]
    endpoints = pub["static"]
    require(
        len(endpoints) == 8
        and all(len({ep[key] for ep in endpoints}) == 8 for key in ("endpoint", "port"))
        and all(
            re.fullmatch(r"ep-[1-9][0-9]*", ep["endpoint"])
            and type(ep["port"]) is int
            and 0 < ep["port"] <= 65535
            and ep["port"] != data["port"]
            and 0 < ep["start_ns"] < ep["ready_ns"] < ep["closing_ns"] < ep["closed_ns"]
            for ep in endpoints
        ),
        "wrong historical endpoint set or lifetime",
    )
    pids: set[int] = set()
    anchors: dict[int, int] = {}

    def scan(sample: Data, ep: Data, cut: int, expected: Data) -> None:
        normalized = cut
        if cut % 8192 == 0:
            normalized += 40 if cut % (1 << 24) == 0 else 24
        require(
            all(sample[key] == ep[key] for key in ("endpoint", "port", "boot_us"))
            and sample["source"] == pub["source"]
            and sample["cut"] == ep["cut"] == cut
            and sample["replay"] == sample["redo"] == normalized
            and 0 < sample["anchor"] == anchors.setdefault(cut, sample["anchor"])
            and sample["isolation"] == "repeatable read"
            and sample["readonly"] == "on"
            and sample["mode"] == "static"
            and type(sample["pid"]) is int
            and sample["pid"] > 0
            and sample["pid"] not in pids
            and ep["ready_ns"] < sample["start_ns"] < sample["end_ns"] < ep["closing_ns"]
            and 0 < sample["boot_us"] < sample["checked_us"] < sample["lease_until_us"]
            and sample["rows"] == expected["rows"]
            and sample["sha256"] == expected["sha256"],
            "wrong historical endpoint, checkpoint, transaction or complete scan",
        )
        pids.add(sample["pid"])

    parent = endpoints[0]
    previous = pub["fresh"]
    bootstrap = pub["bootstrap_scan"]
    scan(bootstrap, parent, pub["bootstrap"]["lsn"], previous)
    require(
        parent["snapshot"] == previous["snapshot"]
        and bootstrap["end_ns"]
        < pub["bootstrap_commit_ns"]
        < pub["bootstrap_verified_ns"]
        < parent["accepted_ns"]
        < data["origin_ns"],
        "unconfirmed bootstrap parent",
    )
    released = data["origin_ns"]
    opened = 1
    for event in data["events"]:
        for attempt in event["attempts"]:
            candidate = endpoints[opened]
            opened += 1
            current = attempt.get("current_scan")
            old = attempt.get("old_scan")
            if not current or not old:
                raise ValueError("missing complete current or parent scan")
            before, after = attempt["checks"]
            require(
                released < attempt["start_ns"]
                and parent["snapshot"] == attempt["parent_snapshot"] == previous["snapshot"]
                and before["checked_ns"] < candidate["start_ns"]
                and current["end_ns"] < old["start_ns"] < old["end_ns"] < after["checked_ns"]
                and before["checked_us"]
                <= current["checked_us"]
                <= old["checked_us"]
                <= after["checked_us"],
                "wrong parent or historical read outside validated interval",
            )
            scan(current, candidate, attempt["cut"], event["fresh"])
            scan(old, parent, before["parent"], previous)
            if "staged_ns" in attempt:
                require(
                    "accepted_ns" not in candidate
                    and "snapshot" not in candidate
                    and attempt["staged_ns"] < candidate["closing_ns"],
                    "staged candidate accepted or prematurely closed",
                )
                released = candidate["closed_ns"]
            else:
                require(
                    candidate["snapshot"]
                    == attempt["state"]["snapshot"]
                    == event["fresh"]["snapshot"]
                    and attempt["commit_ns"]
                    < event["done_ns"]
                    < event["verified_ns"]
                    < candidate["accepted_ns"]
                    < parent["closing_ns"],
                    "parent replaced before external confirmation",
                )
                released = parent["closed_ns"]
                parent = candidate
                previous = event["fresh"]
    require(
        opened == 8
        and len(pids) == 15
        and max(released, data["origin_ns"] + data["elapsed_ns"]) < parent["closing_ns"],
        "incomplete historical reads or lost final endpoint",
    )


def _static_startup(data: Data, costs: list[Data]) -> None:
    """Link each compute's own startup metrics to the verified read and WAL interval."""
    pub = data["publication"]
    endpoints: set[str] = set()
    ports: set[int] = {data["port"]}

    def sample(proof: Data, parent: int, cut: int, earliest: int, latest: int) -> Data:
        normalized = cut
        if cut % 8192 == 0:
            normalized += 40 if cut % (1 << 24) == 0 else 24
        require(
            proof
            and proof["tenant"] == data["tenant"]
            and proof["timeline"] == data["timeline"]
            and 0 < parent == proof["decode_parent"] < cut
            and proof["requested"] == proof["target"] == proof["decode_cut"] == cut
            and proof["replay"] == proof["redo"] == normalized
            and type(proof["anchor"]) is int
            and proof["anchor"] > 0
            and re.fullmatch(r"ep-[1-9][0-9]*", proof["endpoint"])
            and proof["endpoint"] not in endpoints
            and proof["port"] == proof["server_port"]
            and proof["http_port"] == proof["metrics_port"]
            and proof["port"] != proof["http_port"]
            and all(
                type(p) is int and 0 < p <= 65535 and p not in ports
                for p in (proof["port"], proof["http_port"])
            ),
            "unmatched static endpoint, metrics or WAL decode target",
        )
        endpoints.add(proof["endpoint"])
        ports.update((proof["port"], proof["http_port"]))
        metrics = proof["metrics"]
        elapsed = proof["ready_ns"] - proof["start_ns"]
        require(
            all(type(v) is int for k, v in proof.items() if k.endswith("_ns"))
            and earliest
            < proof["start_ns"]
            < proof["ready_ns"]
            < proof["observed_ns"]
            < proof["decode_start_ns"]
            < proof["decode_end_ns"]
            < latest
            and all(
                type(metrics.get(k)) is int
                for k in (
                    "basebackup_ms",
                    "basebackup_bytes",
                    "total_startup_ms",
                    "start_postgres_ms",
                )
            )
            and metrics["basebackup_bytes"] > 0
            and 0 <= metrics["start_postgres_ms"] <= metrics["total_startup_ms"]
            and 0 < metrics["basebackup_ms"] <= metrics["total_startup_ms"] <= elapsed / 1e6,
            "invalid static startup or WAL decode timing",
        )
        return dict(
            endpoint_startup_ms=elapsed / 1e6,
            compute_startup_ms=metrics["total_startup_ms"],
            basebackup_ms=metrics["basebackup_ms"],
            basebackup_bytes=metrics["basebackup_bytes"],
            wal_decode_ms=(proof["decode_end_ns"] - proof["decode_start_ns"]) / 1e6,
        )

    require(
        0 < pub["bootstrap_commit_ns"] < data["origin_ns"],
        "invalid joint bootstrap completion",
    )
    sample(
        pub["bootstrap_startup"],
        pub["registered_start"],
        pub["bootstrap"]["lsn"],
        pub["bootstrap_commit_ns"] - data["bootstrap_ns"],
        pub["bootstrap_commit_ns"],
    )
    for event, cost in zip(data["events"], costs, strict=True):
        (attempt,) = event["attempts"]
        before, after = attempt["checks"]
        cost.update(
            sample(
                attempt["startup"],
                before["parent"],
                attempt["cut"],
                before["checked_ns"],
                after["checked_ns"],
            )
        )
    require(len(endpoints) == 7, "incomplete joint startup evidence")


def _visibility(data: Data) -> None:
    """Independently reconstruct the completed probe from validated fresh reads."""
    report = data["visibility"]
    samples = []
    for version, event in enumerate(data["events"], 1):
        elapsed = event["done_ns"] - event["ack_ns"]
        samples.append(
            dict(
                version=version,
                acknowledged_ns=event["ack_ns"],
                observed_ns=event["done_ns"],
                covered_by=version,
                latency_ns=elapsed,
                breach=elapsed > 30_000_000_000,
            )
        )
    latencies = sorted(item["latency_ns"] for item in samples)
    require(
        type(report["as_of_ns"]) is int
        and report["as_of_ns"] >= max(item["observed_ns"] for item in samples)
        and report
        == dict(
            table="items",
            as_of_ns=report["as_of_ns"],
            samples=samples,
            total=6,
            observed=6,
            pending=0,
            breaches=sum(item["breach"] for item in samples),
            unavailable_intervals_ns=[],
            max_ns=latencies[-1],
            **{f"p{p}_ns": latencies[(6 * p - 1) // 100] for p in (50, 95, 99)},
        ),
        "missing or inconsistent external visibility evidence",
    )


def validate(
    data: Data,
    mode: str,
    periods: list[tuple[int, int]],
    joint: bool = False,
    *,
    phase4: bool = False,
) -> list[Data]:
    method = "Y" if phase4 and mode in ("I", "J") else mode
    archived = phase4 or not joint
    margin = _clock(data, periods[0]) if phase4 else 0
    source, tp = data["source"], data["workload"]
    require(
        data["mode"] == mode
        and data["seconds"] == (60 if joint else 42)
        and "ltap_replica" not in data["preload"]
        and "pg_duckdb" not in data["preload"]
        and ("reports" in data) == (joint and mode in ("H", "J"))
        and source[0] == "postgres"
        and tp[0] == ("postgres" if joint else "tp")
        and (source[1] == tp[1]) == joint
        and source[2:]
        == tp[2:]
        == [data["tenant"], data["timeline"], "256MB", "on", "off", 0, "logical"]
        and data["layout"] == ["fillfactor=30"]
        and len(data["events"]) == 6,
        "wrong source or TP setup",
    )
    if joint:
        first, last = data["checkpoints"]
        require(
            all(
                proof["tenant"] == data["tenant"]
                and type(proof["checkpoint_distance"]) is int
                and proof["checkpoint_distance"] == 8 << 20
                and type(proof["at_ns"]) is int
                for proof in (first, last)
            )
            and 0 < first["at_ns"] < data["origin_ns"]
            and data["origin_ns"] + data["elapsed_ns"] < last["at_ns"],
            "wrong joint tenant checkpoint distance or observation interval",
        )
        initial, final = data["maintenance"]
        require(
            initial == final
            and initial["autovacuum"] == "on"
            and initial["tables"].keys() == {"fact", "weights"}
            and all(
                len(counts) == 3
                and counts[0] == 1
                and all(type(n) is int and n >= 0 for n in counts)
                for counts in initial["tables"].values()
            ),
            "missing initial VACUUM or maintenance during the joint stream",
        )
    rows = dict.fromkeys(range(1, 6401), "x" * 240)
    enabled = mode not in ("A", "B", "H")
    require(enabled == ("publication" in data), "missing or unexpected publisher")
    slot: list[int] = []
    if enabled:
        pub = data["publication"]
        state = pub["bootstrap"]
        cap = 1024 if method in ("X", "Y") else 128
        require(type(pub["batch_rows"]) is int and pub["batch_rows"] == cap, "wrong writer profile")
        if archived:
            _boundaries(pub, data, cap)
        snapshots = {state["snapshot"]}
        inventory = pub["objects"].copy()
        require(
            pub["source"][1] == source[1]
            and pub["source"][-2:] == source[2:4]
            and pub["pages"] == PAGES.get(method)
            and pub["fresh"] == pub["pinned"] == pub["closed"] == _read(state, rows)
            and state["posts"] == 1
            and 0 < state["lsn"] <= data["flush"][0]
            and state["live"]
            and state["live"].items() <= inventory.items()
            and data["bootstrap_ns"] > 0,
            "invalid bootstrap or pinned reader",
        )
        if mode == "L":
            slot = pub["slot"]
            require(
                slot[0] == source[1] and pub["slot_exhausted_and_dropped"] is True,
                "wrong logical slot",
            )
    start = min(periods)[0]
    end = max(p[1] for p in periods)
    previous_flush = data["flush"][0]
    costs = []
    for i, event in enumerate(data["events"]):
        spacing = 8_000_000_000 if joint else 2_000_000_000
        due = data["origin_ns"] + 500_000_000 + spacing * i
        keys = (range(6401 + i // 3 * 100, 6501 + i // 3 * 100), range(1, 6401, 64), range(1, 101))[
            i % 3
        ]
        require(
            all(
                type(event[name]) is int and event[name] > 0
                for name in ("due_ns", "start_ns", "ack_ns", "ack_us")
            )
            and event["due_ns"] == due <= event["start_ns"] < event["ack_ns"] < due + spacing
            and start + margin < event["ack_us"] < end - margin
            and (joint or end - event["ack_us"] >= 30_000_000)
            and previous_flush < event["flush"] <= data["flush"][1]
            and event["scenario"] == ("append", "sparse", "hot")[i % 3]
            and event["delta"] == [[k, "ashbti"[i] * 240] for k in keys]
            and enabled == ("attempts" in event),
            "wrong source transaction or schedule",
        )
        previous_flush = event["flush"]
        require(
            ("target" in event) == (enabled and mode != "L"),
            "missing or unexpected physical event target",
        )
        if enabled:
            attempts = event["attempts"]
            require(len(attempts) == (2 if not joint and i == 1 else 1), "incorrect retry count")
            if mode != "L":
                deadline = due + 2_000_000_000
                next_start = (
                    data["events"][i + 1]["start_ns"] if i + 1 < len(data["events"]) else deadline
                )
                _event_cut(event, state, pub["history"], deadline, next_start, phase4=phase4)
            costs.append(_work(method, event, state, rows, inventory, slot, periods, margin))
            if archived:
                uploaded = [
                    pub["footers"][name]
                    for attempt in attempts
                    for name in attempt["added"]
                    if name.endswith(".parquet")
                ]
                costs[-1].update(
                    parquet_metadata_bytes=sum(info["metadata_bytes"] for info in uploaded),
                    parquet_row_groups=sum(len(info["row_groups"]) for info in uploaded),
                )
            if mode == "L":
                slot = attempts[-1]["after"]
            state = attempts[-1]["state"]
            require(
                state["snapshot"] not in snapshots and state["lsn"] <= data["last_record"][1],
                "repeated snapshot or publication beyond captured WAL",
            )
            snapshots.add(state["snapshot"])
    if mode == "D":
        _double_reads(data)
    if joint and enabled:
        _static_startup(data, costs)
        if phase4:
            _visibility(data)
    return costs


def reports(
    data: Data, periods: list[tuple[int, int]], *, phase4: bool = False
) -> tuple[Data, list[Data]]:
    """Verify the executed report, its absolute slot and every three-way overlap."""
    proof = data["reports"]
    margin = _clock(data, periods[0]) if phase4 else 0
    check_mappings(proof, False)
    check_barriers([proof["barrier"], proof["final"]], PROMPT_VERSION, _lsn(proof["flush"]))
    reader = proof["mappings"]["before_plan"]["reader"]["pid"]
    settings = proof["settings"]
    initial = proof["first"]
    repeat = proof["repeat"]
    samples = proof["samples"]
    require(
        proof["replica_ns"] > 0
        and proof["items"] == 6600
        and len(samples) == 120
        and settings[:-1]
        == [
            "analyst",
            *data["source"][:4],
            "read committed",
            "32MB",
            "2",
            "256MB",
            "on",
            "on",
            "duck_delta",
            "0",
            "off",
        ]
        and "ltap_replica" in settings[-1]
        and "pg_duckdb" not in settings[-1]
        and proof["plan"].get("Custom Plan Provider") == "LTAPReport"
        and _lsn(proof["barrier"]["target"])
        <= data["flush"][0]
        < data["flush"][1]
        < _lsn(proof["final"]["target"])
        and repeat["end_ns"] < data["origin_ns"]
        and proof["final"]["start_ns"] >= data["origin_ns"] + data["elapsed_ns"],
        "incomplete or incorrect deferred report setup",
    )
    expected = [[b, a * 528] for b, a in _expected(SMALL)]
    previous = previous_us = 0
    # A single wall-minus-monotonic offset must fit the measured brackets
    # on both sides of every query, accounting for truncated microseconds.
    offsets: list[tuple[int, int]] = []
    for i, sample in enumerate([initial, repeat, *samples], -2):
        stats = sample["stats"]
        action = ("build",) if i == -2 else ("hit",) if i == -1 else ("hit", "pending_hit")
        require(
            all(
                type(sample[k]) is int and sample[k] > 0
                for k in (
                    "start_us",
                    "inner_start_us",
                    "inner_end_us",
                    "end_us",
                    "start_ns",
                    "end_ns",
                )
            )
            and previous_us
            <= sample["start_us"]
            <= sample["inner_start_us"]
            < sample["inner_end_us"]
            <= sample["end_us"],
            "invalid report clock samples",
        )
        elapsed = sample["end_ns"] - sample["start_ns"]
        for lo_key, stamp, hi_key in (
            ("start_us", "start_ns", "inner_start_us"),
            ("inner_end_us", "end_ns", "end_us"),
        ):
            offsets.append(
                (sample[lo_key] * 1000 - sample[stamp], (sample[hi_key] + 1) * 1000 - sample[stamp])
            )
        instance = sample["instance"]
        require(
            all(type(v) is int for v in instance.values())
            and instance["kept"] == instance["reused"] == instance["idle_bytes"] == 0
            and 0 < instance["init_ns"] <= elapsed,
            "invalid DuckDB initialization cost or unexpected engine reuse",
        )
        notice = f"LTAP instance reused=0 kept=0 init_ns={instance['init_ns']} idle_bytes=0"
        require(
            sum(n.strip().endswith(notice) for n in sample["notices"]) == 1
            and not any("LTAP shared" in n or "LTAP reference" in n for n in sample["notices"]),
            "unexpected shared image, verification or incorrect DuckDB instance notice",
        )
        require(
            sample["pid"] == reader
            and sample["rows"] == expected
            and sample["action"] in action
            and all(
                type(value) is int and value >= 0
                for value in [*stats.values(), *sample["engine"].values()]
            )
            and 2 <= stats["groups"] <= 4
            and 4096 <= stats["max_batch"] <= 128 * 291
            and stats["max_batch"] * stats["groups"] >= SMALL
            and stats["batches"] == stats["groups"] == initial["stats"]["groups"]
            and stats["max_batch"] == initial["stats"]["max_batch"]
            and stats["refreshed"] == (stats["groups"] if i == -2 else 0)
            and stats["events"] == 0
            and stats["facts"] == SMALL
            and stats["products"] == 32
            and sample["engine"]
            == dict(
                fact_rows=SMALL,
                fact_batches=stats["groups"],
                weight_rows=1024,
                weight_batches=1,
                join_rows=32,
            )
            and sample["start_ns"] >= previous
            and 0 < elapsed <= (sample["end_us"] - sample["start_us"] + 1) * 1000,
            "wrong Arrow input, DuckDB execution or report result",
        )
        previous = sample["end_ns"]
        previous_us = sample["end_us"]
        if i >= 0:
            due = data["origin_ns"] + (100 + 500 * i) * 1_000_000
            require(
                sample["due_ns"] == due <= sample["start_ns"] < due + 500_000_000,
                "missed half-second report slot",
            )
    require(
        max(lo for lo, _ in offsets) < min(hi for _, hi in offsets),
        "inconsistent wall and monotonic report clocks",
    )
    # Mark all report starts in one pass without assuming continuous transaction coverage.
    starts = [sample["start_us"] for sample in samples]
    covered = [False] * len(starts)
    for lo, hi in periods:
        n = bisect_left(starts, lo)
        while n < len(starts) and starts[n] < hi:
            covered[n] = True
            n += 1
    require(
        starts == sorted(starts)
        and all(covered)
        and samples[-1]["end_us"] <= max(hi for _, hi in periods),
        "report outside the timed transactions",
    )
    witnesses: list[Data] = []
    if data["mode"] == "J":
        for i, event in enumerate(data["events"]):
            (attempt,) = event["attempts"]
            for slot, sample in enumerate(samples):
                left = max(attempt["start_us"], sample["inner_start_us"]) + margin
                right = min(attempt["commit_us"], sample["inner_end_us"]) - margin
                if left >= right or max(attempt["start_ns"], sample["start_ns"]) >= min(
                    attempt["commit_ns"], sample["end_ns"]
                ):
                    continue
                witness = next(
                    ([lo, hi] for lo, hi in periods if max(lo, left) < min(hi, right)), None
                )
                if witness:
                    witnesses.append(
                        dict(
                            update=i + 1,
                            slot=slot + 1,
                            transaction_us=witness,
                            intersection_us=[max(left, witness[0]), min(right, witness[1])],
                        )
                    )
                    break
            else:
                raise ValueError(f"No report and transaction during publication {i + 1}")
    latency = [(sample["end_ns"] - sample["start_ns"]) / 1e6 for sample in samples]
    return dict(
        replica_ms=proof["replica_ns"] / 1e6,
        first_report_ms=(initial["end_ns"] - initial["start_ns"]) / 1e6,
        report_ms=statistics.median(latency),
        maximum_report_ms=max(latency),
    ), witnesses


SOURCES = (
    CASE,
    "scripts/ltap_coexist.py",
    "scripts/ltap_baseline.py",
    "scripts/ltap_engine_mix.py",
    "scripts/ltap_scan.py",
    "test_runner/fixtures/ltap_coexist_report.py",
    "test_runner/fixtures/ltap_cache.py",
    "test_runner/fixtures/ltap_guard.py",
    "test_runner/performance/test_ltap_engine_mix.py",
    "scripts/ltap_guard_mix.py",
    "test_runner/performance/test_ltap_publish.py",
    "test_runner/performance/test_ltap_baseline_tp.py",
    "test_runner/fixtures/ltap_coexist.py",
    "test_runner/fixtures/ltap_incremental.py",
    "test_runner/fixtures/ltap_publish.py",
    "test_runner/fixtures/ltap_open_catalog.py",
    "test_runner/fixtures/ltap_open_reader.py",
)


def _blocks(smoke: bool, joint: bool, phase4: bool = False) -> list[str]:
    if phase4 and smoke:
        return ["BHIJ"]
    order = "ABHIJ" if joint else "ABFPQRDLXY"
    return ["J" if joint else "FPDLXY"] if smoke else [order[i:] + order[:i] for i in range(4)]


def _build(manifest: Data, key: str, block: int) -> Data:
    return dict(
        pg=manifest["pg"],
        hashes=manifest["hashes"],
        server=manifest["servers"]["A" if key == "A" else "B"],
        block=block,
        sources=manifest["sources"],
        **({"profile": "phase4"} if manifest["version"] == 2 else {}),
    )


def read(root: Path, manifest: Data, key: str, block: int) -> tuple[Path, Data]:
    (run,) = (root / f"{key}{block}").glob("ltap-*")
    (case,) = run.glob(f"{NAME}*")
    expected = [f"{CASE}::{NAME}[release-pg17{manifest['suffix']}]"]
    check_cases(
        expected,
        [line for line in (run / "collection.txt").read_text().splitlines() if "::" in line],
    )
    check_report(expected, run / "results.xml")
    data = json.loads((case / "coexist.json").read_text())
    require(data["build"] == _build(manifest, key, block), "mismatched cell build or block")
    if manifest["version"] == 2 and key in ("I", "J"):
        data["visibility"] = json.loads((case / "visibility.json").read_text())
        _files(case, data["publication"]["footers"])
    elif key in "FPQRDLXY":
        _files(case, data["publication"]["footers"])
    return case, data


def _stats(values: list[float]) -> Data:
    return dict(
        raw=values, median=statistics.median(values), minimum=min(values), maximum=max(values)
    )


def _batch_gates(summaries: Data, distributions: Data) -> tuple[Data, list[str]]:
    """Keep the seven Y/Q gates and three byte targets separate from the pure TP controls."""
    failures = []
    changes = {}
    for metric in sorted(HIGHER | LOWER | {"visibility_ms"}):
        arms = summaries[metric]
        ratio = arms["Y"]["median"] / arms["Q"]["median"]
        loss = (1 - ratio if metric in HIGHER else ratio - 1) * 100
        label = f"{metric} Y/Q"
        changes[label] = loss
        if loss > 20:
            failures.append(f"{label} degraded {loss:.3f}%")
    require(len(changes) == 7, "missing Y/Q comparison")
    ratios = {}
    targets = {}
    for scenario in ("append", "sparse", "hot"):
        values = distributions[scenario]["parquet_bytes"]["values"]
        require(all(len(values[key]["raw"]) == 8 for key in "FQXY"), "incomplete byte distribution")
        candidate = values["Y"]["median"]
        ratios[scenario] = {f"Y/{base}": candidate / values[base]["median"] for base in "FQX"}
        if scenario == "sparse":
            for base in "FQX":
                reference = values[base]["median"]
                # F and Q require strictly more than 20% savings. X permits exactly 20% growth.
                passed = (
                    5 * candidate <= 6 * reference if base == "X" else 5 * candidate < 4 * reference
                )
                targets[f"Y/{base}"] = passed
                if not passed:
                    failures.append(
                        f"sparse Parquet Y/{base} missed target ({candidate}/{reference} bytes)"
                    )
    return dict(
        degradation_percent=changes, parquet_ratios=ratios, sparse_targets=targets
    ), failures


def summarize(
    root: Path, smoke: bool, joint: bool = False, *, phase4: bool = False, execute: bool = False
) -> Data:
    manifest = json.loads((root / "manifest.json").read_text())
    joint = joint or phase4
    blocks = _blocks(smoke, joint, phase4)
    bases = PHASE4_BASES if phase4 else BASES
    sources = (*SOURCES, "test_runner/fixtures/ltap.py") if phase4 else SOURCES
    binaries = {"postgres", "pgbench", "ltap_wal"}
    if joint:
        binaries.update(DEFERRED_BINARIES)
    require(
        manifest["version"] == (2 if phase4 else 1)
        and manifest["blocks"] == blocks
        and manifest["suffix"] in ("", "-std-fs")
        and manifest["sources"].keys() == set(sources)
        and manifest["hashes"].keys() == binaries
        and manifest["servers"].keys() == ({"B"} if smoke else {"A", "B"}),
        "wrong campaign or build",
    )
    hashes = [*manifest["sources"].values(), *manifest["hashes"].values()]
    for key, server in manifest["servers"].items():
        for name in ("pageserver", "safekeeper"):
            require(smoke or bases[key] in server[name], "wrong service revision")
            hashes.append(server[name + "_sha256"])
    require(all(re.fullmatch("[a-f0-9]{64}", h) for h in hashes), "invalid binary or source digest")
    tenants = set()
    timelines = set()
    cells = {}
    runs: dict[str, dict[str, list[float]]] = {}
    work: dict[str, dict[str, dict[str, list[float]]]] = {}
    failures = []
    for block, order in enumerate(blocks, 1):
        for key in order:
            cell = f"{key}{block}"
            if execute:
                build = _build(manifest, key, block)
                pg = Path(build["pg"])
                wal = Path(manifest["wal"])
                server = build["server"]
                require(
                    _hashes(pg, wal, joint) == build["hashes"]
                    and _identity(Path(server["path"]), None) == server
                    and {s: _sha(Path(s)) for s in sources} == build["sources"],
                    "changed installation or sources",
                )
                os.environ.update(
                    NEON_BIN=server["path"],
                    POSTGRES_DISTRIB_DIR=str(pg),
                    LTAP_WAL=str(wal),
                    LTAP_COEXIST="1",
                    LTAP_COEXIST_MODE=key,
                    LTAP_COEXIST_PROFILE="phase4"
                    if phase4
                    else "joint"
                    if joint
                    else "publication",
                    LTAP_COEXIST_BUILD=json.dumps(build),
                    TEST_OUTPUT=str(root / cell),
                )
                # The fixture requires USE_LFC for explicit zero limits as well.
                # Every primary sets both to zero. Only H/J replicas use LFC.
                run_cases({CASE: (NAME,)}, lfc=True)
            directory, data = read(root, manifest, key, block)
            require(
                data["tenant"] not in tenants and data["timeline"] not in timelines,
                "tenant or timeline reused",
            )
            tenants.add(data["tenant"])
            timelines.add(data["timeline"])
            metrics, periods = transactions(directory, data)
            events = validate(data, key, periods, joint, phase4=phase4)
            witnesses: list[Data] = []
            if "reports" in data:
                report_metrics, witnesses = reports(data, periods, phase4=phase4)
                metrics.update(report_metrics)
            if events:
                latencies = [e["visibility_ms"] for e in events]
                metrics.update(
                    bootstrap_ms=data["bootstrap_ns"] / 1e6,
                    visibility_ms=statistics.median(latencies),
                    maximum_visibility_ms=max(latencies),
                )
                for i, event in enumerate(events, 1):
                    if event["visibility_ms"] > 30000:
                        failures.append(f"{cell} update {i} exceeded 30 seconds")
                    costs = work.setdefault(event["scenario"], {})
                    for name, value in event.items():
                        if name != "scenario":
                            costs.setdefault(name, {}).setdefault(key, []).append(value)
            cells[cell] = dict(metrics=metrics, events=events, witnesses=witnesses)
            if phase4 and events:
                cells[cell]["visibility"] = data["visibility"]
            print(cell, metrics, flush=True)
            for name, value in metrics.items():
                runs.setdefault(name, {}).setdefault(key, []).append(value)
    require(
        {f"{key}{n}" for n, order in enumerate(blocks, 1) for key in order}
        == {p.name for p in root.iterdir() if p.is_dir()},
        "missing or unexpected arm",
    )
    comparisons = {}
    summaries = {}
    for metric, arms in runs.items():
        stats = {key: _stats(values) for key, values in arms.items()}
        summaries[metric] = stats
        if not smoke and metric in HIGHER | LOWER:
            for key in blocks[0][2:]:
                for base in bases:
                    label = f"{metric} {key}/{base}"
                    ratio = stats[key]["median"] / stats[base]["median"]
                    loss = (1 - ratio if metric in HIGHER else ratio - 1) * 100
                    comparisons[label] = loss
                    if loss > 20:
                        failures.append(f"{label} degraded {loss:.3f}%")
    if joint and not smoke:
        for metric, base in (("report_ms", "H"), ("visibility_ms", "I")):
            stats = summaries[metric]
            label = f"{metric} J/{base}"
            loss = (stats["J"]["median"] / stats[base]["median"] - 1) * 100
            comparisons[label] = loss
            if loss > 20:
                failures.append(f"{label} degraded {loss:.3f}%")
    require(len(comparisons) == (0 if smoke else 38 if joint else 96), "incomplete comparison")
    distributions = {}
    for scenario, by_metric in work.items():
        by_cost = {}
        for metric, arms in by_metric.items():
            values = {key: _stats(runs) for key, runs in arms.items()}
            baseline = values["F"]["median"] if not joint else None
            by_cost[metric] = dict(
                values=values,
                ratio_to_full={k: v["median"] / baseline for k, v in values.items()}
                if baseline
                else None,
            )
        distributions[scenario] = by_cost
    batch: Data = {}
    if not joint and not smoke:
        batch, breaches = _batch_gates(summaries, distributions)
        failures.extend(breaches)
    return dict(
        row_group_ablation=batch,
        smoke=smoke,
        blocks=blocks,
        cells=cells,
        metrics=summaries,
        distributions=distributions,
        degradation_percent=comparisons,
        failures=failures,
    )


def _hashes(pg: Path, wal: Path, joint: bool) -> dict[str, str]:
    hashes = dict(
        postgres=_sha(pg / "v17/bin/postgres"),
        pgbench=_sha(pg / "v17/bin/pgbench"),
        ltap_wal=_sha(wal),
    )
    if joint:
        provider = provider_installation(pg, True)
        hashes.update({name: provider[name] for name in DEFERRED_BINARIES})
    return hashes


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixed-bin", type=Path)
    profiles = parser.add_mutually_exclusive_group()
    profiles.add_argument(
        "--joint", action="store_true", help="use the C4 replica and publication matrix"
    )
    profiles.add_argument(
        "--phase4",
        action="store_true",
        help="use the joint Y profile with archived Parquet evidence",
    )
    parser.add_argument(
        "--smoke",
        action="store_true",
        help="all C2 methods, C4 J or phase four BHIJ without performance qualification",
    )
    parser.add_argument(
        "--replay",
        type=Path,
        help="verify the original evidence and summary without starting servers",
    )
    args = parser.parse_args()
    joint = args.joint or args.phase4
    bases = PHASE4_BASES if args.phase4 else BASES
    sources = (*SOURCES, "test_runner/fixtures/ltap.py") if args.phase4 else SOURCES
    if args.replay:
        root = args.replay
        result = summarize(root, args.smoke, joint, phase4=args.phase4)
        require(
            result == json.loads((root / "summary.json").read_text()), "summary differs from replay"
        )
    else:
        bins = {"B": Path(os.environ["NEON_BIN"]).resolve()}
        if not args.smoke:
            if args.fixed_bin is None:
                parser.error("full campaign requires --fixed-bin")
            bins["A"] = args.fixed_bin.resolve()
        pg = Path(os.environ["POSTGRES_DISTRIB_DIR"]).resolve()
        wal = Path(os.getenv("LTAP_WAL", str(bins["B"] / "ltap_wal"))).resolve()
        parent = Path(os.getenv("TEST_OUTPUT", "test_output")).resolve()
        parent.mkdir(parents=True, exist_ok=True)
        root = Path(tempfile.mkdtemp(prefix="coexist-", dir=parent))
        print(f"Coexistence evidence under {root}", flush=True)
        manifest = dict(
            version=2 if args.phase4 else 1,
            blocks=_blocks(args.smoke, joint, args.phase4),
            pg=str(pg),
            wal=str(wal),
            hashes=_hashes(pg, wal, joint),
            suffix="-std-fs" if os.getenv("PAGESERVER_VIRTUAL_FILE_IO_ENGINE") == "std-fs" else "",
            servers={k: _identity(v, None if args.smoke else bases[k]) for k, v in bins.items()},
            sources={s: _sha(Path(s)) for s in sources},
        )
        (root / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        result = summarize(root, args.smoke, joint, phase4=args.phase4, execute=True)
        (root / "summary.json").write_text(json.dumps(result, indent=2) + "\n")
    print(root, flush=True)
    if result["failures"]:
        raise SystemExit("\n".join(result["failures"]))


if __name__ == "__main__":
    main()
