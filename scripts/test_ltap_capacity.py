"""Check replay and corrupt individual pieces of a completed 30-second capacity fixture."""

from __future__ import annotations

import argparse
import json
import tempfile
from copy import deepcopy
from pathlib import Path
from typing import TYPE_CHECKING, Any

from ltap_capacity import (
    PATH,
    US,
    V1_COLLECTOR,
    capacity_failures,
    check_buffers,
    check_identity,
    cleanup,
    counters,
    observations,
    read,
    reports,
    require,
    transactions,
    validate,
)

if TYPE_CHECKING:
    from collections.abc import Callable


def reject(label: str, check: Callable[..., Any], *args: Any) -> None:
    try:
        check(*args)
    except ValueError:
        return
    raise ValueError(f"Accepted damaged evidence for {label}")


def clocks(directory: Path, data: dict[str, Any]) -> None:
    starts = reports(data, 30)
    reject(
        "overlap",
        transactions,
        directory,
        data,
        "stream",
        [data["stream"]["start_us"], *starts[1:]],
    )
    with tempfile.TemporaryDirectory() as tmp:
        case = Path(tmp)
        for pattern in ("pgbench_*.stdout", "stream.*"):
            for path in directory.glob(pattern):
                (case / path.name).symlink_to(path.resolve())
        path = case / f"stream.{data['stream']['pid']}"
        path.unlink()
        reject("missing worker", transactions, case, data, "stream", starts)
        raw = (directory / path.name).read_bytes()
        first, tail = raw.split(b"\n", 1)
        for invalid in (first + b"\n" + raw, tail, raw[: raw.rfind(b"\n", 0, -1) + 1]):
            path.write_bytes(invalid)
            reject("transaction sequence or count", transactions, case, data, "stream", starts)
        # Leave the first and last timestamps, sequence and counts intact.
        # Stretch only the last transaction across three earlier completions.
        prefix, last = raw.rstrip(b"\n").rsplit(b"\n", 1)
        fields = last.split()
        earlier = [s for s in prefix.splitlines() if s.split()[0] == fields[0]][-3]
        sec, us = map(int, earlier.split()[-2:])
        latency = (int(fields[4]) - sec) * US + int(fields[5]) - us + 1
        fields[2] = str(latency).encode()
        path.write_bytes(prefix + b"\n" + b" ".join(fields) + b"\n")
        reject("same-client overlap", transactions, case, data, "stream", starts)
        path.write_bytes(raw)
        output = case / "pgbench_stream.stdout"
        contents = output.read_text()
        output.unlink()
        for source, replacement in (
            ("-c16", "-c4"),
            ("-j4", "-j1"),
            ("-T30", "-T29"),
            ("--log-prefix=", "--log-prefix=/elsewhere/"),
            ("--log-prefix=", "--log-prefix=/bad --random-seed=43 --log-prefix="),
            ("--log-prefix=", "--log-prefix=/bad --rate=1 --log-prefix="),
            (data["dsn"], data["dsn"].replace("localhost", "other")),
            ("duration: 30 s", "duration: 29 s"),
        ):
            output.write_text(contents.replace(source, replacement))
            reject("pgbench configuration", transactions, case, data, "stream", starts)


def buffers(manifest: dict[str, Any], data: dict[str, Any], large: bool) -> None:
    reject("opposite CLI profile", check_buffers, manifest, data, not large)
    # The default CI host exercises both profiles without allocating 16 GiB.
    old = dict(manifest, version=1, sources={**manifest["sources"], PATH: V1_COLLECTOR})
    old.pop("primary_buffer_bytes", None)
    stripped = dict(data, layout=["256MB", *data["layout"][1:]])
    stripped.pop("writer_buffers", None)
    check_buffers(old, stripped, False)
    reject("legacy large profile", check_buffers, old, stripped, True)
    if manifest["version"] == 1:
        return
    reject(
        "stripped new profile",
        check_buffers,
        dict(old, sources=manifest["sources"]),
        stripped,
        False,
    )
    for setting, size, other in (("256MB", 256 << 20, 16 << 30), ("16GB", 16 << 30, 256 << 20)):
        profile = dict(manifest, primary_buffer_bytes=size)
        writer = dict(data["writer_buffers"], bytes=size)
        sample = dict(data, writer_buffers=writer, layout=[setting, *data["layout"][1:]])
        big = setting == "16GB"
        check_buffers(profile, sample, big)
        reject("new fields in v1", check_buffers, old, sample, big)
        reject(
            "wrong observed setting",
            check_buffers,
            profile,
            dict(sample, layout=["32MB", *sample["layout"][1:]]),
            big,
        )
        missing = dict(sample)
        del missing["writer_buffers"]
        reject("missing writer", check_buffers, profile, missing, big)
        incomplete = dict(profile)
        del incomplete["primary_buffer_bytes"]
        reject("missing buffer profile", check_buffers, incomplete, sample, big)
        for bad_size in (other, float(size), size - 1):
            wrong = dict(profile, primary_buffer_bytes=bad_size)
            reject("manifest bytes", check_buffers, wrong, sample, big)
        for key, value in (
            ("bytes", other),
            ("bytes", float(size)),
            ("bytes", size + 1),
            ("port", data["ports"]["replica"]),
            ("pid", data["reports"][0]["pid"]),
            ("xid", "0"),
        ):
            changed = dict(sample, writer_buffers={**writer, key: value})
            reject(f"writer {key}", check_buffers, profile, changed, big)


def check(root: Path, large: bool = False) -> None:
    directory, data = read(root, 30)
    result = validate(directory, data, 30, large)
    require(json.loads((root / "summary.json").read_text()) == result, "Smoke summary mismatch")
    manifest = json.loads((root / "manifest.json").read_text())
    buffers(manifest, data, large)
    if manifest["version"] == 2:
        require(
            result["primary_buffer_bytes"] == manifest["primary_buffer_bytes"],
            "Wrong summary bytes",
        )
    reject("short run as 30 minutes", read, root, 1800)
    for key in ("tenant", "timeline", "ports", "prepared"):
        require(result[key] == data[key], f"Missing {key} in summary")
    for key in ("tenant", "timeline"):
        other = f"{int(data[key], 16) ^ 1:032x}"
        reject(key, check_identity, directory, {**data, key: other})
        for role in ("primary", "replica"):
            changed = deepcopy(data)
            changed["endpoints"][role][key] = other
            reject(f"{role} {key}", check_identity, directory, changed)
    for role in ("primary", "replica"):
        for key, value in (("port", data["ports"][role] + 1), ("recovery", role == "primary")):
            changed = deepcopy(data)
            changed["endpoints"][role][key] = value
            reject(f"{role} {key}", check_identity, directory, changed)
    primary, replica = (str(data["ports"][role]) for role in ("primary", "replica"))
    wrong = data["dsn"].replace(f"port={primary}", f"port={replica}")
    reject("DSN port", check_identity, directory, dict(data, dsn=wrong))
    clocks(directory, data)
    total = result["stream"]["count"]
    reject("unprepared plan", reports, dict(data, explain="EXPLAIN (FORMAT JSON) SELECT 1"), 30)
    reject("missing prepared statement", reports, dict(data, prepared=None), 30)
    for key, value in (
        ("pid", data["writer_pid"]),
        ("name", "another_report"),
        ("statement", data["prepared"]["statement"].replace("ORDER BY fact.bucket", "")),
        ("generic_plans", 63),
        ("generic_plans", 65),
        ("generic_plans", 3604),
        ("custom_plans", 1),
    ):
        changed = dict(data, prepared={**data["prepared"], key: value})
        reject(f"prepared {key}", reports, changed, 30)
    for key, replacement in (
        ("pid", data["writer_pid"]),
        ("query", "EXECUTE another_report"),
        ("rows", []),
        ("action", "native"),
        ("engine", dict(data["reports"][3]["engine"], join_rows=0)),
        ("stats", dict(data["reports"][3]["stats"], facts=0)),
        ("start_us", data["reports"][4]["start_us"]),
    ):
        changed = deepcopy(data)
        changed["reports"][3][key] = replacement
        reject(key, reports, changed, 30)
    reject("missing reports", reports, dict(data, reports=data["reports"][:-1]), 30)
    for point in range(4):
        for field, value in (
            ("assigned_xid", None),
            ("backend_xid", None),
            ("snapshot_xmin", "0"),
            ("pid", 0),
        ):
            changed = deepcopy(data)
            changed["points"][point]["writer"][field] = value
            reject(field, observations, changed, 30)
        changed = deepcopy(data)
        changed["points"][point]["visibility"]["rows"] = [-2, -1]
        reject("early visibility", observations, changed, 30)
    reject("missing interval", observations, dict(data, points=data["points"][1:]), 30)
    reject("early commit", observations, dict(data, commit_start_us=data["stream"]["start_us"]), 30)
    reject(
        "retained xmin",
        observations,
        dict(data, released=dict(data["released"], backend_xmin=data["xid"])),
        30,
    )
    reject(
        "missing committed row", observations, dict(data, both=dict(data["both"], rows=[-2])), 30
    )
    changed = deepcopy(data)
    changed["waits"][-1]["polls"][-1]["replay_lsn"] = "0/1"
    reject("late replay", observations, changed, 30)
    for key, value in (
        ("file", "0"),
        ("oid", "0"),
        ("autovacuum", "off"),
        ("vacuum_count", 0),
        ("n_tup_upd", 0),
        ("getpage_wait_seconds_sum", -1),
    ):
        changed = deepcopy(data)
        changed["clean"]["stats"][key] = value
        reject(key, counters, changed, [p["stats"] for p in data["points"]], total)
    for phase in ("before", "after", "final"):
        for key in ("history", "errors", "balance"):
            bad = dict(data[phase])
            bad[key] += 1
            reject(f"{phase} {key}", cleanup, {**data, phase: bad}, total)
    reject("no reclaimed space", cleanup, dict(data, clean=data["full"]), total)
    reject("no observed reuse", cleanup, dict(data, reused=data["clean"]), total)
    bad = deepcopy(data)
    for p in bad["reused"]["pages"]:
        p["block"] += 1
    reject("reuse on other pages", cleanup, bad, total)

    # A completed measurement can still show lost capacity. Do not
    # suppress the observations or relax the exact 20 percent boundary.
    metrics: dict[str, Any] = dict(
        opening=dict(tps=100), closing=dict(tps=80), intervals=[dict(tps=80) for _ in range(3)]
    )
    require(not capacity_failures(metrics, []), "Incorrect 20 percent threshold")
    for sample in [*metrics["intervals"], metrics["closing"]]:
        sample["tps"] = 79
        require(len(capacity_failures(metrics, [])) == 1, "Dropped throughput loss")
        sample["tps"] = 80
    for action in ("bypass", "overflow"):
        changed = deepcopy(data)
        s = changed["reports"][3]
        s["action"] = action
        if action == "bypass":
            s["stats"].update(groups=0, refreshed=0, batches=0, max_batch=0)
            s["engine"]["fact_batches"] = 2
        else:
            s["stats"].update(groups=3, refreshed=3, batches=3, max_batch=23680)
            s["engine"]["fact_batches"] = 3
        reports(changed, 30)
        require(bool(capacity_failures(metrics, [s])), "Bypass or overflow counted as a pass")
    print(
        "Verified replay, worker logs, checkpoints, cache paths, cleanup, reuse and capacity gates"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--large", action="store_true")
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    check(args.root, args.large)
