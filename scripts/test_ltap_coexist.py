"""Replay the smoke run and reject altered copies of the publication and TP evidence."""

from __future__ import annotations

import argparse
import json
import sys
from contextlib import ExitStack
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from unittest.mock import Mock, patch

from ltap_coexist import (
    _batch_gates,
    _double_reads,
    _event_cut,
    _files,
    _static_startup,
    read,
    reports,
    require,
    summarize,
    transactions,
    validate,
)


def _bad_streams(path: Path, data: dict[str, Any]) -> int:
    corruptions = [
        dict(port=data["port"] + 1),
        dict(endpoints={**data["endpoints"], "source": [data["port"], True, "cloud_admin"]}),
        dict(dsn=data["dsn"].replace("localhost", "other")),
        dict(output_dir=str(Path(data["output_dir"]).parent / "other")),
        dict(transaction_log=data["transaction_log"] + ".1"),
        dict(flush_lsn=[data["flush_lsn"][0], data["flush_lsn"][0]]),
    ]
    if "clock" in data:
        corruptions.append(dict(clock=dict(data["clock"], first_line="unrelated")))
    for changes in corruptions:
        try:
            transactions(path, {**data, **changes})
        except ValueError:
            continue
        raise ValueError(f"Accepted wrong TP evidence at {changes.keys()}")
    return len(corruptions)


def check_static_startup(data: dict[str, Any]) -> int:
    """Replay the startup breakdown without importing the optional publication wheels."""
    startup = data["events"][0]["attempts"][0]["startup"]
    bootstrap = data["publication"]["bootstrap_startup"]
    changes: list[tuple[list[str | int], Any]] = [
        (["publication", "registered_start"], 0),
        (["publication", "bootstrap_startup", "requested"], startup["target"]),
        (["publication", "bootstrap_commit_ns"], bootstrap["decode_end_ns"]),
    ]
    for field, value in (
        ("endpoint", bootstrap["endpoint"]),
        ("port", data["port"]),
        ("metrics_port", startup["server_port"]),
        ("server_port", startup["http_port"]),
        ("tenant", "other"),
        ("timeline", "other"),
        ("requested", 0),
        ("target", 0),
        ("replay", 0),
        ("redo", 0),
        ("decode_parent", 0),
        ("decode_cut", 0),
        ("anchor", 0),
        ("start_ns", startup["ready_ns"]),
        ("ready_ns", startup["start_ns"] + 1),
        ("observed_ns", startup["decode_start_ns"]),
        ("decode_end_ns", startup["decode_start_ns"]),
        ("metrics", {}),
    ):
        changes.append((["events", 0, "attempts", 0, "startup", field], value))
    for field, value in (
        ("basebackup_ms", 0),
        ("basebackup_ms", startup["metrics"]["total_startup_ms"] + 1),
        ("basebackup_bytes", 0),
        ("total_startup_ms", 0),
        ("start_postgres_ms", -1),
    ):
        changes.append((["events", 0, "attempts", 0, "startup", "metrics", field], value))
    for fields, value in changes:
        altered = deepcopy(data)
        at: Any = altered
        for key in fields[:-1]:
            at = at[key]
        at[fields[-1]] = value
        try:
            _static_startup(altered, [{} for _ in range(6)])
        except ValueError:
            continue
        raise ValueError(f"accepted invalid joint startup evidence at {fields}")
    return len(changes)


def check_partial_visibility() -> None:
    """A capture failure must leave the acknowledged write in the final report."""
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "test_runner"))
    try:
        from fixtures.ltap_coexist import VisibilityLog
        from performance.test_ltap_coexist import _change
    finally:
        sys.path.pop(0)

    log = VisibilityLog()
    publisher = Mock(visibility=log)
    publisher.capture.side_effect = TimeoutError("capture")
    source = Mock()
    source.fetchall.return_value = [(key, "a" * 240) for key in range(6401, 6501)]
    with (
        patch("performance.test_ltap_coexist.query_scalar", return_value="0/100"),
        patch("time.monotonic_ns", return_value=1),
    ):
        try:
            _change(source, 0, 0, publisher)
        except TimeoutError:
            log.failed_ns = 2
        else:
            raise ValueError("capture unexpectedly succeeded")

    with TemporaryDirectory() as tmp:
        for age in (30_000_000_000, 30_000_000_001):
            with patch("time.monotonic_ns", return_value=1 + age):
                log.save(Path(tmp), {})
            report = json.loads((Path(tmp) / "visibility.json").read_text())
            require(
                report["total"] == report["pending"] == 1
                and report["observed"] == 0
                and report["samples"][0]["acknowledged_ns"] == 1
                and report["samples"][0]["observed_ns"] is None
                and report["unavailable_intervals_ns"] == [[2, None]]
                and report["breaches"] == int(age > 30_000_000_000),
                "lost pending commit or wrong deadline",
            )


def check_joint(root: Path, *, phase4: bool = False) -> None:
    manifest = json.loads((root / "manifest.json").read_text())
    original = json.loads((root / "summary.json").read_text())
    require(
        not original["failures"] and summarize(root, True, True, phase4=phase4) == original,
        "joint replay differs",
    )
    path, data = read(root, manifest, "J", 1)
    _, periods = transactions(path, data)
    rejected = _bad_streams(path, data) + check_static_startup(data)
    samples = data["reports"]["samples"]
    source = data["events"][0]
    first = source["attempts"][0]
    changes: list[tuple[list[str | int], Any]] = [
        (["workload", 1], data["source"][1] + 1),
        (["publication", "pages"], 128),
        (["checkpoints", 0, "checkpoint_distance"], 256 << 20),
        (["checkpoints", 1, "checkpoint_distance"], 4 << 20),
        (["checkpoints", 0, "at_ns"], data["origin_ns"]),
        (["checkpoints", 1, "at_ns"], data["origin_ns"] + data["elapsed_ns"]),
        (["checkpoints", 1, "tenant"], "other"),
        (["publication", "history"], "other"),
        (["events", 0], {k: v for k, v in source.items() if k != "target"}),
        (["events", 0, "target", "checked_ns"], source["due_ns"] + 2_000_000_000),
        (["events", 0, "target", "cut"], source["flush"] - 8),
        (["events", 0, "target", "parent"], source["target"]["parent"] + 8),
        (["events", 0, "target", "parent_until_us"], 0),
        (["events", 0, "attempts", 0, "checks", 0, "durable"], first["cut"] - 8),
        (["events", 0, "attempts", 0, "checks", 1, "cut_until_us"], 0),
        (["events", 0, "attempts", 0, "checks", 1, "history"], "other"),
        (["events", 0, "attempts", 0, "checks", 1, "parent"], first["cut"]),
        (["events", 0, "attempts", 0, "startup"], {}),
        (["events", 0, "attempts"], [first, first]),
        (["events", 0, "fresh", "rows"], 0),
        (["maintenance", 0, "autovacuum"], "off"),
        (["maintenance", 0, "tables", "fact", 0], 0),
        (
            ["maintenance", 1, "tables", "weights", 1],
            data["maintenance"][0]["tables"]["weights"][1] + 1,
        ),
        (["reports", "settings", -3], "8"),
        (["reports", "settings", -2], "on"),
        (
            ["reports", "samples", 3, "notices"],
            [*samples[3]["notices"], "LTAP shared generation=1 saved=1 evicted=0"],
        ),
        (["reports", "samples", 2, "instance", "init_ns"], 0),
        (["reports", "samples", 1, "instance", "kept"], 1),
        (["reports", "samples"], [dict(s, end_ns=s["start_ns"] + 1) for s in samples]),
        (["reports", "samples", 2, "inner_end_us"], samples[2]["end_us"] + 1),
        (["reports", "samples", 3, "end_ns"], samples[3]["end_ns"] + 10_000_000),
        (
            ["reports", "samples", 4],
            dict(
                samples[4],
                **{
                    key: samples[4][key] + 100_000
                    for key in ("start_us", "end_us", "inner_start_us", "inner_end_us")
                },
            ),
        ),
        (["reports", "samples"], samples[:-1]),
        (["reports", "samples", 12, "due_ns"], samples[11]["due_ns"]),
        (["reports", "samples", 56, "rows"], []),
        (["reports", "samples", 0, "action"], "native"),
        (["reports", "samples", 119, "engine", "join_rows"], 0),
        (["reports", "samples", 20, "pid"], 0),
        (["reports", "mappings", "after_first", "reader", "libraries"], []),
        (["reports", "final", "polls", -1, "success"], False),
        # Remove report overlap without touching the successful fresh read.
        (["events", 0, "attempts", 0, "commit_us"], first["start_us"] + 1),
    ]
    if phase4:
        check_partial_visibility()
        before, after = data["clock"]["anchors"]
        early = [stamp - after[1] + before[1] + 1 for stamp in after]
        stepped = deepcopy(data)
        for sample in stepped["reports"]["samples"][6:]:
            for clock_field in ("start", "inner_start", "inner_end", "end"):
                sample[f"wall_{clock_field}_us"] -= 1_678
        require(
            reports(stepped, periods, phase4=True) == reports(data, periods, phase4=True),
            "a later wall-clock step changed the monotonic workload",
        )
        changed_manifest = deepcopy(manifest)
        changed_manifest["hashes"]["postgres"] = "0" * 64
        try:
            read(root, changed_manifest, "J", 1)
        except ValueError as exc:
            require("mismatched cell build" in str(exc), "unexpected build rejection")
            rejected += 1
        else:
            raise ValueError("accepted mismatched phase four build")
        footers = deepcopy(data["publication"]["footers"])
        file = next(name for name, proof in footers.items() if proof["rows"] > 128)
        n = footers[file]["rows"]
        footers[file]["row_groups"] = [min(128, n - i) for i in range(0, n, 128)]
        try:
            _files(path, footers)
        except ValueError:
            rejected += 1
        else:
            raise ValueError("accepted relabeled Parquet archive")
        changes.extend(
            [
                (["clock", "offset_us"], data["clock"]["offset_us"] + 1),
                (["clock", "anchors"], [after, before]),
                (["clock", "anchors", 1], early),
                (["clock", "anchors", 1], [after[0] + 1_400_000, after[1], after[2] + 1_400_000]),
                (["clock", "anchors", 0, 2], before[0] + 50_001),
                (["reports", "first", "start_us"], data["reports"]["first"]["start_us"] + 1),
                (["reports", "samples", 4, "end_us"], samples[4]["end_us"] + 1),
                (["events", 0, "ack_us"], source["ack_us"] + 1),
                (["events", 0, "wall_ack_us"], source["target"]["checked_us"] + 1),
                (["events", 0, "attempts", 0, "start_us"], first["start_us"] + 1),
                (
                    ["events", 0, "attempts", 0, "wall_commit_us"],
                    first["checks"][1]["checked_us"] - 1,
                ),
                (["publication", "pages"], 8),
                (["publication", "batch_rows"], 128),
                (["publication", "footers"], footers),
                (["visibility", "pending"], 1),
                (["visibility", "breaches"], 1),
                (["visibility", "p99_ns"], 0),
                (["visibility", "samples"], data["visibility"]["samples"][:-1]),
                (["visibility", "samples", 0, "acknowledged_ns"], 0),
                (["visibility", "unavailable_intervals_ns"], [[1, None]]),
            ]
        )
    for fields, value in changes:
        altered = deepcopy(data)
        at: Any = altered
        for field in fields[:-1]:
            at = at[field]
        at[fields[-1]] = value
        try:
            validate(altered, "J", periods, True, phase4=phase4)
            reports(altered, periods, phase4=phase4)
        except ValueError:
            continue
        raise ValueError(f"J accepted invalid {fields}")
    # Keep every report and every raw transaction, but move the publication
    # between adjacent slots. Exercise the three-way overlap validator directly.
    gap = deepcopy(data)
    gap["events"][0]["attempts"][0].update(
        start_us=samples[1]["end_us"],
        start_ns=samples[1]["end_ns"],
        commit_us=samples[2]["start_us"],
        commit_ns=samples[2]["start_ns"],
    )
    try:
        reports(gap, periods, phase4=phase4)
    except ValueError as error:
        require("No report and transaction" in str(error), "wrong overlap rejection")
        rejected += 1
    else:
        raise ValueError("Accepted publication between report slots")
    print(f"Rejected {len(changes) + rejected} corrupt joint-load samples")


def check_thresholds() -> None:
    metrics = {
        k: {"Q": {"median": 100}, "Y": {"median": 100}}
        for k in (
            "tps",
            "p50_us",
            "p95_us",
            "p99_us",
            "wal_bytes_per_commit",
            "ingest_bytes_per_second",
            "visibility_ms",
        )
    }
    metrics["tps"]["Y"]["median"] = 80
    metrics["visibility_ms"]["Y"]["median"] = 120
    sizes = {
        key: dict(median=n, raw=[n] * 8)
        for key, n in {"F": 151, "Q": 151, "X": 100, "Y": 120}.items()
    }
    costs = {s: {"parquet_bytes": {"values": sizes}} for s in ("append", "hot", "sparse")}
    proof, failures = _batch_gates(metrics, costs)
    require(not failures and all(proof["sparse_targets"].values()), "incorrect inclusive bound")
    metrics["tps"]["Y"]["median"] = 79
    metrics["visibility_ms"]["Y"]["median"] = 121
    for key in "FQ":
        sizes[key] = dict(median=150, raw=[150] * 8)
    sizes["X"] = dict(median=99, raw=[99] * 8)
    proof, failures = _batch_gates(metrics, costs)
    require(
        len(failures) == 5 and not any(proof["sparse_targets"].values()), "incorrect strict bound"
    )


def check_controls(data: dict[str, Any], first: tuple[int, int]) -> int:
    """Exercise the exact 30-second boundary even in a methods-only smoke."""
    control = deepcopy(data)
    del control["publication"]
    for event in control["events"]:
        for key in ("attempts", "target", "fresh", "loopback_bytes", "done_us", "done_ns"):
            del event[key]
    end = control["events"][-1]["ack_us"] + 30_000_000
    for mode in "AB":
        control["mode"] = mode
        validate(control, mode, [first, (end - 1, end)])
        try:
            validate(control, mode, [first, (end - 2, end - 1)])
        except ValueError:
            continue
        raise ValueError(f"{mode} accepted less than 30 seconds of TP after the last ACK")
    return 2


def check_captures(data: dict[str, Any]) -> int:
    event = data["events"][1]
    target = event["target"]
    parent, cut = target["parent"], target["cut"]
    prior = data["events"][0]["attempts"][-1]["state"]
    upcoming = data["events"][2]
    history = data["publication"]["history"]
    captured = target["checked_ns"]
    rejected = 0
    for scheduled, actual in ((0, 1), (1, 0)):
        try:
            _event_cut(event, prior, history, captured + scheduled, captured + actual)
        except ValueError as err:
            require("late or invalid" in str(err), "unexpected capture failure")
            rejected += 1
        else:
            raise ValueError("accepted capture at the next source boundary")
    changes: list[tuple[list[str | int], Any]] = [
        (["target", "cut"], parent),
        (["target", "last"], cut + 8),
        (["target", "checked_ns"], event["ack_ns"]),
        (["flush"], cut + 8),
        (["attempts", 1, "parent_snapshot"], prior["snapshot"] + 1),
    ]
    samples: list[list[str | int]] = [["target"]]
    for number in range(2):
        for stage in range(2):
            samples.append(["attempts", number, "checks", stage])
    for prefix in samples:
        for key, value in (
            ("history", "other"),
            ("parent", parent + 8),
            ("cut", cut + 8),
            ("durable", cut - 8),
            ("last", cut - 8),
            ("cutoff", parent + 8192),
            ("parent_until_us", target["checked_us"]),
            ("cut_until_us", target["checked_us"]),
            ("checked_ns", 0),
        ):
            changes.append(([*prefix, key], value))
    for fields, value in changes:
        altered = deepcopy(event)
        at: Any = altered
        for field in fields[:-1]:
            at = at[field]
        at[fields[-1]] = value
        try:
            _event_cut(altered, prior, history, upcoming["due_ns"], upcoming["start_ns"])
        except ValueError:
            rejected += 1
            continue
        raise ValueError(f"accepted invalid event proof at {fields}")
    return rejected


def check_cleanup() -> None:
    """Both endpoints must be released even on failed startup, read or teardown."""
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "test_runner"))
    try:
        from fixtures import ltap_coexist as collector
        from fixtures import ltap_incremental
    finally:
        sys.path.pop(0)

    def exercise(failure: str, root: Path) -> None:
        reg = Mock(identity=("a" * 32, "b" * 32))
        parent, candidate = Mock(), Mock()
        env = Mock()
        env.endpoints.create.side_effect = [parent, candidate]
        for i, ep in enumerate((parent, candidate)):
            ep.endpoint_id = f"ep-{i + 1}"
            path = root / ep.endpoint_id
            path.mkdir()
            ep.endpoint_path.return_value = path
            ep.is_running.return_value = False
            ep.stop_and_destroy.side_effect = path.rmdir
        fallback = failure in ("start", "stop", "noop", "stuck", "chain")
        candidate_dir = root / "ep-2"
        if fallback:
            candidate.stop_and_destroy.side_effect = None
            if failure != "stuck":
                env.neon_cli.endpoint_stop.side_effect = (
                    lambda *_args, **_kwargs: candidate_dir.rmdir()
                )
        if failure == "start":
            candidate.start.side_effect = RuntimeError(failure)
        if failure in ("stop", "chain"):
            candidate.stop_and_destroy.side_effect = RuntimeError("stop")
        if failure == "chain":
            env.neon_cli.endpoint_stop.side_effect = RuntimeError("destroy")
        expiry = datetime.now(UTC) + timedelta(minutes=5)
        with patch.object(ltap_incremental, "_lease", return_value=expiry):
            endpoints: list[dict[str, Any]] = []
            try:
                with ExitStack() as stack:
                    original = collector._Historical(stack, env, reg, 80, endpoints)
                    replacement = collector._Historical(stack, env, reg, 160, endpoints)
                    if failure == "read":
                        raise RuntimeError(failure)
                    if not failure:
                        original.close()
                        replacement.close()
            except RuntimeError as error:
                if failure == "chain":
                    require(
                        str(error) == "destroy" and str(error.__context__) == "stop",
                        "cleanup lost the original exception",
                    )
                elif failure == "stuck":
                    require("historical endpoint remains" in str(error), "missed leaked endpoint")
                else:
                    require(failure and str(error) == failure, "unexpected cleanup exception")
            else:
                require(failure in ("", "noop"), "endpoint failure suppressed")
        parent.stop_and_destroy.assert_called_once()
        candidate.stop_and_destroy.assert_called_once()
        if fallback:
            env.neon_cli.endpoint_stop.assert_called_once_with(
                "ep-2", destroy=True, mode="immediate"
            )
        else:
            env.neon_cli.endpoint_stop.assert_not_called()
        require(not (root / "ep-1").exists() and "closed_ns" in endpoints[0], "parent leaked")
        leaked = failure in ("chain", "stuck")
        require(
            candidate_dir.exists() == leaked and ("closed_ns" in endpoints[1]) != leaked,
            "historical endpoint cleanup evidence differs from disk",
        )

    for failure in ("", "start", "read", "stop", "noop", "stuck", "chain"):
        with TemporaryDirectory() as directory:
            exercise(failure, Path(directory))


def check_double_reads(data: dict[str, Any]) -> int:
    endpoints = data["publication"]["static"]
    event = data["events"][1]
    staged, retry = event["attempts"]
    parent = staged["old_scan"]
    discarded = staged["current_scan"]
    changes: list[tuple[list[str | int], Any]] = [
        (["publication", "static"], endpoints[:-1]),
        (["publication", "bootstrap_scan", "source", -1], "other"),
        (["publication", "bootstrap_scan", "rows"], 0),
        (["publication", "static", 2, "accepted_ns"], staged["staged_ns"]),
        (["publication", "static", 3, "endpoint"], discarded["endpoint"]),
        (["publication", "static", 2, "closed_ns"], retry["start_ns"]),
        (["publication", "static", 1, "closing_ns"], retry["start_ns"]),
        (["publication", "static", 3, "accepted_ns"], event["verified_ns"]),
        (["publication", "static", 7, "closed_ns"], 0),
        (["events", 1, "attempts", 0, "current_scan"], {}),
        (["events", 1, "attempts", 0, "old_scan"], {}),
        (["events", 1, "attempts", 1, "old_scan", "pid"], parent["pid"]),
        (["events", 1, "attempts", 1, "old_scan", "endpoint"], discarded["endpoint"]),
        (["events", 1, "attempts", 1, "current_scan", "endpoint"], discarded["endpoint"]),
        (["events", 2, "attempts", 0, "old_scan", "endpoint"], discarded["endpoint"]),
    ]
    for scan in ("old_scan", "current_scan"):
        for field, value in (
            ("port", data["port"]),
            ("boot_us", 0),
            ("anchor", 0),
            ("cut", 0),
            ("redo", 0),
            ("replay", 0),
            ("lease_until_us", 0),
            ("mode", "primary"),
            ("readonly", "off"),
            ("isolation", "read committed"),
            ("start_ns", retry["start_ns"]),
            ("end_ns", retry["commit_ns"]),
            ("rows", 0),
            ("sha256", "other"),
        ):
            changes.append((["events", 1, "attempts", 1, scan, field], value))
    for fields, value in changes:
        altered = deepcopy(data)
        at: Any = altered
        for key in fields[:-1]:
            at = at[key]
        at[fields[-1]] = value
        try:
            _double_reads(altered)
        except ValueError:
            continue
        raise ValueError(f"D accepted invalid historical read at {fields}")
    return len(changes)


def check(root: Path) -> None:
    check_cleanup()
    check_thresholds()
    manifest = json.loads((root / "manifest.json").read_text())
    original = json.loads((root / "summary.json").read_text())
    require(not original["failures"] and summarize(root, True) == original, "smoke replay differs")
    rejected = 0
    for mode in "FPDLXY":
        path, data = read(root, manifest, mode, 1)
        _, periods = transactions(path, data)
        retry = data["events"][1]["attempts"]
        changes: list[tuple[list[str | int], Any]] = [
            (["seconds"], 16),
            (["workload", 1], data["source"][1]),
            (["source", 3], "other"),
            (["events"], data["events"][:-1]),
            (["events", 0, "delta", 10, 1], "x" * 240),
            (["events", 0, "due_ns"], data["events"][1]["due_ns"]),
            (["events", 3, "ack_ns"], 0),
            (["events", 5, "fresh", "sha256"], "unverified"),
            (["events", 2, "fresh", "snapshot"], 0),
            (["events", 1, "attempts"], retry[1:]),
            (["events", 1, "attempts", 0, "state"], retry[1]["state"]),
            (["events", 1, "attempts", 0, "added"], {}),
            (["events", 1, "attempts", 0, "unchanged", "rows"], 0),
            (["events", 1, "attempts", 1, "commit_us"], retry[1]["start_us"]),
            (["publication", "closed", "rows"], 0),
            (["publication", "source", 1], data["workload"][1]),
        ]
        cap = 1024 if mode in "XY" else 128
        changes.append((["publication", "batch_rows"], 128 if cap == 1024 else 1024))
        if mode != "L":
            rejected += check_captures(data)
            cut = data["events"][1]["target"]["cut"]
            changes.extend(
                [
                    (["publication", "history"], "other"),
                    (["events", 1, "attempts", 0, "cut"], cut + 8),
                    (["events", 1, "attempts", 1, "cut"], cut + 8),
                    (["events", 1, "attempts", 1, "state", "lsn"], cut + 8),
                ]
            )
        if mode == "F":
            rejected += check_controls(data, min(periods))
        if mode in "XY":
            proof = data["publication"]
            copied = deepcopy(proof["footers"])
            # Reject a profile relabeled as X or Y while still encoding original batches.
            for index, objects in enumerate(
                (proof["objects"], retry[0]["added"], retry[1]["added"])
            ):
                file = next(
                    k
                    for k in objects
                    if k.endswith(".parquet") and proof["footers"][k]["rows"] > 128
                )
                count = proof["footers"][file]["rows"]
                boundaries = [min(128, count - offset) for offset in range(0, count, 128)]
                changes.append((["publication", "footers", file, "row_groups"], boundaries))
                if index == 0:
                    copied[file]["row_groups"] = boundaries
            try:
                _files(path, copied)
            except ValueError:
                rejected += 1
            else:
                raise ValueError("Accepted false footer lengths despite archived files")
        if mode == "P":
            changes.extend(
                [
                    (["publication", "pages"], 128),
                    (["events", 1, "attempts", 0, "changes", "wal_bytes"], 0),
                    (
                        ["events", 1, "attempts", 0, "changes", "wal_bytes"],
                        retry[0]["changes"]["wal_bytes"] + 8,
                    ),
                    (["events", 1, "attempts", 1, "changes", "modified"], []),
                ]
            )
        elif mode == "D":
            rejected += check_double_reads(data)
            changes.append((["events", 1, "attempts", 0, "old_rows"], 0))
        elif mode in ("F", "X"):
            changes.append((["events", 0, "attempts", 0, "current_rows"], 1))
        elif mode == "L":
            changes.extend(
                [
                    (["publication", "slot", 0], data["workload"][1]),
                    (["publication", "slot_exhausted_and_dropped"], False),
                    (["events", 1, "attempts", 0, "after"], retry[1]["after"]),
                    (["events", 1, "attempts", 1, "feedback_ns"], retry[1]["commit_ns"]),
                    (["events", 1, "attempts", 1, "consumed"], []),
                    (["events", 0, "attempts", 0, "batch", 0, 1], "COMMIT"),
                    (
                        ["events", 0, "attempts", 0, "batch", 2],
                        data["events"][0]["attempts"][0]["batch"][1],
                    ),
                ]
            )
        for fields, value in changes:
            altered = deepcopy(data)
            at: Any = altered
            for field in fields[:-1]:
                at = at[field]
            at[fields[-1]] = value
            try:
                validate(altered, mode, periods)
            except ValueError:
                rejected += 1
                continue
            raise ValueError(f"{mode} accepted invalid {fields}")
        if mode == "P":
            # Preserve all source ACK bounds but remove the overlapping transactions.
            try:
                validate(data, mode, [min(periods), max(periods)])
            except ValueError:
                rejected += 1
            else:
                raise ValueError("accepted publication in a hole in the transaction log")
        if mode == "L":
            rejected += _bad_streams(path, data)
            with TemporaryDirectory() as tmp:
                copy = Path(tmp) / path.parent.name / path.name
                copy.mkdir(parents=True)
                (raw,) = path.glob("txn.*")
                (copy / raw.name).symlink_to(raw.resolve())
                for log in path.glob("pgbench_*.*"):
                    text = log.read_text()
                    if " -i " in text.splitlines()[0]:
                        text = text.replace("dbname=tp", "dbname=postgres")
                    (copy / log.name).write_text(text)
                try:
                    transactions(copy, data)
                except ValueError:
                    rejected += 1
                else:
                    raise ValueError("accepted pgbench initialization in the publication database")
    print(f"Rejected {rejected} corrupt coexistence samples")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    profiles = parser.add_mutually_exclusive_group()
    profiles.add_argument("--joint", action="store_true")
    profiles.add_argument("--phase4", action="store_true")
    args = parser.parse_args()
    if args.joint or args.phase4:
        check_joint(args.root, phase4=args.phase4)
    else:
        check(args.root)
