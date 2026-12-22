"""Reject incomplete or inconsistent PG17 guard campaign artifacts."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from ltap_guard_mix import _run_values


class GuardComparison(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)
        self.raw = self.folder / "txn.1"
        self.tp = self.folder / "tp.json"
        self.mix = self.folder / "mix.json"
        self.raw.write_text(
            "".join(
                f"{i % 4} {i // 4 + 1} {i + 1} 0 {2 + i // 5000} {i % 5000 * 200}\n"
                for i in range(10000)
            )
        )
        (self.folder / "pgbench_3.stdout").write_text(
            "# pgbench -N -n -c4 -j1 --random-seed=42 -t2500 -l --log-prefix=txn\n"
            "transaction type: <builtin: simple update>\n"
            "scaling factor: 1\nnumber of clients: 4\nnumber of threads: 1\n"
            "number of transactions actually processed: 10000/10000\n"
            "number of failed transactions: 0 (0.000%)\n"
            "tps = 5000 (without initial connection time)\n"
        )
        counts = {
            "pageserver_wal_ingest_bytes_received_total": 10000,
            "pageserver_wal_ingest_records_committed_total": 100,
        }
        self.tp.write_text(
            json.dumps(
                dict(
                    transactions=10000,
                    elapsed_ns=2 * 10**9,
                    wal_bytes=10000,
                    flush_lsn=["0/0", "0/2710"],
                    last_record_lsn=["0/0", "0/2710"],
                    counters=[dict.fromkeys(counts, 0), counts],
                    metrics=dict(
                        tps=5000,
                        ingest_bytes_per_second=5000,
                        wal_bytes_per_commit=1,
                        p50_us=5000,
                        p95_us=9500,
                        p99_us=9900,
                        **counts,
                    ),
                )
            )
        )
        resources = [dict(Threads=2, VmHWM=100, read_bytes=1, write_bytes=0)]
        samples = [
            dict(phase=phase, client=0, start_us=start, end_us=start + 1, elapsed_ns=1000, scans=2)
            for start, phase in zip(
                (10, 20, 30, 2100000, 2600000, 3100000, 3600000),
                ("cold", "warm", "refill", *["mixed"] * 4),
                strict=True,
            )
        ]
        self.mix.write_text(
            json.dumps(
                dict(
                    mode="guard",
                    profile="core",
                    clients=1,
                    threads=2,
                    memory_mib=256,
                    heap_bytes=1024,
                    plan={"Custom Plan Provider": "DuckDBScan"},
                    samples=samples,
                    primary_ns=7,
                    endpoint_ns=6,
                    extension_ns=1,
                    replica_ns=2,
                    target="0/10",
                    replay_ns=3,
                    repeat_target="0/20",
                    repeat_replay_ns=4,
                    cache=[[0, 0, 0], [1, 0, 0], [1, 1, 0], [2, 1, 1]],
                    resources_before=resources,
                    resources_after=resources,
                )
            )
        )
        self.assertEqual(_run_values(self.folder, "G", "core")["mixed.p99_us"], 9900)

    def test_reject_wrong_profile(self) -> None:
        mix = json.loads(self.mix.read_text())
        for profile in ("t1", "t4", "m512", "c2", "c4", "large"):
            with self.subTest(profile=profile):
                self.mix.write_text(json.dumps({**mix, "profile": profile}))
                with self.assertRaisesRegex(ValueError, "Configuration mismatch"):
                    _run_values(self.folder, "G", profile)

    def test_reject_repeated_or_invalid_transactions(self) -> None:
        rows = self.raw.read_text().splitlines()
        for first in ("0 1 1 0 2 1", "0 2 0 0 2 1", "0 2 5 1 2 1"):
            with self.subTest(first=first):
                rows[4] = first
                self.raw.write_text("\n".join(rows))
                with self.assertRaisesRegex(ValueError, "Invalid transaction"):
                    _run_values(self.folder, "G", "core")
        self.raw.write_text("0 1 1 0 2 1\n" * 10000)
        with self.assertRaisesRegex(ValueError, "Invalid transaction"):
            _run_values(self.folder, "G", "core")

    def test_recompute_all_six_metrics(self) -> None:
        tp = json.loads(self.tp.read_text())
        for metric in (
            "tps",
            "ingest_bytes_per_second",
            "wal_bytes_per_commit",
            "p50_us",
            "p95_us",
            "p99_us",
        ):
            with self.subTest(metric=metric):
                self.tp.write_text(json.dumps({**tp, "metrics": {**tp["metrics"], metric: 1.25}}))
                with self.assertRaisesRegex(ValueError, "Metric does not match"):
                    _run_values(self.folder, "G", "core")

    def test_reject_missing_scan_and_nonoverlap(self) -> None:
        mix = json.loads(self.mix.read_text())
        for change in (
            {"scans": 1},
            {"elapsed_ns": 0},
            # A wall-clock step can make an apparent overlap unreliable.
            {"elapsed_ns": 6_411_334},
            {"start_us": 900, "end_us": 901},
        ):
            with self.subTest(change=change):
                sample = {**mix["samples"][-1], **change}
                self.mix.write_text(json.dumps({**mix, "samples": [*mix["samples"][:-1], sample]}))
                with self.assertRaises(ValueError):
                    _run_values(self.folder, "G", "core")

    def test_reject_dropped_reports(self) -> None:
        mix = json.loads(self.mix.read_text())
        samples = mix["samples"]
        for i in range(3, len(samples)):
            with self.subTest(dropped=i):
                self.mix.write_text(json.dumps({**mix, "samples": samples[:i] + samples[i + 1 :]}))
                with self.assertRaisesRegex(ValueError, "cadence"):
                    _run_values(self.folder, "G", "core")

    def test_reject_incomplete_diagnostics(self) -> None:
        mix = json.loads(self.mix.read_text())
        for key, wrong in (
            ("target", "0/0"),
            ("repeat_target", mix["target"]),
            ("repeat_replay_ns", 0),
            ("endpoint_ns", 7),
            ("extension_ns", 0),
            ("cache", [[0, 0, 0]] * 4),
        ):
            with self.subTest(key=key):
                self.mix.write_text(json.dumps({**mix, key: wrong}))
                with self.assertRaises(ValueError):
                    _run_values(self.folder, "G", "core")
                self.mix.write_text(json.dumps({k: v for k, v in mix.items() if k != key}))
                with self.assertRaises(ValueError):
                    _run_values(self.folder, "G", "core")


if __name__ == "__main__":
    unittest.main()
