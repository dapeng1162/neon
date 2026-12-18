"""Result and visibility checks shared by LTAP experiments."""

from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass
from typing import TYPE_CHECKING, Any

from fixtures.common_types import Lsn
from fixtures.utils import query_scalar, wait_until

if TYPE_CHECKING:
    from psycopg2.extensions import cursor

Rows = list[tuple[Any, ...]]
LIMIT_NS = 30_000_000_000


RC = "BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY"
REPLAY_MARKER = "SELECT pg_logical_emit_message(true, 'ltap', 'replay marker')"


def catch_up(writer: cursor, reader: cursor) -> Lsn:
    # An idle primary can flush a page ending in the middle of a WAL
    # record. Emit a later complete record with its own commit behind it.
    flushed = Lsn(query_scalar(writer, "SELECT pg_current_wal_flush_lsn()"))
    target = Lsn(query_scalar(writer, REPLAY_MARKER))
    assert target > flushed

    def replayed() -> None:
        replay = query_scalar(reader, "SELECT pg_last_wal_replay_lsn()")
        assert replay is not None and Lsn(replay) >= target, f"{flushed=}, {target=}, {replay=}"

    wait_until(replayed, interval=0.05)
    return target


def compare_rows(actual: Rows, expected: Rows, *, ordered: bool = False) -> None:
    if ordered:
        assert actual == expected, "ordered result mismatch"
    else:
        seen, wanted = Counter(actual), Counter(expected)
        assert seen == wanted, (
            f"row multiplicity mismatch: {(wanted - seen).total()} missing,"
            f" {(seen - wanted).total()} extra"
        )


@dataclass
class Sample:
    version: int
    acknowledged_ns: int
    observed_ns: int | None = None
    covered_by: int | None = None


class VisibilityProbe:
    """Track one table with a serialized writer and a contiguous source history.

    Callers supply independently expected rows for every committed version.
    All timestamps come from the same monotonic clock.
    """

    def __init__(self, table: str, initial: Rows):
        self.table = table
        self.expected = [initial.copy()]
        self.samples: list[Sample] = []
        self.visible = 0
        self.outages: list[tuple[int, int | None]] = []
        self.last_ns = 0

    def _advance(self, at_ns: int) -> None:
        assert at_ns >= self.last_ns, "clock went backwards"
        self.last_ns = at_ns

    def commit(self, version: int, expected: Rows, at_ns: int) -> None:
        assert version == len(self.expected), "non-contiguous source progress"
        self._advance(at_ns)
        self.expected.append(expected.copy())
        self.samples.append(Sample(version, at_ns))

    def unavailable(self, at_ns: int) -> None:
        self._advance(at_ns)
        if not self.outages or self.outages[-1][1] is not None:
            self.outages.append((at_ns, None))

    def observe(self, version: int, rows: Rows, at_ns: int) -> None:
        assert version >= self.visible, "version regressed"
        assert version < len(self.expected), "unknown version"
        compare_rows(rows, self.expected[version])
        self._advance(at_ns)
        if self.outages and self.outages[-1][1] is None:
            self.outages[-1] = (self.outages[-1][0], at_ns)
        # A complete later version covers every preceding pending commit.
        for sample in self.samples[self.visible : version]:
            sample.observed_ns = at_ns
            sample.covered_by = version
        self.visible = version

    def report(self, now_ns: int) -> dict[str, Any]:
        self._advance(now_ns)
        measured = []
        records = []
        breaches = 0
        for sample in self.samples:
            elapsed = None
            if sample.observed_ns is not None:
                elapsed = sample.observed_ns - sample.acknowledged_ns
                measured.append(elapsed)
            age = now_ns - sample.acknowledged_ns if elapsed is None else elapsed
            breaches += age > LIMIT_NS
            records.append({**asdict(sample), "latency_ns": elapsed, "breach": age > LIMIT_NS})

        measured.sort()
        return {
            "table": self.table,
            "as_of_ns": now_ns,
            "samples": records,
            "total": len(records),
            "observed": len(measured),
            "pending": len(records) - len(measured),
            "breaches": breaches,
            "unavailable_intervals_ns": self.outages.copy(),
            "max_ns": measured[-1] if measured else None,
            **{
                f"p{p}_ns": measured[(len(measured) * p - 1) // 100] if measured else None
                for p in (50, 95, 99)
            },
        }

    def require_complete(self, now_ns: int) -> None:
        report = self.report(now_ns)
        assert report["total"] and not report["pending"], f"incomplete visibility: {report}"
        assert not report["breaches"], f"visibility deadline exceeded: {report}"
