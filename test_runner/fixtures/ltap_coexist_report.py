"""A single deferred DuckDB session on the C4 read replica."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any

from performance.test_ltap_engine_mix import _mappings, _prompt_barrier

from fixtures.ltap_cache import configure, engine_trace, instance_trace, trace
from fixtures.ltap_guard import REPORT, replica_settings, schema
from fixtures.ltap_rc import require_replica, table_scans
from fixtures.utils import query_scalar

if TYPE_CHECKING:
    from contextlib import ExitStack

    from psycopg2.extensions import cursor

    from fixtures.neon_fixtures import Endpoint


def prepare_inputs(primary: Endpoint) -> None:
    primary.safe_psql_many(
        [
            "CREATE ROLE ltap_analytics NOLOGIN",
            "CREATE ROLE analyst LOGIN IN ROLE ltap_analytics",
            "CREATE EXTENSION neon",
            *schema(),
            "INSERT INTO fact SELECT i,i%32,i%97 FROM generate_series(1,65536) i",
            "INSERT INTO weights SELECT i%32,i/32+1 FROM generate_series(0,1023) i",
            "GRANT SELECT ON fact,weights TO analyst",
            "CREATE TABLE warmup(i int)",
        ]
    )

    # Finish insert-triggered maintenance on the static inputs before
    # timing unrelated writes, with autovacuum still enabled.
    with primary.cursor() as cur:
        cur.execute("VACUUM (ANALYZE) public.fact, public.weights")
        assert cur.statusmessage == "VACUUM"
        cur.execute("SELECT pg_stat_force_next_flush()")


def maintenance(primary: Endpoint) -> dict[str, Any]:
    with primary.cursor() as cur:
        enabled = query_scalar(cur, "SHOW autovacuum")
        assert enabled == "on"
        cur.execute("""SELECT relname,vacuum_count,autovacuum_count,autoanalyze_count
                       FROM pg_stat_user_tables WHERE schemaname='public'
                       AND relname IN ('fact','weights')""")
        return dict(
            autovacuum=enabled,
            tables={
                name: [vacuum, auto, analyze] for name, vacuum, auto, analyze in cur.fetchall()
            },
        )


class Reports:
    def __init__(
        self, stack: ExitStack, primary: Endpoint, evidence: dict[str, Any], *, phase4: bool = False
    ):
        self.evidence = evidence
        self.phase4 = phase4
        env = primary.env
        guard = replica_settings(env)
        guard[guard.index("shared_preload_libraries='neon,pg_duckdb'")] = (
            "shared_preload_libraries='neon,ltap_replica'"
        )
        begin = time.monotonic_ns()
        replica = env.endpoints.new_replica_start(
            primary,
            config_lines=[
                "shared_buffers=32MB",
                "synchronous_commit=on",
                "neon.max_file_cache_size=256MB",
                "neon.file_cache_size_limit=256MB",
                "neon.running_xacts_overflow_policy=wait",
                *guard,
                "ltap.track_pages=on",
                "ltap.replica_reports=on",
            ],
        )
        evidence["replica_ns"] = time.monotonic_ns() - begin
        self.monitor = stack.enter_context(replica.cursor(options="-cstatement_timeout=5s"))
        self.reader = stack.enter_context(replica.cursor(user="analyst"))
        require_replica(self.monitor, replica, 256 << 20)
        configure(self.reader, "duck_delta")
        self.reader.execute("""SELECT current_user,current_database(),oid,
              current_setting('neon.tenant_id'),current_setting('neon.timeline_id'),
              current_setting('transaction_isolation'),current_setting('shared_buffers'),
              current_setting('duckdb.threads'),current_setting('duckdb.max_memory'),
              current_setting('ltap.replica_reports'),current_setting('ltap.track_pages'),
              current_setting('ltap.report_mode'),current_setting('ltap.shared_groups'),
              current_setting('ltap.verify')
              FROM pg_database WHERE datname=current_database()""")
        # This postmaster setting is restricted to privileged observers.
        evidence["settings"] = (
            *self.reader.fetchall()[0],
            query_scalar(self.monitor, "SHOW shared_preload_libraries"),
        )
        assert evidence["settings"][-3:-1] == ("0", "off")
        self.reader_pid = self.reader.connection.get_backend_pid()
        self.monitor_pid = self.monitor.connection.get_backend_pid()
        self.expected = [0] * 32
        for i in range(1, 65537):
            self.expected[i % 32] += i % 97 * 528

    def bootstrap(self, writer: cursor) -> None:
        data = self.evidence
        data["barrier"] = _prompt_barrier(writer, self.monitor)
        assert query_scalar(self.monitor, "SELECT count(*) FROM warmup") == 1025
        mappings = data["mappings"] = {}
        mappings["before_plan"] = _mappings(self.reader_pid, self.monitor_pid)
        data["plan"] = query_scalar(self.reader, "EXPLAIN (FORMAT JSON) " + REPORT)[0]["Plan"]
        mappings["after_plan"] = _mappings(self.reader_pid, self.monitor_pid)
        assert data["plan"].get("Custom Plan Provider") == "LTAPReport"
        data["first"] = self._execute()
        mappings["after_first"] = _mappings(self.reader_pid, self.monitor_pid)
        data["repeat"] = self._execute()

    def _execute(self) -> dict[str, Any]:
        cur = self.reader
        cur.connection.notices.clear()
        # Enclose both monotonic readings with wall-clock pairs. A pause
        # between clock calls widens only its own bound.
        start_us = time.time_ns() // 1000
        start_ns = time.monotonic_ns()
        inner_start_us = time.time_ns() // 1000
        if self.phase4:
            inner_start_ns = time.monotonic_ns()
        cur.execute(REPORT)
        rows = cur.fetchall()
        if self.phase4:
            inner_end_ns = time.monotonic_ns()
        inner_end_us = time.time_ns() // 1000
        end_ns = time.monotonic_ns()
        end_us = time.time_ns() // 1000
        assert rows == list(enumerate(self.expected)) and not table_scans(cur)
        action, stats = trace(cur, "duck_delta")
        notices = [n for n in cur.connection.notices if "LTAP" in n]
        assert not any("LTAP shared" in n or "LTAP reference" in n for n in notices)
        instance = instance_trace(cur)
        assert 0 < instance["init_ns"] <= end_ns - start_ns
        sample = dict(
            notices=notices,
            instance=instance,
            inner_start_us=inner_start_us,
            inner_end_us=inner_end_us,
            start_us=start_us,
            end_us=end_us,
            start_ns=start_ns,
            end_ns=end_ns,
            action=action,
            stats=stats,
            engine=engine_trace(cur, "duck_delta"),
            pid=cur.connection.get_backend_pid(),
            rows=rows,
        )
        if self.phase4:
            sample.update(inner_start_ns=inner_start_ns, inner_end_ns=inner_end_ns)
        return sample

    def run(self, origin_ns: int) -> None:
        samples: list[dict[str, Any]] = []
        self.evidence["samples"] = samples
        # Both H and J have the same absolute slots. 100 ms after each source
        # deadline, a slot falls inside the expected publication interval.
        for i in range(120):
            due = origin_ns + (100 + 500 * i) * 1_000_000
            time.sleep(max(0, (due - time.monotonic_ns()) / 1e9))
            samples.append(dict(due_ns=due, **self._execute()))

    def finish(self, writer: cursor) -> None:
        self.evidence["final"] = _prompt_barrier(writer, self.monitor)
        self.evidence["flush"] = query_scalar(writer, "SELECT pg_current_wal_flush_lsn()")
        self.evidence["items"] = query_scalar(self.monitor, "SELECT count(*) FROM items")
