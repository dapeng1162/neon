"""Warm, complete replica SQL executions and the cost of the first fresh report."""

from __future__ import annotations

import json
import os
import statistics
import time
from typing import TYPE_CHECKING

import pytest
from fixtures.log_helper import log
from fixtures.ltap_consumers import REPORT

if TYPE_CHECKING:
    from pathlib import Path

    from fixtures.neon_fixtures import NeonEnvBuilder, VanillaPostgres
    from fixtures.port_distributor import PortDistributor

pytestmark = pytest.mark.skipif(
    os.getenv("LTAP_STATEMENT_PERF") != "1", reason="LTAP statement timing"
)


def test_ltap_statement_perf(
    neon_env_builder: NeonEnvBuilder,
    port_distributor: PortDistributor,
    test_output_dir: Path,
    vanilla_pg: VanillaPostgres,
) -> None:
    from fixtures.ltap_service import service_env
    from fixtures.ltap_statement import install, snapshot

    with (
        service_env(neon_env_builder, port_distributor, test_output_dir, vanilla_pg, count=0) as (
            primary,
            service,
        ),
        install(primary) as (replica, path),
    ):
        primary.safe_psql("""
            INSERT INTO items SELECT 42,'group'||i%8 FROM generate_series(1,2000) i;
            INSERT INTO peer SELECT 42,'weight' FROM generate_series(1,2000);
            ANALYZE items,peer
        """)
        expected = [(f"group{i}", 500000, 21000000) for i in range(8)]
        begin = time.monotonic_ns()
        with snapshot(service, replica, path) as stmt:
            setup_us = (time.monotonic_ns() - begin) // 1000
            assert stmt.report() == expected
            cold_us = (time.monotonic_ns() - begin) // 1000
            stmt.reader.execute(REPORT)
            assert stmt.reader.fetchall() == expected
            runs = []
            for first in ("pg", "ltap", "pg"):
                sample = {}
                for mode in (first, "pg" if first == "ltap" else "ltap"):
                    begin = time.monotonic_ns()
                    if mode == "pg":
                        stmt.reader.execute(REPORT)
                        rows = stmt.reader.fetchall()
                    else:
                        rows = stmt.report()
                    sample[mode] = (time.monotonic_ns() - begin) // 1000
                    assert rows == expected
                runs.append(sample)
            result = dict(setup_us=setup_us, cold_us=cold_us, pairs_us=runs, cut=stmt.image.cut)
            (test_output_dir / "statement.json").write_text(json.dumps(result))
            pg, ltap = (statistics.median(s[mode] for s in runs) for mode in ("pg", "ltap"))
            log.info("statement %s speedup %.2f", result, pg / ltap)
            assert ltap <= 1.20 * pg
