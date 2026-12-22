"""Constrained report and isolated server settings for the guarded PG17 extension."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

from fixtures.ltap import Rows, compare_rows
from fixtures.ltap_rc import DUCK_CONFIG

if TYPE_CHECKING:
    from fixtures.neon_fixtures import NeonEnv

SETTINGS = [*DUCK_CONFIG, "duckdb.async_threads=0", "duckdb.max_temp_directory_size='64MB'"]

REPORT = """SELECT fact.bucket, sum(amount * weight)
              FROM public.fact JOIN public.weights ON fact.bucket=weights.bucket
              GROUP BY fact.bucket ORDER BY fact.bucket"""


def replica_settings(env: NeonEnv) -> list[str]:
    return [
        *SETTINGS,
        f"ltap.tenant_id='{env.initial_tenant}'",
        f"ltap.timeline_id='{env.initial_timeline}'",
    ]


def schema(fact_limit: int = 65536) -> list[str]:
    assert fact_limit in (65536, 4194304)
    return [
        f"""CREATE TABLE fact (
              id int PRIMARY KEY CHECK (id >= 1 AND id <= {fact_limit}),
              bucket int NOT NULL,
              amount int NOT NULL CONSTRAINT amounts CHECK (amount >= 0 AND amount <= 96))""",
        """CREATE TABLE weights (
              bucket int NOT NULL,
              weight int NOT NULL CHECK (weight >= 1 AND weight <= 32),
              PRIMARY KEY (bucket, weight))""",
    ]


def compare_notices(notices: list[str], expected: Rows) -> None:
    reference = [
        tuple(map(int, match.groups()))
        for notice in notices
        if (match := re.search(r"LTAP reference (-?\d+) (\d+)", notice))
    ]
    compare_rows(reference, expected, ordered=True)
