"""Isolated source and Iceberg destination for publication tests."""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from fixtures.common_types import Lsn
from fixtures.neon_fixtures import wait_for_last_flush_lsn

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from mypy_boto3_s3 import S3Client

    from fixtures.ltap_open_catalog import Catalog
    from fixtures.ltap_publish import Publisher
    from fixtures.neon_fixtures import Endpoint, NeonEnv
    from fixtures.remote_storage import MockS3Server


@pytest.fixture
def target(
    mock_s3_server: MockS3Server,
    mock_s3_client: S3Client,
    test_output_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[tuple[Catalog, Publisher]]:
    monkeypatch.setenv("AWS_REQUEST_CHECKSUM_CALCULATION", "WHEN_REQUIRED")
    monkeypatch.setenv("AWS_RESPONSE_CHECKSUM_VALIDATION", "WHEN_REQUIRED")
    from fixtures.ltap_open import NAME
    from fixtures.ltap_open_catalog import test_catalog
    from fixtures.ltap_publish import Publisher

    bucket = f"ltap-{uuid4().hex}"
    mock_s3_client.create_bucket(Bucket=bucket)
    with test_catalog(test_output_dir, mock_s3_server, bucket) as catalog:
        table_uuid = catalog.client.load_table(NAME).metadata.table_uuid
        yield catalog, Publisher(catalog.client, table_uuid, "unbound", uuid4().hex)


def _seed(env: NeonEnv, *, fillfactor: int = 65) -> Endpoint:
    primary = env.endpoints.create_start(
        "main", config_lines=["fsync=on", "synchronous_commit=on", "max_prepared_transactions=16"]
    )
    primary.safe_psql(f"""CREATE TABLE public.items (id integer PRIMARY KEY, value text NOT NULL)
        WITH (fillfactor={fillfactor},autovacuum_enabled=false);
        INSERT INTO public.items SELECT g,repeat('x',150) FROM generate_series(1,1500) g""")
    return primary


def _wait(env: NeonEnv, primary: Endpoint) -> None:
    # Only the deterministic differential tests synchronize here. Supplying
    # the flush position explicitly avoids a test helper CHECKPOINT.
    pos = Lsn(primary.safe_psql_scalar("SELECT pg_current_wal_flush_lsn()"))
    wait_for_last_flush_lsn(
        env, primary, env.initial_tenant, env.initial_timeline, last_flush_lsn=pos
    )
