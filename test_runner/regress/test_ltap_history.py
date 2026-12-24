"""Real PG17 cut expiry and source movement before Iceberg publication."""

from __future__ import annotations

import json
import os
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from urllib.parse import urlsplit
from uuid import uuid4

import pytest
import toml
from fixtures import ltap_source as incremental
from fixtures.common_types import Lsn
from fixtures.ltap_incremental import advance, register
from fixtures.ltap_open_reader import native_reader
from fixtures.neon_fixtures import wait_for_last_flush_lsn
from fixtures.pageserver.http import PageserverApiException
from fixtures.utils import wait_until

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from fixtures.ltap_incremental import Registration
    from fixtures.ltap_open_catalog import Catalog
    from fixtures.ltap_publish import Publisher
    from fixtures.neon_fixtures import Endpoint, NeonEnv, NeonEnvBuilder
    from fixtures.remote_storage import MockS3Server
    from mypy_boto3_s3 import S3Client

pytestmark = pytest.mark.skipif(
    os.getenv("LTAP_INCREMENTAL") != "1", reason="requires the LTAP incremental dependencies"
)


target = incremental.target


@contextmanager
def _fresh_generation(
    env: NeonEnv,
    primary: Endpoint,
    previous: Publisher,
    mock_s3_server: MockS3Server,
    mock_s3_client: S3Client,
    directory: Path,
    branch: str = "main",
    *,
    pages: int = 8,
) -> Iterator[tuple[Catalog, Registration, Publisher]]:
    from fixtures.ltap_open import NAME
    from fixtures.ltap_open_catalog import test_catalog

    bucket = f"ltap-{uuid4().hex}"
    mock_s3_client.create_bucket(Bucket=bucket)
    directory.mkdir()
    with test_catalog(directory, mock_s3_server, bucket) as new_catalog:
        uuid = new_catalog.client.load_table(NAME).metadata.table_uuid
        assert uuid != previous.table_uuid
        reg = register(env, primary, pages=pages, branch=branch)
        assert reg.source != previous.source
        rebuilt = replace(previous, catalog=new_catalog.client, table_uuid=uuid, source=reg.source)
        assert rebuilt.load() is None
        yield new_catalog, reg, rebuilt


def _rebuild(
    env: NeonEnv,
    primary: Endpoint,
    previous: Publisher,
    mock_s3_server: MockS3Server,
    mock_s3_client: S3Client,
    directory: Path,
    branch: str = "main",
) -> None:
    with _fresh_generation(
        env, primary, previous, mock_s3_server, mock_s3_client, directory, branch
    ) as (new_catalog, reg, rebuilt):
        initial = advance(env, reg, rebuilt, verify=True, branch=branch)
        assert initial and initial.oracle == primary.safe_psql("SELECT * FROM items ORDER BY id")
        with native_reader(new_catalog) as reader:
            assert reader("fresh") == (initial.state.snapshot_id, initial.oracle)
        primary.safe_psql("UPDATE items SET value='after rebuild' WHERE id=8")
        pos = Lsn(primary.safe_psql_scalar("SELECT pg_current_wal_flush_lsn()"))
        wait_for_last_flush_lsn(
            env, primary, env.initial_tenant, primary.show_timeline_id(), last_flush_lsn=pos
        )
        next_cut = advance(env, reg, rebuilt, verify=True, branch=branch)
        assert next_cut and next_cut.oracle and next_cut.oracle[7] == (8, "after rebuild")
        assert next_cut.state.lsn > initial.state.lsn
        with native_reader(new_catalog) as reader:
            assert reader("fresh") == (next_cut.state.snapshot_id, next_cut.oracle)


def test_ltap_expired_history(
    neon_env_builder: NeonEnvBuilder,
    target: tuple[Catalog, Publisher],
    mock_s3_server: MockS3Server,
    mock_s3_client: S3Client,
    test_output_dir: Path,
) -> None:
    from fixtures.ltap_open import NAME

    env = neon_env_builder.init_start(
        initial_tenant_conf={
            "lsn_lease_length": "5s",
            "pitr_interval": "0s",
            "gc_period": "0s",
            "compaction_period": "0s",
        }
    )
    primary = incremental._seed(env)
    catalog, unbound = target
    reg = register(env, primary)
    writer = replace(unbound, source=reg.source)
    first = advance(env, reg, writer, verify=True)
    assert first and first.oracle
    tenant, timeline = env.initial_tenant, env.initial_timeline
    ps = env.pageserver.http_client()
    primary.safe_psql("UPDATE items SET value='staged' WHERE id=7")
    incremental._wait(env, primary)
    table = writer.catalog.load_table(NAME)
    location = urlsplit(table.location())
    prefix = location.path.lstrip("/") + "/ltap/"
    applied = staged = None

    def expire() -> None:
        nonlocal applied, staged
        # Observe the actual uploaded state instead of estimating its cut from
        # a later Pageserver position.
        listing = mock_s3_client.list_objects_v2(Bucket=location.netloc, Prefix=prefix)
        (key,) = [
            obj["Key"]
            for obj in listing["Contents"]
            if obj["Key"] != f"{prefix}{first.state.batch}.json"
        ]
        with table.io.new_input(f"s3://{location.netloc}/{key}").open() as stream:
            data = json.load(stream)
        assert data["parent"] == first.state.snapshot_id and data["source"] == reg.source
        staged = Lsn(data["lsn"])
        assert int(staged) > first.state.lsn
        grant = ps.timeline_lsn_lease(tenant, timeline, staged)
        expiry = datetime.fromisoformat(grant["valid_until"])
        primary.safe_psql("UPDATE items SET value='after upload' WHERE id=7")
        incremental._wait(env, primary)
        ps.timeline_checkpoint(tenant, timeline, wait_until_uploaded=True)

        def expired() -> None:
            assert datetime.now(UTC) > expiry

        wait_until(expired, interval=0.1, timeout=15)
        ps.timeline_gc(tenant, timeline, 0)
        applied = Lsn(ps.timeline_detail(tenant, timeline)["applied_gc_cutoff_lsn"])
        # The maximum adjustment by normalize_lsn is the long WAL page header.
        assert int(applied) > int(staged) + 40

        # The log checker sees only the first line of this multiline HTTP error.
        # The typed exception below must include both the precise cause and cutoff.
        env.pageserver.allowed_errors.append(
            rf".*path=/v1/tenant/{tenant}/timeline/{timeline}/lsn_lease .*invalid lsn lease request at {staged}$"
        )

    with pytest.raises(PageserverApiException, match="below the latest gc cutoff") as exc:
        advance(env, reg, writer, before_commit=expire)
    assert exc.value.status_code == 500
    assert staged is not None and applied is not None
    assert (
        f"request at {staged}" in exc.value.message and f"gc cutoff {applied}" in exc.value.message
    )
    assert writer.load() == first.state and len(catalog.posts) == 1
    # A newer lease may succeed even though the parent cut is no longer protected.
    with pytest.raises(ValueError, match="expired source history"):
        advance(env, reg, writer)
    assert writer.load() == first.state and len(catalog.posts) == 1
    _rebuild(env, primary, writer, mock_s3_server, mock_s3_client, test_output_dir / "fresh")
    with native_reader(catalog) as reader:
        assert reader("fresh") == (first.state.snapshot_id, first.oracle)


def test_ltap_branch_rebind(
    neon_env_builder: NeonEnvBuilder,
    target: tuple[Catalog, Publisher],
    mock_s3_server: MockS3Server,
    mock_s3_client: S3Client,
    test_output_dir: Path,
) -> None:
    env = neon_env_builder.init_start(initial_tenant_conf={"lsn_lease_length": "5m"})
    primary = incremental._seed(env)
    catalog, unbound = target
    reg = register(env, primary)
    # Runtime branch names must not change existing format-1 source strings.
    previous_format = json.dumps(
        dict(
            identity=reg.identity,
            history=reg.history,
            start=reg.start,
            oldest=reg.oldest,
            marker=reg.marker,
            pages=reg.pages,
        ),
        sort_keys=True,
    )
    writer = replace(unbound, source=previous_format)
    first = advance(env, reg, writer, verify=True)
    assert first and first.oracle
    fork = env.create_branch("moved", ancestor_branch_name="main")
    assert fork != env.initial_timeline
    child = env.endpoints.create_start(
        "moved", config_lines=["fsync=on", "synchronous_commit=on", "max_prepared_transactions=16"]
    )
    child.safe_psql("UPDATE items SET value='child' WHERE id=7")
    with pytest.raises(ValueError, match="unsupported heap or source"):
        register(env, child)
    with pytest.raises(ValueError, match="source branch changed"):
        advance(env, reg, writer, branch="moved")
    primary.safe_psql("UPDATE items SET value='parent' WHERE id=7")
    incremental._wait(env, primary)
    assert child.safe_psql_scalar("SELECT value FROM items WHERE id=7") == "child"
    assert primary.safe_psql_scalar("SELECT value FROM items WHERE id=7") == "parent"

    # neon_local refuses overwriting a mapping via CLI. Swap the two live
    # timeline bindings in this test tenant's local configuration after upload.
    path = env.repo_dir / "config"
    original = path.read_bytes()

    def switch() -> None:
        config = toml.loads(original.decode())
        names = config["branch_name_mappings"]
        names["main"], names["moved"] = names["moved"], names["main"]
        path.write_text(toml.dumps(config))
        assert ("main", fork) in env.neon_cli.timeline_list(env.initial_tenant)

    try:
        with pytest.raises(ValueError, match="source branch changed"):
            advance(env, reg, writer, before_commit=switch)
        assert ("main", fork) in env.neon_cli.timeline_list(env.initial_tenant)
        with pytest.raises(ValueError, match="source branch changed"):
            advance(env, reg, writer)
    finally:
        path.write_bytes(original)
    assert writer.load() == first.state and len(catalog.posts) == 1
    _rebuild(env, child, writer, mock_s3_server, mock_s3_client, test_output_dir / "child", "moved")
    with native_reader(catalog) as reader:
        assert reader("fresh") == (first.state.snapshot_id, first.oracle)
