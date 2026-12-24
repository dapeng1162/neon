"""Exercise the selected physical layout across a failed upload and a writer restart."""

from __future__ import annotations

import json
import os
import time
from dataclasses import replace
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

import pytest
from fixtures import ltap_source
from fixtures.ltap import VisibilityProbe
from fixtures.ltap_incremental import advance, register
from fixtures.ltap_open_reader import native_reader
from test_ltap_history import _fresh_generation

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from fixtures.ltap import Rows
    from fixtures.ltap_incremental import Publication
    from fixtures.ltap_open_catalog import Catalog
    from fixtures.ltap_publish import Publisher
    from fixtures.neon_fixtures import NeonEnvBuilder
    from fixtures.remote_storage import MockS3Server
    from mypy_boto3_s3 import S3Client

pytestmark = pytest.mark.skipif(os.getenv("LTAP_PHASE4") != "1", reason="LTAP physical candidate")
target = ltap_source.target


def test_ltap_candidate_recovery(
    neon_env_builder: NeonEnvBuilder,
    target: tuple[Catalog, Publisher],
    mock_s3_server: MockS3Server,
    mock_s3_client: S3Client,
    test_output_dir: Path,
) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq
    from fixtures.ltap_open import NAME

    env = neon_env_builder.init_start(initial_tenant_conf={"lsn_lease_length": "5m"})
    primary = ltap_source._seed(env, fillfactor=90)
    catalog, unbound = target
    reg = register(env, primary, pages=32)
    writer = replace(unbound, source=reg.source, batch_rows=1024)
    rows = dict.fromkeys(range(1, 1501), "x" * 150)
    probe = VisibilityProbe("items", sorted(rows.items()))
    snapshots: list[dict[str, int | str]] = []
    table = catalog.client.load_table(NAME)
    location = urlsplit(table.location())

    def change(key: int, value: str) -> None:
        rows[key] = value
        expected = sorted(rows.items())
        with primary.cursor() as cur:
            cur.execute("UPDATE items SET value=%s WHERE id=%s", (value, key))
            probe.commit(len(probe.samples) + 1, expected, time.monotonic_ns())
            assert cur.rowcount == 1
        ltap_source._wait(env, primary)

    def verify(pub: Publication, read: Callable[[str], tuple[int, Rows]], dest: Publisher) -> None:
        snapshot, actual = read("fresh")
        finished = time.monotonic_ns()
        assert snapshot == pub.state.snapshot_id
        assert actual == pub.oracle == sorted(rows.items())
        version = len(probe.samples)
        probe.observe(version, actual, finished)
        snapshots.append(
            dict(version=version, snapshot=snapshot, lsn=pub.state.lsn, uuid=str(dest.table_uuid))
        )
        assert dest.load() == pub.state and not pub.state.pending
        # All changes are on the first heap page. Require an actual 1024-row
        # group plus its tail, including on both incremental publications.
        assert len(pub.groups[0]) > 1024
        assert pub.state.files.keys() == {0, 1}
        assert pub.groups.keys() == ({0} if pub.plans else {0, 1})
        assert len(pub.plans) == int(version in (1, 3))
        io = dest.catalog.load_table(NAME).io
        for group, batch in pub.groups.items():
            with io.new_input(pub.state.files[group]).open() as stream:
                footer = pq.read_metadata(pa.BufferReader(stream.read()))
            assert [footer.row_group(i).num_rows for i in range(footer.num_row_groups)] == [
                min(1024, len(batch) - i) for i in range(0, len(batch), 1024)
            ]

    def files() -> set[str]:
        listing = mock_s3_client.list_objects_v2(
            Bucket=location.netloc, Prefix=location.path.lstrip("/") + "/data/"
        )
        assert not listing["IsTruncated"]
        return {f"s3://{location.netloc}/{obj['Key']}" for obj in listing["Contents"]}

    def staged() -> str:
        (path,) = files() - previous
        with table.io.new_input(path).open() as stream:
            data = pq.read_table(pa.BufferReader(stream.read())).to_pydict()
        assert (
            sorted(zip(data["id"], data["value"], strict=True))
            == sorted(rows.items())[: len(first_group)]
        )
        return path

    def interrupt() -> None:
        staged()
        raise InterruptedError("staged before catalog commit")

    def restart() -> None:
        staged()
        primary.stop().start()

    try:
        initial = advance(env, reg, writer, verify=True)
        assert initial and reg.pages == 32
        first_group = primary.safe_psql(
            "SELECT id,value FROM items WHERE ctid < '(32,0)'::tid ORDER BY id"
        )
        assert sorted(initial.groups[0]) == first_group
        with native_reader(catalog) as read:
            verify(initial, read, writer)
            previous = files()
            change(7, "retry")
            with pytest.raises(InterruptedError, match="staged before catalog commit"):
                advance(env, reg, writer, before_commit=interrupt)
            assert writer.load() == initial.state and len(catalog.posts) == 1
            assert read("fresh") == (initial.state.snapshot_id, probe.expected[0])
            abandoned = staged()
            retried = advance(env, reg, replace(writer), verify=True)
            assert retried and abandoned not in retried.state.files.values()
            verify(retried, read, writer)
            assert retried.state.files[1] == initial.state.files[1]
            # Replaying the same request against its original parent must
            # fail before another REST commit, even with a new writer object.
            with pytest.raises(ValueError, match="stale base"):
                replace(writer).publish(
                    initial.state,
                    retried.state.lsn,
                    {},
                    retried.groups,
                    anchor=retried.state.anchor,
                )
            assert writer.load() == retried.state and len(catalog.posts) == 2
            previous = files()
            change(8, "restart")
            with pytest.raises(ValueError, match="source generation or history changed"):
                advance(env, reg, writer, before_commit=restart)
            staged()
            with pytest.raises(ValueError, match="source generation or history changed"):
                advance(env, reg, replace(writer))
            assert writer.load() == retried.state and len(catalog.posts) == 2
            assert read("fresh") == (retried.state.snapshot_id, probe.expected[1])

        with (
            _fresh_generation(
                env,
                primary,
                writer,
                mock_s3_server,
                mock_s3_client,
                test_output_dir / "rebuilt",
                pages=32,
            ) as (fresh, current, rebuilt),
            native_reader(fresh) as read,
        ):
            assert current.history != reg.history and current.identity == reg.identity
            assert current.pages == 32 and rebuilt.batch_rows == 1024
            restored = advance(env, current, rebuilt, verify=True)
            assert restored and restored.state.lsn > retried.state.lsn
            verify(restored, read, rebuilt)
            change(9, "new generation")
            latest = advance(env, current, rebuilt, verify=True)
            assert latest and latest.state.lsn > restored.state.lsn
            verify(latest, read, rebuilt)
            assert len(fresh.posts) == 2
        with native_reader(catalog) as stale:
            assert stale("fresh") == (retried.state.snapshot_id, probe.expected[1])
        assert len(probe.samples) == 3
        probe.require_complete(time.monotonic_ns())
    finally:
        report = probe.report(time.monotonic_ns())
        report["publications"] = snapshots
        (test_output_dir / "visibility.json").write_text(json.dumps(report, indent=2))
