"""Serial controls for whole-table, physical, two-cut and logical publication.

The key-based controls deliberately accept only this synthetic stream and have
no independent recovery path. Neither supplies changes to the physical reader.
"""

from __future__ import annotations

import json
import os
import re
import time
from typing import TYPE_CHECKING
from uuid import uuid4

import psycopg2
import pytest
from fixtures.common_types import Lsn
from fixtures.ltap_incremental import _cut, advance, reference_rows, register
from fixtures.ltap_open_reader import native_reader
from psycopg2.extras import LogicalReplicationConnection

if TYPE_CHECKING:
    from pathlib import Path

    from fixtures.ltap_publish import Groups
    from fixtures.neon_fixtures import Endpoint, NeonEnvBuilder
    from fixtures.remote_storage import MockS3Server
    from mypy_boto3_s3 import S3Client

pytestmark = pytest.mark.skipif(
    os.getenv("LTAP_INCREMENTAL") != "1", reason="dedicated publication comparison"
)

# These values are intentionally free of quoting and escaping. Fail on any
# other test_decoding output, schema, unexpected transaction or operation.
CHANGE = re.compile(
    r"table public.items: (INSERT|UPDATE): id\[integer\]:(\d+) value\[text\]:'([a-z]+)'"
)
DECODE = """SELECT lsn,data FROM pg_logical_slot_{}_changes(
    'ltap_control',NULL,1,'include-xids','0','skip-empty-xacts','1')"""


def _export(primary: Endpoint) -> tuple[int, dict[int, str]]:
    conn = psycopg2.connect(
        **primary.conn_options(), connection_factory=LogicalReplicationConnection
    )
    try:
        cur = conn.cursor()
        cur.execute("CREATE_REPLICATION_SLOT ltap_control LOGICAL test_decoding EXPORT_SNAPSHOT")
        _, point, snapshot, _ = cur.fetchall()[0]
        with primary.cursor(autocommit=False) as reader:
            reader.connection.set_session(isolation_level="REPEATABLE READ", readonly=True)
            reader.execute("SET TRANSACTION SNAPSHOT %s", (snapshot,))
            reader.execute("SELECT id,value FROM public.items")
            return int(Lsn(point)), dict(reader.fetchall())
    finally:
        conn.close()


def _by_key(rows: dict[int, str], changed: set[int]) -> Groups:
    groups: Groups = {key // 512: [] for key in changed}
    for key, value in sorted(rows.items()):
        if key // 512 in groups:
            groups[key // 512].append((key, value))
    return groups


def test_ltap_publish_costs(
    neon_env_builder: NeonEnvBuilder,
    mock_s3_server: MockS3Server,
    mock_s3_client: S3Client,
    test_output_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from fixtures.ltap_open import NAME
    from fixtures.ltap_open_catalog import test_catalog
    from fixtures.ltap_publish import Publisher

    monkeypatch.setenv("AWS_REQUEST_CHECKSUM_CALCULATION", "WHEN_REQUIRED")
    monkeypatch.setenv("AWS_RESPONSE_CHECKSUM_VALIDATION", "WHEN_REQUIRED")
    env = neon_env_builder.init_start(initial_tenant_conf={"lsn_lease_length": "5m"})
    primary = env.endpoints.create_start(
        "main", config_lines=["wal_level=logical", "synchronous_commit=on"]
    )
    samples = []
    for mode in ("logical", "full", "pages8", "diff", "pages32", "pages128"):
        primary.safe_psql("""DROP TABLE IF EXISTS items;
            CREATE TABLE items(id integer PRIMARY KEY,value text NOT NULL)
                WITH (autovacuum_enabled=false,fillfactor=80);
            INSERT INTO items SELECT g,repeat('x',240) FROM generate_series(1,6400) g""")
        expected = dict.fromkeys(range(1, 6401), "x" * 240)
        physical = mode.startswith("pages")
        reg = register(env, primary, int(mode[5:]) if physical else 8)
        bucket = f"ltap-{uuid4().hex}"
        mock_s3_client.create_bucket(Bucket=bucket)
        folder = test_output_dir / mode
        folder.mkdir()
        with (
            test_catalog(folder, mock_s3_server, bucket) as catalog,
            native_reader(catalog) as read,
        ):
            uuid = catalog.client.load_table(NAME).metadata.table_uuid
            writer = Publisher(catalog.client, uuid, reg.source, uuid4().hex)
            if physical:
                version = advance(env, reg, writer)
                assert version
                state = version.state
            else:
                if mode == "logical":
                    point, rows = _export(primary)
                else:
                    point = _cut(env, reg, reg.marker[0])
                    rows = dict(reference_rows(env, point))
                assert rows == expected
                groups = _by_key(rows, set(rows)) if mode != "full" else {0: sorted(rows.items())}
                state = writer.publish(None, point, {}, groups, anchor=reg.oldest)
            assert read("fresh") == (state.snapshot_id, sorted(expected.items()))
            for scenario, keys, char in [
                ("append", range(6401, 6501), "a"),
                ("sparse", range(1, 6401, 64), "s"),
                ("hot", range(1, 101), "h"),
            ]:
                with primary.cursor() as cur:
                    if scenario == "append":
                        cur.execute(
                            "INSERT INTO items SELECT g,repeat('a',240) FROM generate_series(6401,6500) g"
                        )
                    else:
                        cur.execute(
                            "UPDATE items SET value=repeat(%s,240) WHERE id=ANY(%s)",
                            (char, list(keys)),
                        )
                    start = time.monotonic_ns()
                    assert cur.rowcount == 100
                    cur.execute("SELECT pg_current_wal_flush_lsn()")
                    flush = int(Lsn(cur.fetchall()[0][0]))
                expected.update(dict.fromkeys(keys, char * 240))
                previous = state
                scanned = 0
                wal = 0
                decoded = 0
                if physical:
                    _cut(env, reg, flush)
                    version = advance(env, reg, writer)
                    assert version
                    state = version.state
                    assert not state.pending
                    scanned = sum(map(len, version.groups.values()))
                    wal = version.changes["wal_bytes"]
                else:
                    if mode == "logical":
                        batch = primary.safe_psql(DECODE.format("peek"))
                        assert (
                            batch[0][1] == "BEGIN"
                            and batch[-1][1] == "COMMIT"
                            and len(batch) == 102
                        )
                        point = int(Lsn(batch[-1][0]))
                        changed = set()
                        for _, record in batch[1:-1]:
                            match = CHANGE.fullmatch(record)
                            assert match
                            op, key, value = match.groups()
                            assert (op == "UPDATE") == (int(key) in rows)
                            rows[int(key)] = value
                            changed.add(int(key))
                        groups = _by_key(rows, changed)
                        decoded = sum(len(text.encode()) for _, text in batch)
                    else:
                        point = _cut(env, reg, flush)
                        rows = dict(reference_rows(env, point))
                        scanned = len(rows)
                        if mode == "diff":
                            old = dict(reference_rows(env, previous.lsn))
                            scanned += len(old)
                            groups = _by_key(
                                rows,
                                {k for k in old.keys() | rows.keys() if old.get(k) != rows.get(k)},
                            )
                        else:
                            groups = {0: sorted(rows.items())}
                    state = writer.publish(previous, point, {}, groups, anchor=reg.oldest)
                    if mode == "logical":
                        # Consume just the batch whose snapshot has committed.
                        assert primary.safe_psql(DECODE.format("get")) == batch
                published = time.monotonic_ns()
                snapshot, actual = read("fresh")
                done = time.monotonic_ns()
                assert (snapshot, actual) == (state.snapshot_id, sorted(expected.items()))
                written = sum(
                    size
                    for g, size in state.sizes.items()
                    if previous.files.get(g) != state.files[g]
                )
                samples.append(
                    dict(
                        mode=mode,
                        scenario=scenario,
                        source_rows_read=scanned,
                        wal_stream_bytes=wal,
                        logical_message_bytes=decoded,
                        parquet_bytes=written,
                        live_bytes=sum(state.sizes.values()),
                        reader_ns=done - published,
                        visibility_ns=done - start,
                    )
                )
                (test_output_dir / "costs.json").write_text(json.dumps(samples, indent=2))
                assert done - start <= 30_000_000_000
        if mode == "logical":
            primary.safe_psql("SELECT pg_drop_replication_slot('ltap_control')")
    assert len(samples) == 18
