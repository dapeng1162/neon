from __future__ import annotations

import tarfile
from typing import TYPE_CHECKING

import pytest
from fixtures.log_helper import log
from fixtures.neon_fixtures import wait_for_wal_insert_lsn
from fixtures.pg_version import PgVersion
from fixtures.utils import query_scalar, wait_until

if TYPE_CHECKING:
    from pathlib import Path

    from fixtures.neon_fixtures import Endpoint, NeonEnvBuilder, PgBin


#
# Test compute node start after clog truncation
#
def test_clog_truncate(neon_env_builder: NeonEnvBuilder):
    # Use a multi-sharded tenant because WAL ingest logic is shard-dependent, and
    # this test is one of the very few that exercises a CLogTruncate WAL record.
    # Inspect files restored by basebackup, even when lazy download is available.
    env = neon_env_builder.init_start(
        initial_tenant_shard_count=2, initial_tenant_conf={"lazy_slru_download": False}
    )

    # set aggressive autovacuum to make sure that truncation will happen
    config = [
        "autovacuum_max_workers=10",
        "autovacuum_vacuum_threshold=0",
        "autovacuum_vacuum_insert_threshold=0",
        "autovacuum_vacuum_cost_delay=0",
        "autovacuum_vacuum_cost_limit=10000",
        "autovacuum_naptime =1s",
        "autovacuum_freeze_max_age=100000",
    ]

    endpoint = env.endpoints.create_start("main", config_lines=config)

    # Install extension containing function needed for test
    endpoint.safe_psql("CREATE EXTENSION neon_test_utils")

    # Consume many xids to advance clog
    log.info("Consuming xids...")
    with endpoint.cursor() as cur:
        xid_bytes = query_scalar(cur, "SELECT typlen FROM pg_type WHERE oid = 'xid'::regtype")
        assert xid_bytes in (4, 8)
        segments = (
            ["pg_xact/000000000000000", "pg_csnlog/000000000000000"]
            if xid_bytes == 8
            else ["pg_xact/0000"]
        )
        for segment in segments:
            assert (endpoint.pg_data_dir_path() / segment).is_file(), segment

        cur.execute("select test_consume_xids(1000*1000*10);")
        log.info("xids consumed")

        # call a checkpoint to trigger TruncateSubtrans
        cur.execute("CHECKPOINT;")

        # ensure WAL flush
        cur.execute("select txid_current()")
        log.info(cur.fetchone())

    def assert_segments_removed(pgdata: Path):
        for segment in segments:
            assert not (pgdata / segment).exists(), segment

    log.info("Waiting for truncation...")
    wait_until(lambda: assert_segments_removed(endpoint.pg_data_dir_path()))

    # checkpoint to advance latest lsn
    log.info("Checkpointing...")
    with endpoint.cursor() as cur:
        cur.execute("CHECKPOINT;")
        lsn_after_truncation = query_scalar(cur, "select pg_current_wal_insert_lsn()")

    # create new branch after clog truncation and start a compute node on it
    log.info(f"create branch at lsn_after_truncation {lsn_after_truncation}")
    env.create_branch(
        "test_clog_truncate_new",
        ancestor_branch_name="main",
        ancestor_start_lsn=lsn_after_truncation,
    )
    endpoint2 = env.endpoints.create_start("test_clog_truncate_new")

    # check that new node doesn't contain truncated segment
    assert_segments_removed(endpoint2.pg_data_dir_path())


def test_clog_truncate_lazy_remote_only(
    neon_env_builder: NeonEnvBuilder, pg_bin: PgBin, test_output_dir: Path
):
    """Freezing after a lazy restart must also truncate segments held only by the PS."""
    if pg_bin.pg_version != PgVersion.V17:
        pytest.skip("CSNLOG requires PG17")
    header = pg_bin.pg_bin_path.parent / "include/postgresql/server/c.h"
    if not header.exists() or "#define NEON_XID64 " not in header.read_text():
        pytest.skip("requires a dedicated 64-bit XID build")

    env = neon_env_builder.init_start(initial_tenant_conf={"lazy_slru_download": True})
    config = ["autovacuum=off"]
    primary = env.endpoints.create_start("main", config_lines=config)
    primary.safe_psql("CREATE EXTENSION neon_test_utils")
    # datfrozenxid of every database participates in the global horizon.
    primary.safe_psql("ALTER DATABASE template0 ALLOW_CONNECTIONS true")
    databases = primary.safe_psql("SELECT datname FROM pg_database ORDER BY datname")
    per_clog = 1 << 20
    per_csn = 1 << 15
    sizes = {"pg_xact": per_clog, "pg_csnlog": per_csn}

    def freeze(endpoint: Endpoint) -> int:
        for (name,) in databases:
            endpoint.safe_psql("VACUUM FREEZE", dbname=name)
        return endpoint.safe_psql_scalar("SELECT min(datfrozenxid::text::bigint) FROM pg_database")

    def remote_segments(endpoint: Endpoint, label: str) -> dict[str, set[int]]:
        tenant, timeline = env.initial_tenant, env.initial_timeline
        lsn = wait_for_wal_insert_lsn(env, endpoint, tenant, timeline)
        # fullbackup always includes all remote SLRUs, independent of the lazy flag.
        output = test_output_dir / f"{label}.tar"
        pg_bin.take_fullbackup(env.pageserver, tenant, timeline, lsn, output)
        with tarfile.open(output) as archive:
            return {
                kind: {
                    int(file.name.split("/")[1], 16)
                    for file in archive.getmembers()
                    if file.isfile() and file.name.startswith(f"{kind}/")
                }
                for kind in sizes
            }

    # Pin the first freeze inside a segment with no persistent tuple references.
    # Catalog modifications precede that segment and the VACUUMs run after it.
    primary.safe_psql(f"SELECT test_consume_xids({per_clog})")
    with primary.cursor() as pin:
        pin.execute("BEGIN")
        pinned = int(query_scalar(pin, "SELECT pg_current_xact_id()"))
        primary.safe_psql(f"SELECT test_consume_xids({per_clog})")
        oldest = freeze(primary)
        assert oldest // per_clog == pinned // per_clog
        pin.execute("COMMIT")
    current = int(primary.safe_psql_scalar("SELECT pg_current_xact_id()"))
    assert current // per_clog > oldest // per_clog
    primary.safe_psql("CHECKPOINT")
    before = remote_segments(primary, "before_freeze")
    primary.stop_and_destroy(mode="fast")

    restored = env.endpoints.create_start("main", config_lines=config)
    for kind, size in sizes.items():
        local = {int(p.name, 16) for p in (restored.pg_data_dir_path() / kind).iterdir()}
        assert oldest // size in before[kind]
        assert current // size in local
        assert min(local) >= current // size, (kind, local)

    cutoff = freeze(restored)
    assert cutoff // per_clog == current // per_clog
    after = remote_segments(restored, "after_freeze")
    for kind, size in sizes.items():
        assert oldest // size not in after[kind]
        assert current // size in after[kind]
        assert min(after[kind]) >= current // size, (kind, after[kind])
    restored.safe_psql("ALTER DATABASE template0 ALLOW_CONNECTIONS false")
