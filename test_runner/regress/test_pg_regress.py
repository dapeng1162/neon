#
# This file runs pg_regress-based tests.
#
from __future__ import annotations

import os
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, cast

import pytest
from fixtures.log_helper import log
from fixtures.neon_fixtures import (
    Endpoint,
    NeonEnv,
    NeonEnvBuilder,
    check_restored_datadir_content,
    tenant_get_shards,
)
from fixtures.pg_version import PgVersion
from fixtures.remote_storage import s3_storage
from fixtures.utils import skip_in_debug_build
from psycopg2.extensions import TRANSACTION_STATUS_IDLE, TRANSACTION_STATUS_INTRANS

if TYPE_CHECKING:
    from fixtures.neon_fixtures import PgBin
    from psycopg2.extensions import connection as PgConnection
    from pytest import CaptureFixture


TENANT_CONF = {
    # Scaled down thresholds so that we are exercising the pageserver beyond just writing
    # ephemeral/L0 layers, and because debug-mode code is slow to read from full sized ephemeral layer files.
    "pitr_interval": "60s",
    "checkpoint_distance": f"{8 * 1024 * 1024}",
    "compaction_target_size": f"{8 * 1024 * 1024}",
}

# # Ensure that compaction works, on a timeline containing all the diversity that postgres regression tests create.
# # There should have been compactions mid-test as well, this final check is in addition those.
# for (shard, pageserver) in tenant_get_shards(env, env.initial_tenant):
#     pageserver.http_client().timeline_checkpoint(env.initial_tenant, env.initial_timeline, force_repartition=True, force_image_layer_creation=True)


def post_checks(env: NeonEnv, test_output_dir: Path, db_name: str, endpoint: Endpoint):
    """
    After running some opaque tests that create interesting content in a timeline, run
    some generic integrity checks that the storage stack is able to reproduce the written
    data properly.
    """

    ignored_files: list[str] | None = None

    # Neon handles unlogged relations in a special manner. During a
    # basebackup, we ship the init fork as the main fork. This presents a
    # problem in that the endpoint's data directory and the basebackup will
    # have differences and will fail the eventual file comparison.
    #
    # Unlogged tables were introduced in version 9.1. ALTER TABLE grew
    # support for setting the persistence of a table in 9.5. The reason that
    # this doesn't affect versions < 15 (but probably would between 9.1 and
    # 9.5) is that all the regression tests that deal with unlogged tables
    # up until that point dropped the unlogged tables or set them to logged
    # at some point during the test.
    #
    # In version 15, Postgres grew support for unlogged sequences, and with
    # that came a few more regression tests. These tests did not all drop
    # the unlogged tables/sequences prior to finishing.
    #
    # But unlogged sequences came with a bug in that, sequences didn't
    # inherit the persistence of their "parent" tables if they had one. This
    # was fixed and backported to 15, thus exacerbating our problem a bit.
    #
    # So what we can do is just ignore file differences between the data
    # directory and basebackup for unlogged relations.
    results = cast(
        "list[tuple[str, str]]",
        endpoint.safe_psql(
            """
        SELECT
            relkind,
            pg_relation_filepath(
                pg_filenode_relation(reltablespace, relfilenode)
            ) AS unlogged_relation_paths
        FROM pg_class
        WHERE relpersistence = 'u'
        """,
            dbname=db_name,
        ),
    )

    unlogged_relation_files: list[str] = []
    for r in results:
        unlogged_relation_files.append(r[1])
        # This is related to the following Postgres commit:
        #
        # commit ccadf73163ca88bdaa74b8223d4dde05d17f550b
        # Author: Heikki Linnakangas <heikki.linnakangas@iki.fi>
        # Date:   2023-08-23 09:21:31 -0500
        #
        # Use the buffer cache when initializing an unlogged index.
        #
        # This patch was backpatched to 16. Without it, the LSN in the
        # page header would be 0/0 in the data directory, which wouldn't
        # match the LSN generated during the basebackup, thus creating
        # a difference.
        if env.pg_version <= PgVersion.V15 and r[0] == "i":
            unlogged_relation_files.append(f"{r[1]}_init")

    ignored_files = unlogged_relation_files

    check_restored_datadir_content(test_output_dir, env, endpoint, ignored_files=ignored_files)

    # Ensure that compaction/GC works, on a timeline containing all the diversity that postgres regression tests create.
    # There should have been compactions mid-test as well, this final check is in addition those.
    for shard, pageserver in tenant_get_shards(env, env.initial_tenant):
        pageserver.http_client().timeline_checkpoint(
            shard, env.initial_timeline, force_repartition=True, force_image_layer_creation=True
        )

        pageserver.http_client().timeline_gc(shard, env.initial_timeline, None)


def patch_tenant_conf(tenant_conf: dict[str, Any], reldir_type: str) -> dict[str, Any]:
    tenant_conf = tenant_conf.copy()
    if reldir_type == "v2":
        tenant_conf["rel_size_v2_enabled"] = "true"
    else:
        tenant_conf["rel_size_v2_enabled"] = "false"
    return tenant_conf


def _pg_regress_command(
    base_dir: Path,
    pg_distrib_dir: Path,
    pg_version: PgVersion,
    suite: Literal["regress", "isolation", "sql_regress"],
) -> list[str]:
    # postgres.mk mirrors the optional build profile under pg_install and
    # build. An explicit override already names the final build directory.
    if override := os.environ.get("POSTGRES_BUILD_DIR"):
        build_root = Path(override).resolve()
    elif pg_distrib_dir.name in ("csn", "baseline"):
        build_root = pg_distrib_dir.parent.parent / "build" / pg_distrib_dir.name
    else:
        build_root = pg_distrib_dir.parent / "build"

    version = pg_version.v_prefixed
    test_dir = Path("src/test") / ("isolation" if suite == "isolation" else "regress")
    build_path = build_root / version / test_dir
    if suite == "sql_regress":
        input_dir = base_dir / "test_runner/sql_regress"
    else:
        source = base_dir / "vendor" / f"postgres-{version}"
        if pg_version == PgVersion.V17:
            prepared = build_root / "postgres-src" / version
            # Standard CI artifacts may contain just the compiled drivers.
            # CSN tests require the patched schedules and expected output.
            if prepared.is_dir():
                source = prepared
            elif pg_distrib_dir.name == "csn" or build_root.name == "csn":
                raise FileNotFoundError(f"Missing prepared PostgreSQL sources: {prepared}")
        input_dir = source / test_dir

    driver = "pg_isolation_regress" if suite == "isolation" else "pg_regress"
    schedule = "isolation_schedule" if suite == "isolation" else "parallel_schedule"
    return [
        str(build_path / driver),
        "--use-existing",
        f"--bindir={pg_distrib_dir / version / 'bin'}",
        f"--dlpath={build_path}",
        f"--schedule={input_dir / schedule}",
        f"--inputdir={input_dir}",
    ]


# Run the main PostgreSQL regression tests, in src/test/regress.
#
@pytest.mark.timeout(3000)  # Contains many sub-tests, is slow in debug builds
@pytest.mark.parametrize("shard_count", [None, 4])
@pytest.mark.parametrize("reldir_type", ["v1", "v2"])
def test_pg_regress(
    neon_env_builder: NeonEnvBuilder,
    test_output_dir: Path,
    pg_bin: PgBin,
    capsys: CaptureFixture[str],
    base_dir: Path,
    pg_distrib_dir: Path,
    shard_count: int | None,
    reldir_type: str,
):
    DBNAME = "regression"

    """
    :param shard_count: if None, create an unsharded tenant.  Otherwise create a tenant with this
                        many shards.
    """
    if shard_count is not None:
        neon_env_builder.num_pageservers = shard_count

    neon_env_builder.enable_pageserver_remote_storage(s3_storage())
    env = neon_env_builder.init_start(
        initial_tenant_conf=patch_tenant_conf(TENANT_CONF, reldir_type),
        initial_tenant_shard_count=shard_count,
    )

    # Connect to postgres and create a database called "regression".
    endpoint = env.endpoints.create_start(
        "main",
        config_lines=[
            # Enable the test mode, so that we don't need to patch the test cases.
            "neon.regress_test_mode = true",
        ],
    )
    endpoint.safe_psql(f"CREATE DATABASE {DBNAME}")

    # Create some local directories for pg_regress to run in.
    runpath = test_output_dir / "regress"
    (runpath / "testtablespace").mkdir(parents=True)

    command = _pg_regress_command(base_dir, pg_distrib_dir, env.pg_version, "regress")

    env_vars = {
        "PGPORT": str(endpoint.default_options["port"]),
        "PGUSER": endpoint.default_options["user"],
        "PGHOST": endpoint.default_options["host"],
    }

    # Run the command.
    # We don't capture the output. It's not too chatty, and it always
    # logs the exact same data to `regression.out` anyway.
    with capsys.disabled():
        pg_bin.run(command, env=env_vars, cwd=runpath)

    post_checks(env, test_output_dir, DBNAME, endpoint)


# Run the PostgreSQL "isolation" tests, in src/test/isolation.
#
@pytest.mark.timeout(1500)  # Contains many sub-tests, is slow in debug builds
@pytest.mark.parametrize("shard_count", [None, 4])
@pytest.mark.parametrize("reldir_type", ["v1", "v2"])
def test_isolation(
    neon_env_builder: NeonEnvBuilder,
    test_output_dir: Path,
    pg_bin: PgBin,
    capsys: CaptureFixture[str],
    base_dir: Path,
    pg_distrib_dir: Path,
    shard_count: int | None,
    reldir_type: str,
):
    DBNAME = "isolation_regression"

    if shard_count is not None:
        neon_env_builder.num_pageservers = shard_count
    neon_env_builder.enable_pageserver_remote_storage(s3_storage())
    env = neon_env_builder.init_start(
        initial_tenant_conf=patch_tenant_conf(TENANT_CONF, reldir_type),
        initial_tenant_shard_count=shard_count,
    )

    # Connect to postgres and create a database called "regression".
    # isolation tests use prepared transactions, so enable them
    endpoint = env.endpoints.create_start(
        "main",
        config_lines=[
            "max_prepared_transactions=100",
            # Enable the test mode, so that we don't need to patch the test cases.
            "neon.regress_test_mode = true",
            # Stack size should be increased for tests to pass with asan.
            "max_stack_depth = 4MB",
            # Neon extensiosn starts 2 BGW so decreasing number of parallel workers which can affect deadlock-parallel test if it hits max_worker_processes.
            "max_worker_processes = 16",
        ],
    )
    endpoint.safe_psql(f"CREATE DATABASE {DBNAME}")

    # Create some local directories for pg_isolation_regress to run in.
    runpath = test_output_dir / "regress"
    (runpath / "testtablespace").mkdir(parents=True)

    command = _pg_regress_command(base_dir, pg_distrib_dir, env.pg_version, "isolation")

    env_vars = {
        "PGPORT": str(endpoint.default_options["port"]),
        "PGUSER": endpoint.default_options["user"],
        "PGHOST": endpoint.default_options["host"],
    }

    # Run the command.
    # We don't capture the output. It's not too chatty, and it always
    # logs the exact same data to `regression.out` anyway.
    with capsys.disabled():
        pg_bin.run(command, env=env_vars, cwd=runpath)

    # This fails with a mismatch on `pg_multixact/offsets/0000`
    post_checks(env, test_output_dir, DBNAME, endpoint)


# Run extra Neon-specific pg_regress-based tests. The tests and their
# schedule file are in the sql_regress/ directory.
@pytest.mark.parametrize("shard_count", [None, 4])
@pytest.mark.parametrize("reldir_type", ["v1", "v2"])
def test_sql_regress(
    neon_env_builder: NeonEnvBuilder,
    test_output_dir: Path,
    pg_bin: PgBin,
    capsys: CaptureFixture[str],
    base_dir: Path,
    pg_distrib_dir: Path,
    shard_count: int | None,
    reldir_type: str,
):
    DBNAME = "regression"

    if shard_count is not None:
        neon_env_builder.num_pageservers = shard_count
    neon_env_builder.enable_pageserver_remote_storage(s3_storage())
    env = neon_env_builder.init_start(
        initial_tenant_conf=patch_tenant_conf(TENANT_CONF, reldir_type),
        initial_tenant_shard_count=shard_count,
    )

    # Connect to postgres and create a database called "regression".
    endpoint = env.endpoints.create_start("main")
    endpoint.safe_psql(f"CREATE DATABASE {DBNAME}")

    # Create some local directories for pg_regress to run in.
    runpath = test_output_dir / "regress"
    (runpath / "testtablespace").mkdir(parents=True)

    command = _pg_regress_command(base_dir, pg_distrib_dir, env.pg_version, "sql_regress")

    env_vars = {
        "PGPORT": str(endpoint.default_options["port"]),
        "PGUSER": endpoint.default_options["user"],
        "PGHOST": endpoint.default_options["host"],
    }

    # Run the command.
    # We don't capture the output. It's not too chatty, and it always
    # logs the exact same data to `regression.out` anyway.
    with capsys.disabled():
        pg_bin.run(command, env=env_vars, cwd=runpath)

    post_checks(env, test_output_dir, DBNAME, endpoint)


def test_max_wal_rate(neon_simple_env: NeonEnv):
    """
    Test the databricks.max_wal_mb_per_second GUC and how it affects WAL rate
    limiting.
    """
    env = neon_simple_env

    DBNAME = "regression"
    superuser_name = "databricks_superuser"

    # Connect to postgres and create a database called "regression".
    endpoint = env.endpoints.create_start(
        "main",
        config_lines=[
            # we need this option because default max_cluster_size < 0 will disable throttling completely
            "neon.max_cluster_size=10GB",
        ],
    )

    endpoint.safe_psql_many(
        [
            f"CREATE ROLE {superuser_name}",
            f"CREATE DATABASE {DBNAME}",
            "CREATE EXTENSION neon",
        ]
    )

    endpoint.safe_psql("CREATE TABLE usertable (YCSB_KEY INT, FIELD0 TEXT);", dbname=DBNAME)

    # Write ~1 MB data.
    with endpoint.cursor(dbname=DBNAME) as cur:
        for _ in range(0, 1000):
            cur.execute("INSERT INTO usertable SELECT random(), repeat('a', 1000);")

    # No backpressure
    tuples = endpoint.safe_psql("SELECT backpressure_throttling_time();")
    assert tuples[0][0] == 0, "Backpressure throttling detected"

    # 1 MB/s max_wal_rate.
    endpoint.safe_psql_many(
        [
            "ALTER SYSTEM SET databricks.max_wal_mb_per_second = 1;",
            "SELECT pg_reload_conf();",
        ]
    )

    # Write 10 MB data.
    with endpoint.cursor(dbname=DBNAME) as cur:
        start = int(time.time())
        for _ in range(0, 10000):
            cur.execute("INSERT INTO usertable SELECT random(), repeat('a', 1000);")

    end = int(time.time())
    assert end - start >= 10, (
        "Throttling should cause the previous inserts to take greater than or equal to 10 seconds"
    )


@skip_in_debug_build("only run with release build")
@pytest.mark.parametrize("reldir_type", ["v1", "v2"])
def test_tx_abort_with_many_relations(
    neon_env_builder: NeonEnvBuilder,
    reldir_type: str,
):
    """
    This is not a pg_regress test as such, but perhaps it should be -- this test exercises postgres
    behavior when aborting a transaction with lots of relations.

    Reproducer for https://github.com/neondatabase/neon/issues/9505
    """

    env = neon_env_builder.init_start(
        initial_tenant_conf=patch_tenant_conf({}, reldir_type),
    )
    ep = env.endpoints.create_start(
        "main",
        tenant_id=env.initial_tenant,
        config_lines=[
            "shared_buffers=1000MB",
            "max_locks_per_transaction=16384",
        ],
    )

    # How many relations: this number is tuned to be long enough to take tens of seconds
    # if the rollback code path is buggy, tripping the test's timeout.
    n = 5000
    step = 2500

    # PL/pgSQL includes both ends of the loop.
    batches = [(first, min(first + step, n) - 1) for first in range(0, n, step)]

    def batch_sql(first: int, last: int, command: str) -> str:
        return f"""
            DO $$
            BEGIN
                FOR i IN {first}..{last} LOOP
                    EXECUTE format('{command}', i);
                END LOOP;
            END $$;
        """

    log.info(f"Creating {n} relations...")
    for first, last in batches:
        # Each DO commits independently.
        ep.safe_psql(
            batch_sql(first, last, "CREATE TABLE table_%s (id SERIAL PRIMARY KEY, data TEXT)")
        )

    sentinels = [i for batch in batches for i in batch]
    ep.safe_psql_many([f"INSERT INTO table_{i} (id) VALUES ({i})" for i in sentinels])
    probe = " UNION ALL ".join(f"SELECT id FROM table_{i}" for i in sentinels) + " ORDER BY id"
    expected = [(i,) for i in sentinels]
    assert ep.safe_psql(probe) == expected

    timeout = 15 if reldir_type == "v1" else 30

    def rollback_and_wait(conn: PgConnection, started: float) -> None:
        # The worker owns the connection and opens its own cursor.
        with closing(conn), conn.cursor() as cur:
            assert conn.get_transaction_status() == TRANSACTION_STATUS_INTRANS
            rollback_start = time.monotonic()
            cur.execute("ROLLBACK")
            assert conn.get_transaction_status() == TRANSACTION_STATUS_IDLE
            log.info(f"Rolled back {n} truncations in {time.monotonic() - rollback_start:.3f}s")

        # Restart to ensure pageserver ingest has caught up.
        restart_start = time.monotonic()
        ep.stop()
        ep.start()
        finished = time.monotonic()
        elapsed = finished - started
        log.info(
            f"Endpoint restarted in {finished - restart_start:.3f}s, "
            f"rollback and restart took {elapsed:.3f}s"
        )
        # A delayed caller may observe an already completed, overdue future.
        assert elapsed <= timeout, (elapsed, timeout)

    # Join the worker before fixture teardown, including after a timeout.
    with ThreadPoolExecutor(max_workers=1) as pool:
        conn = ep.connect()
        try:
            log.info(f"Truncating {n} relations...")
            with conn.cursor() as cur:
                cur.execute("BEGIN")
                for first, last in batches:
                    cur.execute(batch_sql(first, last, "TRUNCATE table_%s"))
                cur.execute(probe)
                assert cur.fetchall() == []

            # Only the rollback and restart count towards the deadline.
            log.info(f"Rolling back after truncating {n} relations...")
            started = time.monotonic()
            job = pool.submit(rollback_and_wait, conn, started)
        except BaseException:
            conn.close()
            raise
        job.result(timeout=max(0, started + timeout - time.monotonic()))

    assert ep.safe_psql(probe) == expected

    # Do the check after everything is done, because the reldirv2 transition won't happen until create table.
    if reldir_type == "v1":
        assert (
            env.pageserver.http_client().timeline_detail(env.initial_tenant, env.initial_timeline)[
                "rel_size_migration"
            ]
            == "legacy"
        )
    else:
        assert (
            env.pageserver.http_client().timeline_detail(env.initial_tenant, env.initial_timeline)[
                "rel_size_migration"
            ]
            != "legacy"
        )
