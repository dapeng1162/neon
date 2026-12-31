## Neon test runner

This directory contains integration tests.

Prerequisites:
- Correctly configured Python, see [`/docs/sourcetree.md`](/docs/sourcetree.md#using-python)
- Neon and Postgres binaries
    - See the root [README.md](/README.md) for build directions
      To run tests you need to add `--features testing` to Rust code build commands.
      For convenience, repository cargo config contains `build_testing` alias, that serves as a subcommand, adding the required feature flags.
      Usage example: `cargo build_testing --release` is equivalent to `cargo build --features testing --release`
    - Tests can be run from the git tree; or see the environment variables
      below to run from other directories.
- The neon git repo, including the postgres submodule
  (for some tests, e.g. `pg_regress`)

### LTAP baseline

Use a clean checkout as a non-root user, with the
[build prerequisites](../README.md#running-a-local-development-environment)
and Python environment described above. From the repository root run

```bash
git submodule update --init --recursive
./scripts/pysync
BUILD_TYPE=release make -s -j8 CARGO_BUILD_FLAGS="--locked --features testing" \
    postgres-headers-install walproposer-lib
cargo build --release --locked --features testing -p control_plane -p compute_tools \
    -p pageserver -p safekeeper -p storage_broker -p storage_controller
./scripts/ltap_baseline.py
```

The [LTAP baseline](../docs/ltap.md) uses the pinned PG17 build. The
`walproposer-lib` target also builds PG17 and the Neon extensions.
Neon needs the PG14–16 headers for Rust bindings. A full release build
with `testing` also works. Point `NEON_BIN` and
`POSTGRES_DISTRIB_DIR` at the matching release binaries and installation
root if they live outside the checkout. Each invocation creates a new
directory under `TEST_OUTPUT` (default `test_output`). The runner checks
the collected and executed PG17 cases and rejects skipped tests.
Keep other workloads off the host during
[performance measurements](performance/README.md#ltap-baseline).

### LTAP prototypes

Start with the [baseline build](#ltap-baseline) and a disposable local
test host. The two optional suites are independent. For the
[replica suite](regress/ltap-rc.md) use Linux x86-64 or AArch64 with
glibc, PGXS, a C++17 compiler, liblz4 development headers, GNU make,
patch and curl. Build in a new directory with no spaces in its path.

```bash
work=$(mktemp -d)
./scripts/ltap_pg_duckdb.sh "$work/pg_install"
POSTGRES_DISTRIB_DIR="$work/pg_install" ./scripts/ltap_prototypes.py --suite rc
```

The installer copies the standard PG17 installation and checks the
three upstream archive digests. Set `LTAP_JOBS` to limit parallelism
(default 4). For offline builds set `LTAP_ARCHIVES` to a directory with
`pg_duckdb-1.2.3.tar.gz`, `duckdb-2.0.1.tar.gz` and the platform's
`duckdb-shared-libs-linux-{arm64,amd64}.tar.gz` from the URLs in the
[installer](../scripts/ltap_pg_duckdb.sh). Keep this prefix in place
until testing finishes. The plugin links to its private library.

For [open tables](regress/ltap-open-table.md), use Python 3.11 with the
standard Poetry dependencies and an isolated directory for the additional
[wheel set](../scripts/ltap-requirements.txt). A private PG build is
unnecessary for this suite.

```bash
extra=$(mktemp -d)
poetry run python -m pip install --only-binary=:all: --no-deps \
  --target "$extra" -r scripts/ltap-requirements.txt
PYTHONPATH="$extra" ./scripts/ltap_prototypes.py --suite open
```

With both directories prepared, the combined CI entry is

```bash
PYTHONPATH="$extra" POSTGRES_DISTRIB_DIR="$work/pg_install" ./scripts/ltap_prototypes.py
```

Each suite enforces exact collection and completion without retries on
release PG17. Output goes into a new directory under `TEST_OUTPUT`.
Run the [serial performance comparison](performance/README.md#ltap-replica-comparison)
separately with the private `POSTGRES_DISTRIB_DIR`. After testing,
discard the two temporary directories. No changes to the default
installation, existing tenants or Poetry environment are required.

### LTAP phase three

Use a new private prefix on the [baseline build](#ltap-baseline).
Keep the standard PG distribution selected for incremental publication.
The guarded extension and the [previous prototype](#ltap-prototypes) have
different routing policies and require separate installations. Run in a
disposable environment without cloud credentials.

```bash
work=$(mktemp -d)
./scripts/ltap_pg_duckdb.sh "$work/guard" --guard
poetry run python -m pip install --only-binary=:all: --no-deps \
  --target "$work/python" -r scripts/ltap-requirements.txt
PYTHONPATH="$work/python" ./scripts/ltap_phase3.py --guard-prefix "$work/guard"
PYTHONPATH="$work/python" ./scripts/ltap_phase3.py --suite boundary
PYTHONPATH="$work/python" ./scripts/ltap_publish_mix.py --smoke
POSTGRES_DISTRIB_DIR="$work/guard" ./scripts/ltap_engine_mix.py --smoke
./scripts/ltap_pg_duckdb.sh "$work/replica" --replica
POSTGRES_DISTRIB_DIR="$work/replica" ./scripts/ltap_phase3.py --suite deferred
POSTGRES_DISTRIB_DIR="$work/replica" ./scripts/ltap_phase3.py --suite shared --guard-prefix "$work/guard"
POSTGRES_DISTRIB_DIR="$work/replica" ./scripts/ltap_engine_mix.py --deferred --smoke
POSTGRES_DISTRIB_DIR="$work/replica" ./scripts/ltap_engine_mix.py --deferred --steady --smoke
./scripts/ltap_wrap.sh "$work/wrap"
PYTHONPATH="$work/python" POSTGRES_DISTRIB_DIR="$work/wrap" \
  ./scripts/ltap_phase3.py --suite wrap
./scripts/ltap_object_store.sh "$work/storage"
PYTHONPATH="$work/python" LTAP_WEED="$work/storage/weed" \
  ./scripts/ltap_phase3.py --suite restart
```

Use `--suite guard --guard-prefix "$work/guard"` for guarded SQL alone or
`--suite incremental` with the wheel directory on `PYTHONPATH` for the
[physical publisher](regress/ltap-incremental.md) and [external reader](regress/ltap-iceberg.md).
Each invocation checks the collected names and final JUnit outcomes in a
fresh output directory. The dedicated CI step uses both suites, including
a mixed guarded report and a serial comparison of publication costs.
Run the [boundary workload](regress/ltap-boundary.md),
[epoch crossing](regress/ltap-wrap.md) and
[service restarts](regress/ltap-restart.md) separately as shown above.
The [shared cache tests](regress/ltap-shared.md) need both the deferred
replica and the guard installation. Separate drivers cover
[retained versions](performance/README.md#retained-versions-and-page-reuse),
[cross-session timing](performance/ltap-shared.md) and
[publication under load](performance/ltap-coexist.md).
These suites require different installations. The dedicated job
also runs one incremental batch during the TP workload and a small
[scan and column cache experiment](performance/README.md#ltap-scan-ablation)
and the [online report ablation](performance/README.md#ltap-online-report-ablation)
with negative replay checks. See
the [performance protocol](performance/README.md#ltap-phase-three) for
campaigns outside the functional gate. Stop the isolated endpoints before
removing the private prefix.

### LTAP phase four

Follow the [baseline](#ltap-baseline) and [prototype](#ltap-prototypes)
prerequisites. Use Linux, PG17.5, Python 3.11 and an unprivileged account
on an isolated host without cloud credentials. Ensure that local HTTP
connections, including 0.0.0.0, bypass proxies. In a container use an
init process to reap orphaned service processes. Use a new directory for
each installation and retain all test artifacts until replay finishes.

```sh
work=$(mktemp -d)
export NEON_BIN="$PWD/target/release"
export POSTGRES_DISTRIB_DIR="$PWD/pg_install"
poetry run python -m pip install --only-binary=:all: --no-deps \
  --target "$work/python" -r scripts/ltap-requirements.txt
PYTHONPATH="$work/python" ./scripts/ltap_phase4.py --suite scale
PYTHONPATH="$work/python" ./scripts/ltap_phase4.py --suite physical
./scripts/ltap_object_store.sh "$work/storage"
LTAP_WEED="$work/storage/weed" PYTHONPATH="$work/python" ./scripts/ltap_phase4.py --suite service
./scripts/ltap_pg_duckdb.sh "$work/replica" --replica
export POSTGRES_DISTRIB_DIR="$work/replica"
./scripts/ltap_phase4.py --suite replica
```

The [driver](../scripts/ltap_phase4.py) checks 18 physical, five service, four scale and three replica cases
by exact PG17 collection and JUnit results. See the [replica faults](regress/ltap-replica-faults.md)
and [expanded tables](regress/ltap-scale.md) guides. The
[physical case](regress/test_ltap_candidate.py) requires the testing
build's `ltap_wal`. It checks a real 1024-row Parquet group and its tail,
a staged failure, retry against the original catalog, rejection of a
stale parent, a primary restart after upload and rebuild on a new UUID.
Keep both generations until readers drain. Each of three source changes
is timed until an independent DuckDB read matches the snapshot ID,
the expected rows and the static PG oracle. Inspect `visibility.json`
even after a failure. See the [operating boundaries](../docs/ltap.md#phase-four-qualification).

The physical suite also runs the [two-shard read barrier](regress/test_ltap_cut.py),
[five two-table reads](regress/ltap-fusion.md) and the
[Static visibility comparison](regress/ltap-mvcc.md). Run its separate
epoch-crossing control with the [wrap prefix](regress/ltap-wrap.md).
The [consistency matrix](../docs/features/ltap-consistency/VERIFICATION.md)
lists the mandatory results.

The [resident service](regress/ltap-service.md) requires a matching testing
scanner, PG17 server headers, cc and an executable temporary directory.
The explicit service suite includes one-stream WAL comparison, fencing and
GC, converter takeover in a separate process, writable Neon import and
[replica SQL](regress/ltap-statement.md).
Select it separately from the original all suite. The [two-host witness](regress/ltap-service.md#two-host-gate),
[converter migration](regress/ltap-service.md#converter-migration)
and timing gates require dedicated environments.

Ten physical cases cover [batch reads and source sessions](regress/ltap-direct.md),
[heap recovery and summaries](regress/ltap-codec.md),
[historical CLOG reads and TP checks](regress/test_ltap_tp_history.py) and the
[shared catalog and readers](regress/ltap-catalog.md). Run the
separate [TP control](performance/test_ltap_storage.py) in isolation
with the standard PG prefix and the same optional Python dependencies.

```sh
POSTGRES_DISTRIB_DIR="$PWD/pg_install" PYTHONPATH="$work/python" \
  ./scripts/ltap_phase4.py --suite storage-tp
```

Keep `storage-tp.json` under the test output directory. The
[protocol and results](../docs/features/ltap-storage/VERIFICATION.md)
define the comparison and its limits.

For the full performance gates, use separate checkouts of `b3df668` and
`d515443` with their pinned submodules. Run the release testing build
commands from [the baseline](#ltap-baseline) in each checkout, using
the same compiler and flags. Keep the candidate drivers in the current
checkout. Set `fixed` and `NEON_BIN` to the absolute `target/release`
directories of the first and second checkout respectively. Use the
second checkout's `ltap_wal` and a single private PG17 replica prefix
for the entire comparison. Run the [SQL benefit](performance/ltap-shared.md#phase-four-benefit-check)
and [joint](performance/ltap-coexist.md#phase-four-joint-stream) campaigns
serially on an idle host. The PG17 x64 release CI step runs the functional
cases and both smoke profiles with negative replay. Only full campaigns
exercise the dual-baseline performance gates.

### Test Organization

Regression tests are in the 'regress' directory. They can be run in
parallel to minimize total runtime. Most regression test sets up their
environment with its own pageservers and safekeepers.

'pg_clients' contains tests for connecting with various client
libraries. Each client test uses a Dockerfile that pulls an image that
contains the client, and connects to PostgreSQL with it. The client
tests can be run against an existing PostgreSQL or Neon installation.

'performance' contains performance regression tests. Each test
exercises a particular scenario or workload, and outputs
measurements. They should be run serially, to avoid the tests
interfering with the performance of each other. Some performance tests
set up their own Neon environment, while others can be run against an
existing PostgreSQL or Neon environment.

### Running the tests

There is a wrapper script to invoke pytest: `./scripts/pytest`.
It accepts all the arguments that are accepted by pytest.
Depending on your installation options pytest might be invoked directly.

Test state (postgres data, pageserver state, and log files) will
be stored under a directory `test_output`.

You can run all the tests with:

`./scripts/pytest`

If you want to run all the tests in a particular file:

`./scripts/pytest test_pgbench.py`

If you want to run all tests that have the string "bench" in their names:

`./scripts/pytest -k bench`

To run tests in parellel we utilize `pytest-xdist` plugin. By default everything runs single threaded. Number of workers can be specified with `-n` argument:

`./scripts/pytest -n4`

By default performance tests are excluded. To run them explicitly pass performance tests selection to the script:

`./scripts/pytest test_runner/performance`

Useful environment variables:

`NEON_BIN`: The directory where neon binaries can be found.
`COMPATIBILITY_NEON_BIN`: The directory where the previous version of Neon binaries can be found
`POSTGRES_DISTRIB_DIR`: The directory where postgres distribution can be found.
Since pageserver supports several postgres versions, `POSTGRES_DISTRIB_DIR` must contain
a subdirectory for each version with naming convention `v{PG_VERSION}/`.
Inside that dir, a `bin/postgres` binary should be present.
`COMPATIBILITY_POSTGRES_DISTRIB_DIR`: The directory where the prevoius version of postgres distribution can be found.
`DEFAULT_PG_VERSION`: The version of Postgres to use,
This is used to construct full path to the postgres binaries.
Format is 2-digit major version nubmer, i.e. `DEFAULT_PG_VERSION=17`
`TEST_OUTPUT`: Set the directory where test state and test output files
should go.
`RUST_LOG`: logging configuration to pass into Neon CLI

Useful parameters and commands:

`--preserve-database-files` to preserve pageserver (layer) and safekeer (segment) timeline files on disk
after running a test suite. Such files might be large, so removed by default; but might be useful for debugging or creation of svg images with layer file contents. If `NeonEnvBuilder#preserve_database_files` set to `True` for a particular test, the whole `repo` directory will be attached to Allure report (thus uploaded to S3) as `everything.tar.zst` for this test.

Let stdout, stderr and `INFO` log messages go to the terminal instead of capturing them:
`./scripts/pytest -s --log-cli-level=INFO ...`
(Note many tests capture subprocess outputs separately, so this may not
show much.)

Exit after the first test failure:
`./scripts/pytest -x ...`
(there are many more pytest options; run `pytest -h` to see them.)

#### Running Python tests against real S3 or S3-compatible services

Neon's `libs/remote_storage` supports multiple implementations of remote storage.
At the time of writing, that is
```rust
pub enum RemoteStorageKind {
    /// Storage based on local file system.
    /// Specify a root folder to place all stored files into.
    LocalFs(Utf8PathBuf),
    /// AWS S3 based storage, storing all files in the S3 bucket
    /// specified by the config
    AwsS3(S3Config),
    /// Azure Blob based storage, storing all files in the container
    /// specified by the config
    AzureContainer(AzureConfig),
}
```

The test suite has a Python enum with equal name but different meaning:

```python
@enum.unique
class RemoteStorageKind(StrEnum):
    LOCAL_FS = "local_fs"
    MOCK_S3 = "mock_s3"
    REAL_S3 = "real_s3"
```

* `LOCAL_FS` => `LocalFs`
* `MOCK_S3`: starts [`moto`](https://github.com/getmoto/moto)'s S3 implementation, then configures Pageserver with `AwsS3`
* `REAL_S3` => configure `AwsS3` as detailed below

When a test in the test suite needs an `AwsS3`, it is supposed to call `remote_storage.s3_storage()`.
That function checks env var `ENABLE_REAL_S3_REMOTE_STORAGE`:
* If it is not set, use `MOCK_S3`
* If it is set, use `REAL_S3`.

For `REAL_S3`, the test suite creates the dict/toml representation of the `RemoteStorageKind::AwsS3` based on env vars:

```rust
pub struct S3Config {
    // test suite env var: REMOTE_STORAGE_S3_BUCKET
    pub bucket_name: String,
    // test suite env var: REMOTE_STORAGE_S3_REGION
    pub bucket_region: String,
    // test suite determines this
    pub prefix_in_bucket: Option<String>,
    // no env var exists; test suite sets it for MOCK_S3, because that's how moto works
    pub endpoint: Option<String>,
    ...
}
```

*Credentials* are not part of the config, but discovered by the AWS SDK.
See the `libs/remote_storage` Rust code.
We're documenting two mechanism here:

The test suite supports two mechanisms (`remote_storage.py`):

**Credential mechanism 1**: env vars `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`.
Populate the env vars with AWS access keys that you created in IAM.
Our CI uses this mechanism.
However, it is _not_ recommended for interactive use by developers ([learn more](https://docs.aws.amazon.com/sdkref/latest/guide/access-users.html#credentials-long-term)).
Instead, use profiles (next section).

**Credential mechanism 2**: env var `AWS_PROFILE`.
This uses the AWS SDK's (and CLI's) profile mechanism.
Learn more about it [in the official docs](https://docs.aws.amazon.com/sdkref/latest/guide/file-format.html).
After configuring a profile (e.g. via the aws CLI), set the env var to its name.

In conclusion, the full command line is:

```bash
# with long-term AWS access keys
ENABLE_REAL_S3_REMOTE_STORAGE=true \
REMOTE_STORAGE_S3_BUCKET=mybucket \
REMOTE_STORAGE_S3_REGION=eu-central-1 \
AWS_ACCESS_KEY_ID=... \
AWS_SECRET_ACCESS_KEY=... \
./scripts/pytest
```
<!-- Don't forget to update the Minio example when changing these -->
```bash
# with AWS PROFILE
ENABLE_REAL_S3_REMOTE_STORAGE=true \
REMOTE_STORAGE_S3_BUCKET=mybucket \
REMOTE_STORAGE_S3_REGION=eu-central-1 \
AWS_PROFILE=... \
./scripts/pytest
```

If you're using SSO, make sure to `aws sso login --profile $AWS_PROFILE` first.

##### Minio

If you want to run test without the cloud setup, we recommend [minio](https://min.io/docs/minio/linux/index.html).

```bash
# Start in Terminal 1
mkdir /tmp/minio_data
minio server /tmp/minio_data --console-address 127.0.0.1:9001 --address 127.0.0.1:9000
```

In another terminal, create an `aws` CLI profile for it:

```ini
# append to ~/.aws/config
[profile local-minio]
services = local-minio-services
[services local-minio-services]
s3 =
  endpoint_url=http://127.0.0.1:9000/
```


Now configure the credentials (this is going to write `~/.aws/credentials` for you).
It's an interactive prompt.

```bash
# Terminal 2
$ aws --profile local-minio configure
AWS Access Key ID [None]: minioadmin
AWS Secret Access Key [None]: minioadmin
Default region name [None]:
Default output format [None]:
```

Now create a bucket `testbucket` using the CLI.

```bash
# (don't forget to have AWS_PROFILE env var set; or use --profile)
aws --profile local-minio s3 mb s3://mybucket
```

(If it doesn't work, make sure you update your AWS CLI to a recent version.
 The [service-specific endpoint feature](https://docs.aws.amazon.com/sdkref/latest/guide/feature-ss-endpoints.html)
 that we're using is quite new.)

```bash
# with AWS PROFILE
ENABLE_REAL_S3_REMOTE_STORAGE=true \
REMOTE_STORAGE_S3_BUCKET=mybucket \
REMOTE_STORAGE_S3_REGION=doesntmatterforminio \
AWS_PROFILE=local-minio \
./scripts/pytest
```

NB: you can avoid the `--profile` by setting the `AWS_PROFILE` variable.
Just like the AWS SDKs, the `aws` CLI is sensible to it.

#### Running Rust tests against real S3 or S3-compatible services

We have some Rust tests that only run against real S3, e.g., [here](https://github.com/neondatabase/neon/blob/c18d3340b5e3c978a81c3db8b6f1e83cd9087e8a/libs/remote_storage/tests/test_real_s3.rs#L392-L397).

They use the same env vars as the Python test suite (see previous section)
but interpret them on their own.
However, at this time, the interpretation is identical.

So, above instructions apply to the Rust test as well.

### Writing a test

Every test needs a Neon Environment, or NeonEnv to operate in. A Neon Environment
is like a little cloud-in-a-box, and consists of a Pageserver, 0-N Safekeepers, and
compute Postgres nodes. The connections between them can be configured to use JWT
authentication tokens, and some other configuration options can be tweaked too.

The easiest way to get access to a Neon Environment is by using the `neon_simple_env`
fixture. For convenience, there is a branch called `main` in environments created with
'neon_simple_env', ready to be used in the test.

For more complicated cases, you can build a custom Neon Environment, with the `neon_env`
fixture:

```python
def test_foobar(neon_env_builder: NeonEnvBuilder):
    # Prescribe the environment.
    # We want to have 3 safekeeper nodes, and use JWT authentication in the
    # connections to the page server
    neon_env_builder.num_safekeepers = 3
    neon_env_builder.set_pageserver_auth(True)

    # Now create the environment. This initializes the repository, and starts
    # up the page server and the safekeepers
    env = neon_env_builder.init_start()

    # Run the test
    ...
```

The env includes a default tenant and timeline. Therefore, you do not need to create your own
tenant/timeline for testing.

```python
def test_foobar2(neon_env_builder: NeonEnvBuilder):
    env = neon_env_builder.init_start() # Start the environment
    with env.endpoints.create_start("main") as endpoint:
        # Start the compute endpoint
    client = env.pageserver.http_client() # Get the pageserver client

    tenant_id = env.initial_tenant
    timeline_id = env.initial_timeline
    client.timeline_detail(tenant_id=tenant_id, timeline_id=timeline_id)
```

All the test which rely on NeonEnvBuilder, can check the various version combinations of the components.
To do this yuo may want to add the parametrize decorator with the function fixtures.utils.allpairs_versions()
E.g.

```python
@pytest.mark.parametrize(**fixtures.utils.allpairs_versions())
def test_something(
...
```

For more information about pytest fixtures, see https://docs.pytest.org/en/stable/fixture.html

At the end of a test, all the nodes in the environment are automatically stopped, so you
don't need to worry about cleaning up. Logs and test data are preserved for the analysis,
in a directory under `../test_output/<testname>`

### Before submitting a patch
Ensure that you pass all [obligatory checks](/docs/sourcetree.md#obligatory-checks).

Also consider:

* Writing a couple of docstrings to clarify the reasoning behind a new test.
* Adding more type hints to your code to avoid `Any`, especially:
  * For fixture parameters, they are not automatically deduced.
  * For function arguments and return values.
