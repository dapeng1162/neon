# Cross-session Arrow cache measurements

The [C3 verification matrix](../../docs/features/ltap-arrow-duckdb/VERIFICATION.md#c3-replica-cache)
defines the controls and gates. Use the [phase three setup](../README.md#ltap-phase-three)
on a quiet Linux host. The [driver](../../scripts/ltap_shared.py)
expects `NEON_BIN` to select stage services built in release mode with
testing features. Set `fixed` to the project reference bin directory.
Use the same PG17.5 deferred replica prefix with shared-cache support
in every arm, including both native controls.

```sh
./scripts/ltap_pg_duckdb.sh "$work/replica" --replica
export POSTGRES_DISTRIB_DIR="$work/replica"
out=$(mktemp -d)
TEST_OUTPUT="$out" ./scripts/ltap_shared.py --smoke
poetry run python scripts/test_ltap_shared_replay.py "$out"/shared-*
out=$(mktemp -d)
TEST_OUTPUT="$out" ./scripts/ltap_shared.py --fixed-bin "$fixed"
./scripts/ltap_shared.py --replay "$out"/shared-*
```

CI runs B, P and S once and replays the smoke result with altered
samples. Pass `--smoke --replay` to verify the original smoke archive.
The full run rotates ABPS over four serial blocks. Each cell uses a
new tenant and read replica with two execution slots. A and B execute
native SQL in the deferred provider's default guard mode. P and S run
`duck_delta`. Only S allocates eight shared groups. Start all servers
with the shared group count at zero to disable the experiment.

The [timing case](test_ltap_shared.py) records elapsed time from
statement submission through fetching the ordered rows. It runs
the first report, disconnects the builder, verifies its exit and
measures the same role's first independent statement, three repeats
and one statement after replay of a committed change. The native
reference switch stays off. Plan inspection, process mapping checks,
page statistics, result validation and replay waits are outside each
measurement. Replay checks that each engine initialization fits within
the measured statement and both cumulative heap counters advance
monotonically across backend changes. The independent S read must preserve the generation
chain and touch no fact heap blocks. P must rebuild. Both paths must
refresh one group on change. The named reservation covers the shared
payload and metadata. It excludes active query buffers, PG results
and DuckDB execution memory.

Archive the entire `shared-*` directory with its manifest, collected
nodes, JUnit results, per-cell `shared.json` and `summary.json`. The warm
metric takes the median of the three repeats in each cell. Each of
the four latency metrics uses four-block medians and reports its
range. The twelve comparisons check S against A, B and P separately.
Any regression over 20% returns a nonzero exit status after writing
the summary. Keep failed runs. Use the independent functional suite
`./scripts/ltap_phase3.py --suite shared --guard-prefix "$work/guard"` to check snapshot semantics,
permissions and recovery.

## Phase four benefit check

Use the same workload and installation. Build A at `b3df668` and B at
`d515443` as described in the [phase four setup](../README.md#ltap-phase-four).
Version 2 records the new profile in the manifest and each cell.
The full run keeps the twelve S comparisons and adds the eight P
comparisons against A and B. It also fails unless both P and S have
strictly lower warm medians than **each** native control. Run separately
from the [joint stream](ltap-coexist.md#phase-four-joint-stream).

```sh
out=$(mktemp -d)
TEST_OUTPUT="$out" ./scripts/ltap_shared.py --phase4 --smoke
poetry run python scripts/test_ltap_shared_replay.py --phase4 "$out"/shared-*
out=$(mktemp -d)
TEST_OUTPUT="$out" ./scripts/ltap_shared.py --phase4 --fixed-bin "$fixed"
./scripts/ltap_shared.py --phase4 --replay "$out"/shared-*
```
