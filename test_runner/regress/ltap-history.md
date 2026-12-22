# PG17 publication across history loss and branch changes

Use the [phase three setup](../README.md#ltap-phase-three) with fresh
test tenants, the PG17.5 testing build, the matching WAL reader and the
loopback Iceberg dependencies. Run the [history tests](test_ltap_history.py)
from the repository root.

```sh
PYTHONPATH="$work/python" ./scripts/ltap_phase3.py --suite incremental
```

The [single-shard publisher](ltap-incremental.md) accepts a keyword
`branch` for registration, advance and full reference reads. It defaults
to `main`. Supply the same local branch for all three operations. The
coordinator reads the actual tenant mapping from the private neon_local
configuration. The registration keeps the original format-1 identity,
including the timeline ID. A changed or ambiguous mapping must fail before
an unchanged cut could return success. The Static Compute verifies the
identity at the cut. After upload, the publisher renews its lease on the
registered timeline and rechecks the mapping and source history before CAS.
The test swaps two live branches in its isolated local configuration and
restores it even on failure. This tests detection at these boundaries.
The local mapping and catalog lack a shared atomic update protocol.

The history test stages an update under a five-second lease. It observes
the uploaded cut, advances the primary and checkpoints the Pageserver.
After lease expiry, forced GC must move the applied cutoff beyond the
normalized cut. The Pageserver must reject the lease request for that
specific LSN. Each advance also checks that the stored parent remains
within the applied history window, including on retry with a newer target.

Stop the affected writer on either failure. Keep the previous snapshot
and files available for stale reads. Register the current source and
publish to a new destination UUID. Check the full PG rows and a fresh
DuckDB read of the matching Iceberg snapshot before switching readers.
Both cases also test the next incremental write to the new table. Discard
only the private test data when the checks finish.
