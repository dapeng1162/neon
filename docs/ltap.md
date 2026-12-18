# LTAP baseline

LTAP currently consists of a test suite for standard Neon. Run the
[baseline](../test_runner/README.md#ltap-baseline) before evaluating changes
to either analytical read path. No service, extension, data migration or
configuration change is required in an existing deployment.

## What the tests measure

Each integration case gets a new tenant on one Pageserver and one
Safekeeper. The primary, replica and test driver run locally. The fixture
uses local filesystem storage and disables fsync for the Safekeeper and
Compute. The results characterize this topology only.

* The [transactional workload](../test_runner/performance/README.md#ltap-baseline)
  runs without an analytical reader. It measures successful client
  transactions and log generation, then checks how far the Pageserver has
  processed WAL on the same timeline. This check says nothing about upload
  to remote storage or crash durability.
* The [read controls](../test_runner/regress/ltap-baseline.md) run two
  independent scans in one read-only statement on a separate Compute.
  The tests inspect endpoint identity in that statement and compare both
  results with independently derived rows. An open cursor lets replay
  advance between scans while retaining the execution snapshot.
  Avoid moving this comparison to a second connection. On the pinned
  standby an [imported snapshot](features/ltap-baseline/VERIFICATION.md#standby-snapshot-counterexample)
  exposed later commits even though the snapshot text matched.
* The visibility probe uses a PG reader as a control. A committed version
  can be complete and still be too old for an outstanding sample. Pausing
  replay makes that distinction observable. The probe and its timing
  counterexamples are reusable when an external reader becomes available.

## Qualification boundary

The [architecture proposal](rfcs/2026-12-18-ltap-baseline.md) defines the
freshness choices and the proposed online publication envelope. Accelerator
execution, primary freshness barriers, Iceberg publication, external reader
isolation and the 30-second external visibility bound remain unverified.
See the [verification record](features/ltap-baseline/VERIFICATION.md) for
the measured reference and remaining checks.
