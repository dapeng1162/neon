# Visibility at an immutable Static Compute cut

Use the isolated PG17.5 release build with testing, pageinspect and the
[phase four dependencies](../README.md#ltap-phase-four). Keep the standard
PG prefix selected for the [visibility test](test_ltap_mvcc.py). Run the
[epoch crossing](ltap-wrap.md) separately with its disposable test module.
From the repository root with the Python wheels in `$work/python`, run

```sh
PYTHONPATH="$work/python" ./scripts/ltap_phase4.py --suite physical
./scripts/ltap_wrap.sh "$work/wrap"
PYTHONPATH="$work/python" POSTGRES_DISTRIB_DIR="$work/wrap" \
  ./scripts/ltap_phase3.py --suite wrap
```

Both tests disable lazy SLRU download in their private tenant. Each comparison
opens a fresh Static Compute and verifies the exact recovery target in a
read-only repeatable-read transaction. The [probe](../fixtures/ltap_mvcc.py)
reads normal heap line pointers before the native scan. It recognizes frozen
and invalid insertions, ignores invalid or lock-only xmax and asks PG for
the unique updater among MultiXact members. For recent XIDs in the fixture's
known half-epoch window it reads two status bits directly from `pg_xact`.
Only a committed transaction takes effect at this recovered point.
An absent byte, ambiguous epoch or unresolved subcommit fails the probe.

The tuple selector has no active-transaction list. It uses PG for catalog
lookup, raw page access, MultiXact membership, attribute splitting and TOAST
retrieval. Compare its selected physical CTIDs and values with PG and the
business rows with the manually derived multiset. The logs include the cut,
next XID, status map and tuple flags. The physical case covers overlapping
writers, savepoint release and rollback, prepared commit and abort, HOT,
row locks, freezing and external text. A primary rename and replacement
after pinning must leave the old relation and TOAST identities and data
available at the original cut. The wrap case checks the same selector at
each of the three publication cuts.

These trusted same-host tests require superuser file access, synthetic data
and retained history. They establish no rule for live PG snapshots, read-own-
writes, arbitrary XID reuse or standalone storage readers. Stop the endpoints
before discarding the private tenant, test output and wrap prefix.
