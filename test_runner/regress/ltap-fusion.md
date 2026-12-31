# Two-table live read experiment

Use the [phase four setup](../README.md#ltap-phase-four) and run
`./scripts/ltap_phase4.py --suite physical` with its additional Python
packages on `PYTHONPATH`. The five fusion cases use disposable PG17.5
tenants, mock S3, separate test catalogs and the standard testing build
with `ltap_wal`. They require no replica engine or server patch.

[query](../fixtures/ltap_fusion.py) pins both committed Iceberg states
before issuing a synchronous logical WAL message on the registered
primary. The following flush position bounds the read from below.
The [physical publisher's](ltap-incremental.md) complete record and
source checks then select one cut X. Both baseline positions M must be
earlier than X. Preserve all objects, registration data and WAL until
the query returns.

The reader uses one read-only Static transaction at X. It includes
pending pages even on commit-only and abort-only intervals, excludes
each affected group from the pinned files and reads the entire range
from PG. The test also executes the range under EXPLAIN ANALYZE to
verify its plan. Files from other groups contribute their Parquet rows
directly. Duplicate rows retain their multiplicity. The log records M,
flush, X, modified and candidate blocks, replaced groups, retained
files and plans. A separate Static endpoint checks the complete result
against PG and the expected rows after the reader exits.

The two keyless test heaps are specifically named `public.account_a`
and `public.account_b` and have non-null integer `id` and text `value`
columns with no indexes. These registrations include the name in the
source string. Existing `public.items` registrations keep their original
encoding and primary key requirement. Ordinary Iceberg clients still see
only published data.

## Failure handling

The lag test enables Safekeeper fsync and pauses Pageserver ingestion
before committing a transfer written after both publications. It checks
that ingestion is still behind the acknowledged commit and requires
the reader to time out at its ten-second cut barrier. After ingestion
resumes the retry reads both modified groups. While that query is
between scans, another transfer advances both publications. The retry
must still return 900 and 1100. Only a new query sees 850 and 1150.

Discard the entire buffered result on failure. Expired original grants
fail even if lease renewal succeeds. Endpoint cleanup ends local use of
the grants and the server expires them by TTL. Retry lag with a new
query. Rebuild into a fresh destination on lost history or changed
source identity. See the [experiment boundaries](../../docs/rfcs/2026-12-30-ltap-consistency.md#alternatives-reliability-and-limits).
