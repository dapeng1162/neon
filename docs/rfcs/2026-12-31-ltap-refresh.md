# Bounded source session reuse and TP history controls

Created on 2026-12-31

## Summary and motivation

The [deadline investigation](../features/ltap-storage/VERIFICATION.md#diagnosis-of-the-three-tp-deadline-failures)
identified repeated catalog page requests on fresh backends and full
CLOG segment reconstruction at late cuts. Keep the reader protocol,
registered identity, transaction checks, leases and publication order
in [Direct](../../test_runner/regress/ltap-direct.md). Limit changes to
explicit LTAP experiments. No P2 page API, cross-cut status cache or
changes to PostgreSQL, Neon defaults or stored formats.

## Design

* Share the publisher's source session implementation. Give one serial
  Direct writer a lexical scope with a private pool bound to one endpoint
  and fixed-purpose startup options. Keep the real endpoint for caller
  operations. Never lend a session to two callers or retain a transaction
  across borrows. Revalidate the source at every existing check. Discard
  sessions on failure and fail the request without reconnecting. A new
  scope can resume from the original registration after live validation.
  Closing the scope closes its sessions. Do not pool user SQL.
* Keep the existing cold four-scan SQLite baseline and its scanner
  selectable and unchanged. Compare a separately identified reusable
  SQLite writer under the same rotation, data and assertions. Include
  a paired comparison on fresh branches from a common cut for Off,
  cold SQLite, reusable SQLite and Service. Distinct writer registrations,
  catalogs and endpoints prevent cross-arm state reuse. Shared-timeline
  rotations still exercise cumulative history.
* Evaluate a separate tenant profile for the original cold comparison.
  Allow normal checkpoint and compaction workers to produce images
  during the workload. Check the layer range and LSN against an actual
  CLOG read, verify historical data at the same cut, and report resource
  costs. No forced maintenance in a measured interval. This setting
  affects the entire test tenant. Keep it opt-in even if it improves
  refresh latency. Roll back by dropping the disposable test tenant.

## Alternatives and safety

Caching identity checks would hide DDL. Cross-cut CLOG reuse could hide
a commit or publish future data. A larger PG cache changes the control.
Resetting timelines alone removes history pressure. Per-refresh forced
compaction moves maintenance into the critical path. Keep those options
out of the fix. A missed deadline or missing cell invalidates that run.
Retain negative results separately. Evaluate only like-for-like cells.

## Completion

See the [repair matrix](../features/ltap-storage/VERIFICATION.md#refresh-repair-matrix).
P1 measures the native policy and its costs. A production compaction
policy would require separate design and long-running evidence.
