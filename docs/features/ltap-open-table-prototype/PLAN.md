# Single-table publication prototype

Phase 2B uses the same [baselines](../ltap-rc-prototype/PLAN.md) as 2A.
Incremental publication, GC and production deployment are out of scope.

| ID | Origin | Acceptance and review trigger |
| --- | --- | --- |
| B | USER LOCKED | Stream a consistent small table, atomic standard REST publication, independent engine and single-table SI |
| V | USER LOCKED | At most 30 seconds online per commit, including one followed by 60 seconds idle |
| F | USER LOCKED | Failure, retry and fresh reader with source and publisher stopped |
| D | ARCHITECTURE ACCEPTED | [Revision 2](../../rfcs/2026-12-18-ltap-prototypes.md). Revision 2 affects the replica only. Revisit on unsupported types, unsafe conflict or stale observations |

One reversible publication slice with tests, CI, setup and operating
instructions. See the [matrix](VERIFICATION.md).

| Task | Status | Owner, scope and dependency |
| --- | --- | --- |
| Design | DONE | Lead and independent verifier |
| B/V/F | DONE | PG worker after review, prototype, fixtures and regression |
| G | DONE | Lead after review, optional dependencies, exact CI selection and documentation |
| I | DONE | Independent verifier after full integration |

## Review of dec133d

The original results above describe the initial prototype. Repeat
[the affected checks](VERIFICATION.md#review-of-dec133d) for this revision.

| Task | Status | Scope |
| --- | --- | --- |
| B/V/F | DONE | Stop the publisher before inspecting history, check malformed progress, propagate reader failures and use the configured Moto settings |
| G/I | DONE | Isolated CI environment, integrated regression and independent acceptance |
