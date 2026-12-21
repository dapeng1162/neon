# Interactive SQL prototype

Phase 2A covers a read-only replica, without kernel changes, general
routing or production rollout. Fixed baseline
`b3df668`, pre-phase `ltap2@dc63d83`. The difference is test infrastructure
and documentation only. Both use standard release testing binaries and
[PG17.5](../../../vendor/revisions.json) at `1e01fcea2a6b38180021aa83e0051d95286d9096`.

| ID | Origin | Acceptance and review trigger |
| --- | --- | --- |
| A | USER LOCKED | Real replica SQL, native, LFC and pg_duckdb, same snapshot, permissions, cursor, cancellation, separate fallback counts |
| P | USER LOCKED | Cold/warm times, replay wait and mixed TP comparison, both baselines, 20% ceiling |
| D | ARCHITECTURE ACCEPTED | [Revision 2](../../rfcs/2026-12-18-ltap-prototypes.md). Revision 1 superseded after a missing-symbol failure. PGXS and the permission adaptation passed independent design review. Revisit on route, snapshot or installation failure |

Each slice includes tests and operating instructions. The shared gate
and installation steps accompany the relevant prototype. See the [matrix](VERIFICATION.md).

| Task | Status | Owner, scope and dependency |
| --- | --- | --- |
| Design | DONE | Lead and independent verifier |
| A | DONE | PG worker after review, replica fixture and regression |
| P | DONE | PG worker and lead after review, performance suite |
| G | DONE | Lead after review, isolated installer, exact CI selection, documentation |
| I | DONE | Independent verifier after full integration |

## Review of dec133d

The original results above describe the initial prototype. The
[review matrix](VERIFICATION.md#review-of-dec133d) supersedes its A1,
plugin build, performance and integrated acceptance for this revision.

| Task | Status | Scope |
| --- | --- | --- |
| A1/A2 | DONE | Hold a native snapshot before the first accelerated scan, verify denial attribution, rebuild the private plugin and repeat both cases |
| P | DONE | Repeat the serial comparison with the previous and current plugin on the same host |
| G/I | DONE | Isolate CI, run the full gate and obtain independent acceptance |
