# ltap-query-acceleration

Phase three implementation, standard Neon PG17.5 at `1e01fce`. Fixed
baseline `b3df668`, stage baseline `ltap2@0ffd47b`. The [reproduction steps](../../../test_runner/README.md#ltap-phase-three)
use isolated release builds and ephemeral data.
[Design revision 2](../../rfcs/2026-12-21-ltap-query-acceleration.md) passed independent
design review for controlled experiments. Reopen on failed assumptions.
Keep both paths opt-in, with no default dependencies or production claim.
See [verification](VERIFICATION.md) for gates and evidence.

| Slice | State | Owner, dependency and deliverables |
| --- | --- | --- |
| Design | DONE | Lead and independent verifier, revision 2 |
| A1–A4 | DONE | SQL worker after design, private installer, policy, execution and regression with instructions |
| A5–A7 | DONE | SQL worker after routing, cache, resource and recovery tests |
| P | REOPENED | Lead and SQL worker. Reassess primary provisioning, first-query cost and tail latency with the previous and disabled adapters |
| G | VERIFYING | Dedicated PG17 job and local closed selection. Hosted runner result outstanding |
| I | BLOCKED | Lead and independent verifier. Require P, valid large, steady and scale runs and the complete integration checks |

## Disposition

Keep the adapter private to the experiment. Do not promote the candidate
or broaden routing. Revisit registration and preload choices in a design
review that preserves the original end-to-end measurements. Measure the
first connection, registration and backend initialization separately,
and instrument WAL replay independently of the first monitor statement.
Compare the previous and disabled adapters under identical load, then
isolate the effect of preload on native execution. Retain both baselines
and the old plugin control. Requalify timing on a stable host before
running the remaining profiles.
