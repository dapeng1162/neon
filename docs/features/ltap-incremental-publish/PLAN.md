# ltap-incremental-publish

Phase three implementation, standard Neon PG17.5 at `1e01fce`. Fixed
baseline `b3df668`, stage baseline `ltap2@0ffd47b`. The [reproduction steps](../../../test_runner/README.md#ltap-phase-three)
use isolated release builds and ephemeral data.
[Design revision 2](../../rfcs/2026-12-21-ltap-incremental-publish.md) passed independent
design review for controlled experiments. Reopen on failed assumptions.
Keep both paths opt-in, with no default dependencies or production claim.
See [verification](VERIFICATION.md) for gates and evidence.

| Slice | State | Owner, dependency and deliverables |
| --- | --- | --- |
| Design | DONE | Lead and independent verifier, revision 2 |
| B1 | DONE | Publication worker, independent REST reader, synthetic data and regression |
| B2, B3, B5 | DONE | Lead after design, WAL and static cut, transactions and isolation |
| B4 | BLOCKED | Lead. Requires a live PG17 epoch transition in addition to the reader unit test |
| B6, B7 | DONE | Publication worker and lead, group scans, atomic state and writer recovery |
| B8 | BLOCKED | Lead. Exercise actual history expiry and source movement before accepting recovery coverage |
| B9 | VERIFYING | Lead. Online stream passed within the tested point. Cover the full envelope |
| B10 | BLOCKED | Publication worker. Require a durable object service and independent catalog restart testing |
| P | REOPENED | Lead. Single publication interference passed. Compare the other methods under the same load and include sparse-update write amplification |
| G | VERIFYING | Dedicated PG17 job and local closed selection. Hosted runner result outstanding |
| I | BLOCKED | Lead and independent verifier. Require full B4, B8–B10, engine comparisons and integration verification |

## Disposition

Keep single-cut publication as the recovery reference. Do not select a
production engine or default group size. Compare all four methods under
repeated sparse and clustered updates with the same external reader,
including retention, recovery and actual file and network costs. Keep
the per-commit 30-second deadline. None of the measured starts require
a persistent historical reader for the current stream.
