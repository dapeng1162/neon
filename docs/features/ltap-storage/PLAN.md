# Storage experiments

USER LOCKED. Complete S1–S5, “存储直读与统一持久化”, and run integration
on the specified remote host. Run through independent acceptance without
committing or pushing. Retain the existing consistency work and unrelated
local edits. Fixed project reference 5165b52, stage de8b218 plus the
[consistency changes](../ltap-consistency/PLAN.md). PG17.5 gitlink and
clean vendor source 1e01fce. No production cutover.

ARCHITECTURE ACCEPTED. [Design v1](../../rfcs/2026-12-30-ltap-storage.md).
Reassess on omitted WAL, divergent PG results, incompatible recovery,
permission races or unsupported storage interfaces.

| Work | Owner and reversible scope | Dependency | State |
| --- | --- | --- | --- |
| S1, S2 | Direct worker, reader and storage regressions | existing WAL and S3 decoder interface | DONE |
| S3 | Codec worker, isolated PG and recovery regressions | PG17 | DONE |
| S4, S5 | Lead, catalog and consumers, lifetimes, adapter and regressions | S1–S3 image contract | DONE |
| Integration | Lead and verifier, CI runner, documentation and measurements | all | DONE |

Each increment includes its module notes and permanent tests. See
[verification](VERIFICATION.md) for release criteria.

Acceptance covers the isolated v1 experiments, the split deployment and
the [on-host suites](../ltap-consistency/VERIFICATION.md#on-host-integration-on-2026-12-30).
