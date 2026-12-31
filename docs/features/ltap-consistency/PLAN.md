# LTAP consistency experiments

USER LOCKED. Complete the priority consistency checks R1 through R3 and run
integration on the designated remote host. Preserve existing unrelated
working changes to AGENTS.md, .DS_Store and local notes. No commit or push.
Project comparison point 5165b52, worktree ltap2 at de8b218, PG17.5
gitlink and source 1e01fce. Only opt-in test code and documentation change.
No workload or server path changes to benchmark.

ARCHITECTURE ACCEPTED. [Design v1](../../rfcs/2026-12-30-ltap-consistency.md).
Revisit on WAL omissions, divergent recovery or unavailable SLRUs.
See [verification](VERIFICATION.md) for the complete acceptance criteria.

| Task | Status | Owner and boundary | Dependencies |
| --- | --- | --- | --- |
| R1 and R2 | DONE | Fusion worker, test fixtures and regressions with physical suite and module instructions | R1 cut before R2 |
| R3 | DONE | Visibility worker, physical and wrap probes with module instructions | Existing exact Static checkpoint |
| Integration | DONE | Lead and independent verifier, CI selection, build, full rehearsal and evidence | All |

DONE covers the local experiments and the three suites on the designated
host. See [on-host integration](VERIFICATION.md#on-host-integration-on-2026-12-30)
for the 26 cases, build identity and evidence. Hosted CI, production
acceptance and performance qualification remain outside this result.
