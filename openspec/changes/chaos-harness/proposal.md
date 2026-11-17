## Why

`matrix-synapse-ha` makes one promise that matters more than uptime: two nodes never serve the same homeserver at once. Unit tests cannot establish that; only running real Synapse, Postgres and agents through crashes and partitions can. A public, repeatable fault-injection suite is also what lets other self-hosters trust the project.

## What Changes

Part of this already exists. `manual-mode-failover` added `test/e2e`: two real nodes from the shipped Compose file on Docker, Podman or both, a cuttable link, a single-writer monitor, a Matrix workload and five scenarios, run in CI. This change completes it:

- Add the faults still missing: pause, one-way partition, latency and loss, whole-site stop and boot, each with an undo.
- Tighten the invariant monitor: exact Postgres role-change times from Postgres's own log, an ordering check at each handover, a timeline comparison, and a self-test that proves it fails when two writers run.
- Make the Matrix workload continuous through a front door, and report acknowledged loss, unacknowledged presence, media loss and the longest send gap.
- Add a federation peer (a second small homeserver) and a two-way check after each leadership change.
- Add the missing scenarios and a mapping from every `fencing` spec scenario to a harness scenario, checked by a test.
- Add JUnit and JSON reports, smoke and full tiers, a nightly run and a release-gate record.
- Add a guard so a harness run cannot exhaust the machine.
- Depends on `manual-mode-failover`. Scenarios for a witness and automatic failover are added by `auto-mode-failover`.

## Capabilities

### New Capabilities
- `chaos-harness`: The test environment, fault injection, invariant monitoring, workload verification, scenario catalogue, reporting and run safety.

### Modified Capabilities

None.

## Impact

- Extends `test/e2e` (Go, build tag `e2e`), the `e2e` jobs in `.github/workflows/ci.yml` and the `Makefile`; no parallel `test/chaos` package.
- CI gains a nightly full run; a smoke subset runs on pull requests.
- Requires Docker and Podman on the CI runners; the privileged faults need a rootful engine.
- May expose defects in `manual-mode-failover`; fixing them is in scope for this change.
