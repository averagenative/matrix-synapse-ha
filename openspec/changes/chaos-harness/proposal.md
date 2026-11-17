## Why

`matrix-synapse-ha` makes one promise that matters more than uptime: two nodes never serve the same homeserver at once. Unit tests cannot establish that; only running real Synapse, Postgres and agents through crashes and partitions can. A public, repeatable fault-injection suite is also what lets other self-hosters trust the project.

## What Changes

- Add a multi-site test environment built from Docker Compose: each node on its own network, joined by a link network that tests can cut, delay or degrade.
- Add fault injection: kill, pause, reboot, network partition (full and one-way), and added latency.
- Add an invariant monitor that reconstructs, from Docker events and database probes, exactly when each Synapse ran and each Postgres was writable, and fails on any overlap.
- Add a Matrix load generator and verifier that sends numbered messages and media and checks afterwards what survived.
- Add a federation peer (a second small homeserver) to confirm federation resumes after leadership moves.
- Add a scenario catalogue covering every scenario in the `fencing` spec, and a CI job that runs it.
- Depends on `manual-mode-failover`. Scenarios for a witness and automatic failover are added by `auto-mode-failover`.

## Capabilities

### New Capabilities
- `chaos-harness`: The test environment, fault injection, invariant monitoring, workload verification, scenario catalogue and reporting.

### Modified Capabilities

None.

## Impact

- New code under `test/chaos` (Go, behind a build tag) and Compose files for the simulated sites.
- CI gains a long-running job; a subset runs on pull requests and the full catalogue runs nightly and before releases.
- Requires Docker and Podman on the CI runners, with permission to manage networks.
- May expose defects in `manual-mode-failover`; fixing them is in scope for this change.
