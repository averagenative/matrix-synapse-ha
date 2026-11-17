## Context

`manual-mode-failover` ships the agent and CLI with unit and integration tests. Those use fakes for timing-sensitive paths. This change tests the assembled system under faults and turns the `fencing` spec's scenarios into executable checks.

## Goals / Non-Goals

**Goals:**
- Detect any violation of the single-writer invariant, not just sample for it.
- Measure data loss and recovery time per scenario.
- Run unattended in CI and locally with one command.
- Be extensible to three sites and automatic failover without redesign.

**Non-Goals:**
- Performance or load benchmarking.
- Formal verification or model checking (worth considering later for the state machine).
- Testing Synapse itself.

## Decisions

### D1. Sites are container networks on one host
Each site is a Compose project with Synapse, Postgres and the agent on a site network. Agents and Postgres also attach to a shared `link` network that stands for the private link. A third site slot exists but is empty until auto mode.
*Alternative:* real VMs. More faithful but slow and costly in CI; the failure modes that matter (process death, partition, reboot) are reproducible with containers.

### D2. Faults through the container engine API and netem
- Process faults: `kill`, `pause`/`unpause`, stop and start of a whole site (simulated power loss; Docker's restart policies then act as they would on boot).
- Network faults: disconnecting a container from `link` (full partition), iptables rules in a privileged helper for one-way partitions, `tc netem` for latency and loss.
Each fault is a Go function with an undo, so scenarios compose them.

### D3. Invariant monitor uses events, not only sampling
Sampling every 100 ms can miss a short overlap. The monitor therefore:
- subscribes to Docker events to build exact run intervals for every Synapse container;
- records each agent's audit log of Postgres role changes and cross-checks with a 100 ms `pg_is_in_recovery()` probe;
- after the scenario, computes interval overlaps and fails on any overlap greater than zero.
It also compares Postgres timeline histories at the end to confirm a single line of promotion.

### D4. Workload and verifier
A Matrix client registers a user, creates a room and sends numbered messages at a fixed rate, with periodic media uploads. It records which sends were acknowledged and when. After the scenario the verifier reads the room from the final leader and reports: acknowledged messages missing, unacknowledged messages present, media missing, and the longest gap in successful sends (the observed outage).

### D5. Federation peer
A second single-node Synapse with its own server name joins a shared room. After each leadership change the suite checks that messages flow both ways again within a time limit. Both servers use a test CA and local DNS inside the Compose environment.

### D6. Scenarios as Go tests
Each scenario is a Go test behind the `chaos` build tag with a common shape: bring up, start workload, apply faults and operator commands, settle, verify. Expected outcomes are declared per scenario (for example "no leader until promote", "zero acknowledged loss"). Scenario names map to spec scenarios so coverage of the `fencing` spec is checkable.

### D7. Reporting
Each run writes JUnit XML, a merged timeline (faults, role changes, Synapse intervals, workload gaps) as JSON and as a readable text chart, and all container logs. CI uploads them as artifacts.

### D8. CI tiers
Pull requests run a smoke tier (switchover, kill leader and promote, old leader returns). Nightly and release builds run everything. A release cannot be tagged if the last full run failed.

### D9. Both engines
The harness talks to the engine through the same `runtime` interface as the agent, so it runs on Docker and Podman. CI runs the smoke tier on each. A mixed-engine scenario runs Podman inside one site's container to give the two data nodes different engines.

## Risks / Trade-offs

- **Flaky tests from timing on shared CI runners** → Scenarios wait on observed conditions with generous timeouts, never fixed sleeps; invariant checks are timing-independent.
- **Container faults differ from real hardware faults** (no torn writes, no clock jumps) → Documented; a clock-skew scenario is listed as future work.
- **Privileged helper for iptables and netem** → Confined to the test environment; never part of a production deployment.
- **Long run time** → Tiers, and parallel scenarios in separate Compose projects.

## Open Questions

- Is it worth a small TLA+ or similar model of the epoch and fence rules alongside the harness?
- Which Synapse and Postgres versions form the test matrix (latest only on pull requests, a wider matrix nightly)?
