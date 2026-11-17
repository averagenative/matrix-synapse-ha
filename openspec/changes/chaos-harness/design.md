## Context

`manual-mode-failover` ships the agent and CLI with unit and integration tests, and an end-to-end suite in `test/e2e` (build tag `e2e`) that runs two complete nodes from the shipped Compose file through bring-up, switchover, failover, partition and refusals, with an invariant monitor and a Matrix workload. This change finishes that suite: more faults, more scenarios, a sharper monitor, reports, tiers and a release gate. It also maps the `fencing` spec's scenarios to executable checks.

## Goals / Non-Goals

**Goals:**
- Detect any violation of the single-writer invariant, not just sample for it.
- Measure data loss and recovery time per scenario.
- Run unattended in CI and locally with one command, without ever exhausting the machine.
- Be extensible to three sites and automatic failover without redesign.

**Non-Goals:**
- Performance or load benchmarking.
- Formal verification or model checking (worth considering later for the state machine).
- Testing Synapse itself.
- A third site slot: it belongs to `auto-mode-failover` and `three-data-nodes`, which extend `test/e2e`.

## Decisions

### D1. Sites are container projects on one host (built)
Each node is its own Compose project made from the shipped `deploy/compose/compose.yaml` with a prefix, ports and config directory set through its variables; nothing is forked. The default `link` topology joins the nodes' agent, Postgres and sync sidecar on one engine network that tests cut and heal. The `host` topology advertises published ports instead and cannot partition without root. The suite lives in `test/e2e` and is extended there; a separate `test/chaos` package would duplicate the environment, the monitor and the CI jobs for no gain.
*Alternative:* real VMs. More faithful but slow and costly in CI; the failure modes that matter (process death, partition, freeze, reboot) are reproducible with containers.

### D2. Faults through the container engine and netem
- Process faults: kill, pause and unpause, stop and start of a whole site. Kill and stop and start exist inline; the rest is to do.
- Network faults: a full partition is `network disconnect` (built, needs no root). One-way partition, latency and loss need iptables and `tc netem` in a privileged helper, so they need a rootful engine; on rootless engines those scenarios are reported skipped, never passed.
Each fault becomes a function with an undo that writes itself to the timeline, so scenarios compose them and failure cleanup undoes them.

### D3. Invariant monitor: exact where the engine is exact, sampled otherwise (built, being tightened)
Synapse run intervals come from engine start and die events and are exact. Postgres writability is sampled every 50 ms over one persistent psql session per node; the interval is widened to be safe (it starts before the first sample that saw a writable primary and ends after the first that did not), and a container die event ends it exactly. The consequence is a known limit: an overlap of Postgres writability shorter than 100 ms (two sample intervals) cannot be told from sampling error. Such overlaps are reported and not failed. Synapse overlaps of any length fail.

The agent has no audit log of role changes, so the original idea of reading one is replaced. To close the gap, take exact edges from sources on the same host clock: Postgres's own log (with engine timestamps) shows when it became read-write after a promotion and when `default_transaction_read_only` was switched on, and the engine events show when it stopped. With exact edges the check becomes an ordering assertion at each handover (the old writer's edge precedes the new writer's), which has no resolution limit. Sampling stays as a cross-check and as the fallback if a log line is missing, and a test fails the run if the expected lines do not appear across a promotion, so a format change cannot silently disable the exact path. An optional structured role-change line in the agent log is a second source. At scenario end the monitor also compares Postgres timelines to confirm a single line of promotion. A self-test proves the monitor fails when two Synapses, or two writable Postgres instances, really run.

### D4. Workload and verifier
Today the client sends in bursts between steps and verifies afterwards that history equals what was sent. The target is a background workload at a fixed rate with periodic media, through a front door built from the shipped HAProxy config, that records each attempt and its outcome. The verifier then reports acknowledged messages missing from the final leader, unacknowledged messages present, media missing and the longest gap in successful sends.

### D5. Federation peer
A second single-node Synapse with its own server name joins a shared room. The cluster's server name has to reach whichever node leads, so the front door stands in for the traffic backend. TLS can be a test CA or disabled certificate checks on the peer; the aim is leadership, not TLS. After each leadership change messages must flow both ways within a time limit.

### D6. Scenarios as Go tests (built, to be made independent)
Scenarios are Go tests behind the `e2e` tag, sharing a cluster and running in order, each starting from the previous one's end state and the monitor checked at the end of each. This is cheap but makes one failure skip all later scenarios and prevents running one alone. Each scenario will declare its starting state and a `reset` helper will restore it. Expected outcomes are declared per scenario (an operator-forced window, a loss bound). A mapping file ties each `fencing` spec scenario to a harness scenario, and a test fails on an unmapped one.

### D7. Reporting
Built: container logs, a command transcript and a text timeline, written to a log directory and uploaded on failure. To do: JUnit XML (through `gotestsum`) and a JSON file per scenario with the timeline, faults, role edges, workload gaps and verifier report, uploaded for every run.

### D8. CI tiers and the release gate
Pull requests run a smoke tier (switchover, kill leader and promote, old leader returns) on Docker and Podman; a nightly schedule and release builds run everything. The full run records its result as a commit status plus a report artifact, which the release workflow in `release-packaging` reads. This change provides the record; it does not own the release workflow.

### D9. Both engines (built)
The harness uses the same `engine` package as the agent and runs on Docker, on Podman, and mixed (node A on Docker, node B on Podman, over published ports on the host). The mixed job has passed on CI runners but is not yet reliable there (rootless Podman 4 sometimes cannot reach the Docker node's published ports), so it is allowed to fail until it is.

### D10. A harness run must not exhaust the machine
A runaway run has hard-locked a development machine, and Podman keeps exec helper processes for five minutes after each exec. The harness therefore keeps its exec count low (persistent sessions), runs a watchdog that samples process count and free memory and aborts with a full teardown when a limit is crossed, enforces an overall deadline, refuses to start when memory is short, and is run locally under `systemd-run` limits where available. This is built before more scenarios are added.

## Risks / Trade-offs

- **Flaky tests from timing on shared CI runners** → Scenarios wait on observed conditions with generous timeouts, never fixed sleeps; invariant checks are timing-independent.
- **Container faults differ from real hardware faults** (no torn writes, no clock jumps) → Documented; a clock-skew scenario is listed as future work.
- **Privileged helper for iptables and netem** → Confined to the test environment; never part of a production deployment; skipped on rootless engines.
- **Long run time** → Tiers; independent scenarios allow selecting and, later, parallel runs under unique run ids.
- **Postgres log lines differ between versions** → Pinned per version in the test matrix and checked by a test.
- **Fixed container prefix** → Two runs collide and one deletes the other's environment; a per-run id fixes it.

## Open Questions

- Is it worth a small TLA+ or similar model of the epoch and fence rules alongside the harness?
- Which Synapse and Postgres versions form the test matrix (latest only on pull requests, a wider matrix nightly)? Today CI pins Synapse v1.130.0 and Postgres 17.
