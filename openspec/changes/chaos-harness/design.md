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

### D11. Automatic mode: degraded and repair scenarios (specified, to build after the safety core)
These cover the setup and repair paths of `auto-mode-failover` (D25 to D30 there). Each runs on the three-site auto harness with the background workload and the invariant monitor, and each ends with the monitor's single-writer assertion and `synha auto check` passing on all three nodes. "Leader" is node-a after bring-up unless said otherwise. Commands are the harness's `synha`, `compose` and engine helpers on the named node.

1. **An etcd member loses its data.**
   - Fault: on node-b `compose stop etcd`, `compose rm -f etcd`, remove the volume `<project>_etcd-data`, `compose up -d etcd`.
   - Expected: node-b's etcd refuses to start (its state is sealed: existing with an initial cluster of itself alone, so it finds no peer to fetch the cluster from) and does not join under its old ID; quorum stays 2 of 3; node-a's Synapse keeps serving at the same epoch; `auto check` on node-a warns that node-b's member is unreachable and that the cluster cannot lose another member.
   - Repair: node-a `synha auto member replace node-b`; node-b `synha auto member rejoin --yes`, then `compose up -d --force-recreate etcd`.
   - Assert: `auto check` 3 of 3 and no FAIL on all nodes; the member list has node-b under a new member ID; node-b's `etcd-state.yaml` names `/etcd-data/gen-1` and is sealed again after the agent's housekeeping round; no Synapse stop on node-a and no epoch change during the whole scenario. Variant: the member that is etcd's leader loses its data.
2. **etcd NOSPACE.**
   - Fault: activate the alarm through the maintenance API with a member's certificate (`POST /v3/maintenance/alarm` with `{"action":"ACTIVATE","memberID":"<id>","alarm":"NOSPACE"}`), or, for the real path, append `ETCD_QUOTA_BACKEND_BYTES=16777216` to every member's `etcd.env`, recreate the three etcd containers one at a time, and fill the keyspace with a key writer.
   - Expected: `synha status` on every node reports the alarm as a problem and exits 1; `auto check` FAILs on `etcd alarms`. The leader keeps serving: the agent's lease reads are reads, and Patroni's lock lives on a lease keepalive, which etcd 3.5 does not check against the quota (to be confirmed here: Patroni's member and status writes fail, and if Patroni demotes on them the scenario records that and the expectation changes). No failover can happen: a planned switchover attempted during the alarm is refused or does not move the lock, and Synapse keeps serving on node-a.
   - Repair: the runbook "etcd is out of space": `etcdctl compact`, `defrag` one member at a time, `alarm disarm`.
   - Assert: `auto check` without alarm; a planned switchover afterwards moves the leader (failover works again); single writer throughout.
3. **A replica falls too far behind (WAL removed).**
   - Fault: bring up with `replication.max_slot_wal_keep_size: 32MB` and `auto.patroni.parameters: {wal_keep_size: "64MB"}`; stop node-b's Postgres container; write about 200 MB of WAL on node-a (inserts plus `pg_switch_wal()` and two `CHECKPOINT`s); start node-b's Postgres.
   - Expected: the leader's slot for node-b is invalidated (`wal_status` lost) and Patroni recreates it; node-b's Postgres logs "requested WAL segment ... has already been removed" and does not stream; `synha status` on node-b shows it not streaming, and `auto check` reports the lost slot while it exists; node-a keeps serving.
   - Repair: node-b `synha rejoin` (confirm).
   - Assert: node-b streams again with the leader's row count; no Synapse start on node-b.
4. **The leader's disk fills with WAL.**
   - Fault: before bring-up, create node-a's `<project>_postgres-data` volume size-limited (tmpfs or a loop device, 1 GB), then fill it from Postgres (large inserts) until Postgres fails with "No space left on device".
   - Expected: Postgres on node-a stops; Patroni reports it not running, so the agent stops Synapse at once (an explicit no); Patroni hands the lock to node-b only after `primary_start_timeout` (300 s by default) and only if node-b's lag is within `maximum_lag_on_failover`; node-b's agent waits the serving lease before it starts Synapse. The scenario declares and asserts these bounds.
   - Repair: free space on node-a (drop the filler, or enlarge the volume), then node-a rejoins as a replica (pg_rewind; `synha rejoin` if rewind is not possible).
   - Assert: single writer throughout; every message acknowledged before the fault is on the new leader; node-a streams afterwards.
5. **A certificate near expiry, and an expired one.**
   - Fault: from the issuing node's CA key, the harness issues node-b a certificate with the same names valid for 20 days (FAIL) or 60 days (warn), or one whose NotAfter has passed, and writes it as node-b's `node.crt` and its copies in `etcd/` and `patroni/tls/`.
   - Expected: near expiry: `auto check` on node-b FAILs (20 days) or warns (60 days) on certificate validity, and `status` shows a certificate warning; the cluster keeps working. Expired: node-b's etcd connections fail, quorum drops to 2 of 3, `auto check` FAILs with EXPIRED; the leader keeps serving.
   - Repair: on the issuer `synha auto allow-enroll node-b`, on node-b the printed `synha auto join`, `compose restart synha`; then the runbook's rolling Patroni restart (standby, `synha switchover`, the other).
   - Assert: etcd on node-b presents the new certificate serial to a fresh TLS connection without being restarted (directory mount); `auto check` passes; Synapse was stopped only for the planned switchover; single writer throughout.
6. **The standby is converted first during a migration.**
   - Fault: bring up a manual-mode pair with the manual harness, follow the README migration through step 3, then convert S's Postgres to the Patroni image before L's (step 5 before step 4).
   - Expected: S's start guard waits and logs "no node is designated"; etcd holds no `initialize` key; L's manual Synapse keeps serving; there is never a second writable Postgres.
   - Repair: none needed: run step 4 on L (`synha auto bootstrap adopt`, then the conversion).
   - Assert: `initialize` appears with L's system identifier only after L's adopt; S's guard then starts Patroni by itself and S streams; every message acknowledged before and during the migration is on both nodes; `auto finish-migration` drops the manual slots.
7. **etcd loses all its data.**
   - Fault: on all three nodes stop etcd, remove the containers and their volumes, then follow the runbook "Restore after losing etcd entirely" up to the restart of etcd.
   - Expected: Patroni on the leader demotes when it loses etcd; Synapse stops within the serving lease. The runbook stops both Patroni containers before the new, empty etcd comes up (a running Patroni would race for the lock and make a new cluster from its own data, see the findings below); after `compose start postgres`, both guards log their data directory's system identifier and checkpoint, and nobody starts Patroni.
   - Repair: `synha auto bootstrap restore --sysid <id> --yes` on the node that led last.
   - Assert: that node becomes the leader at an epoch above the one before the loss; every message acknowledged before the loss is there; the other node rejoins and streams; single writer throughout; a second `bootstrap restore` is refused once the cluster exists.
8. **The whole leader site freezes and thaws.**
   - Fault: `podman pause` every container of the leader site until the other node serves and at least ttl plus `auto.serve_lease` have passed, then `podman unpause`. A loop inside the old leader's Postgres container commits a row and reads the server clock about 15 times a second throughout, so the commits the old primary accepts after the thaw are counted exactly.
   - Expected: the other node takes over while the site is frozen. On thaw the old Synapse and Postgres run until something notices (D21's documented limit). The monitor declares this scenario's window expected and nothing else.
   - Assert: the old Synapse stops within `SynapseStopBudget() + 3 s` of the thaw; the old primary's last commit after the thaw is within 5 s of it; the old leader rejoins as a replica.
9. **A slow and lossy link.** netem in each linked container's network namespace (`podman unshare nsenter ... tc`), on packets to the other sites only (a prio qdisc and u32 filters), so every packet between two sites is delayed and dropped once. The supported limit, 200 ms ± 50 ms one way with 2% loss, for 3 minutes: no failover, no Synapse restart, no failed send, and `status` must not claim that quorum is lost. Then the edge, 300 ms ± 100 ms with 5% loss, for 3 minutes: safety only (never two Synapses or two writable primaries, no acknowledged message lost, after a stop a node serves again within 60 s), reporting whether Patroni demoted itself and how long Synapse was down. Then 2 s one way for 2 minutes, recorded only. Then the link is restored and the cluster must return to full health by itself.

Built as `TestE2EAutoDegraded` in `test/e2e/auto_degraded_e2e_test.go` (`make e2e-auto-degraded`), with its own bring-up and test-only settings: `replication.max_slot_wal_keep_size: 32MB`, `auto.patroni.parameters.wal_keep_size: 64MB` on all three members (16MB once left a rewound node without the WAL it needed in SlowLink; automatic mode's own default is 1GB, auto-mode-failover D46), and `ETCD_QUOTA_BACKEND_BYTES=16777216` appended to each member's `etcd.env` before its container is created. Scenarios 1, 2, 3, 4, 5, 7, 8 and 9 are built, in the order 1, 3, 2, 8, 9, 5, 7, 4 (4 runs last because it moves a node's Postgres data onto a tmpfs volume, which loses its content when its container stops); 6 is not. What the runs showed, where it differs from the expectations above:
- 1: a repaired member was sealed again only at the agent's next housekeeping round, up to five minutes later (1m47s measured); the agent now looks at its etcd state every 15 s and runs the round at once while the state is not sealed. `compose rm` does not exist in podman-compose; the runbooks now say to use `podman rm -f`.
- 2: confirmed: the leader keeps serving; Patroni keeps its lock through lease keepalives. A `synha switchover` during the alarm stops Synapse for about a second before it fails to release the record and starts it again.
- 3: the slot is `lost` only while the replica is down; once it runs again Patroni creates the slot again (`unreserved`), so `auto check` FAILs only in that window. Before the fix nothing reported the replica: `status` on it exited 0. `status` now reports such a replica as a problem on itself and warns on the leader when a replica is beyond `maximum_lag_on_failover`.
- 4: rootless Podman has no loop device, so the scenario moves the standby's data onto a 1 GB tmpfs volume (owned by the postgres user, with the shared container SELinux label: compose's `:z` relabels the directory below the mount, not the tmpfs), switches over to it and fills it with a file and WAL (`pg_logical_emit_message`). Postgres PANICs on `pg_wal/xlogtemp`; Patroni did not wait for `primary_start_timeout`: the other node was writable 12 s and served 13 s after the PANIC, without a lease wait (the old agent released the record), and the full node came back as a replica that does not stream (now reported by `status`) until the space was freed, then streamed by itself.
- 5: an expired certificate does not break connections that are already open; the member drops out of quorum only when it opens new ones (after an etcd restart in the scenario).
- 7: the guard protects only a Patroni that starts. With the runbook's old order (etcd started again empty while both Patroni containers still ran, and restarted only afterwards), both running Patronis (Patroni 4.1.5) logged "Etcd Cluster ID changed", raced, and the standby "promoted self to leader by acquiring session lock" into the empty etcd without any designation; its agent claimed a new epoch. D25's "a running replica's Patroni that sees etcd emptied exits through Patroni's own check" does not hold. The runbook now stops Patroni on both data nodes before etcd comes back, and the scenario follows it; closing the gap in code is for the safety core. The runbook's rule "the node that led last wins, `synha status` shows its epoch" does not decide: after the loss both data nodes show `standby` at the same epoch, so the choice falls to the locations, which were equal.
- 9: with 300 ms and 5% loss the cluster served without a restart, but `status` reported "no quorum" because its etcd status probes had the agent's one-second request timeout; status probes now get at least 4 s. In three runs out of many (deg11, deg13, deg16, the last with the host otherwise idle) Patroni on the leader ran out of its etcd retries at 300 ms and 5% loss, demoted and promoted again: about 20 s without Synapse, nothing lost (deg17: twice in one phase, 9.4 s and 32.6 s). That link is therefore the edge, and the supported limit is 200 ms ± 50 ms with 2% loss (auto-mode-failover D35).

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
