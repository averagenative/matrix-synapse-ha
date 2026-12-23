## 1. Environment and safety

- [x] 1.1 Go package `test/e2e` behind the `e2e` build tag with a shared environment type: `newEnv`, `newNode`, teardown and leftover check in `test/e2e/harness_test.go`
- [x] 1.2 Two sites from the shipped `deploy/compose/compose.yaml` (own project, prefix, ports and config dir each) and a cuttable link network (`synha-e2e-link`, `attachLink`/`detachLink`), plus a `host` topology; in `harness_test.go`
- [x] 1.3 Bootstrap through the shipped README steps and wrapper: `init` on A, `join` on B, wait until streaming (`createFirstNode`, `createStandbyNode`, `bringUp` in `e2e_test.go`)
- [x] 1.4 Docker, Podman and a mixed Docker plus Podman run (`openEngine`, `SYNHA_E2E_MIXED`), and `e2e` plus `e2e-mixed` jobs in `.github/workflows/ci.yml`
- [x] 1.5 Teardown that removes containers, volumes and networks also after failure and verifies nothing is left behind (`env.teardown`)
- [ ] 1.6 Add a machine guard: a watchdog goroutine that samples the number of processes of the run's containers and of the test user, and free memory, and aborts the run with a full teardown when a limit is crossed; also an overall deadline, and a start-up refusal when free memory is below the limit
- [ ] 1.7 Make Podman exec helpers cheap: route every harness exec (`node.exec`, `sql`, `execMust`) through one persistent session or a counted budget, and have the watchdog report the helper count per sample
- [ ] 1.8 Add a `make` wrapper that runs the suite under `systemd-run --user --scope` with `MemoryMax` and `TasksMax` where available, and document it as the way to run locally
- [ ] 1.9 Give each run a unique id in container, network and project names and remove only that run's leftovers, so a second run or a leftover from another does not delete a live environment
- [ ] 1.10 Make scenarios independent: each declares the state it starts from (leader, epoch, standby streaming) and a `reset` helper brings the cluster there, so `-run` can pick one scenario and a failure no longer skips the rest
- [ ] 1.11 Put a front door in front of the cluster (HAProxy built from `deploy/proxy/haproxy.cfg` with test addresses) and send the workload through it, so the client sees the same outage and recovery a user would

## 2. Fault injection

- [x] 2.1 Primitives exist as inline calls: kill and stop and start of containers through the engine CLI (`cliMust` in `FailoverAndReturn` and `Refusals`), full link cut and heal (`detachLink`/`attachLink`, `PartitionForcedPromoteHeal`), and restart-policy changes (`setRestart`)
- [ ] 2.2 Wrap them in a `fault` type with apply, undo and a description, that writes itself to the timeline when applied and undone, and registers its undo for cleanup on failure
- [ ] 2.3 Add pause and unpause of one container and of a whole site
- [ ] 2.4 Add a whole-site stop (kill all four containers at once) and a whole-site boot that lets the engine start what has a restart policy, replacing the manual `start` of the agent and sidecar in `FailoverAndReturn`
- [ ] 2.5 Add one-way partition, added latency and packet loss on the link, using a privileged helper container with iptables and `tc netem`; where the engine is rootless, mark the scenarios that need it as skipped with a reason, never passed
- [ ] 2.6 Add a self-check that every undo restores connectivity or the process without restarting the environment

## 3. Invariant monitor

- [x] 3.1 Exact Synapse run intervals per node from engine start and die events (`monitor.follow` in `monitor_test.go`)
- [x] 3.2 Postgres writable intervals from a 50 ms `pg_is_in_recovery()` and `default_transaction_read_only` probe over one persistent psql session per node, ended exactly when the container dies (`monitor.poll`); there is no agent audit log to read, see design D3
- [x] 3.3 Overlap computation for Synapse and Postgres, declared expected windows for operator-forced overlaps, and the 100 ms resolution rule (`monitor.expect`, `overlaps`, `monitor.check`); the partition scenario asserts the forced overlap is seen
- [ ] 3.4 Read exact Postgres role changes from Postgres's own log: capture each Postgres container's log stream with engine timestamps and turn "ready to accept read-write connections" (promotion complete) and the "default_transaction_read_only changed" reload line (made non-writable) into exact writable-interval edges, falling back to sampling only where a line is missing
- [ ] 3.5 Pin the exact log lines on the Postgres major versions in the test matrix, with a test that fails the run when an expected line never appears across a promotion, so a log-format change cannot silently disable the exact edges
- [ ] 3.6 Replace the resolution exception with an ordering check on exact edges: at every handover the old writer's non-writable edge must precede the new writer's writable edge; sampled-only overlaps under 100 ms stay reported, not failed
- [ ] 3.7 Add a structured one-line role-change record to the agent log (role, epoch, time) where the agent persists a role, and read it in the monitor as a second source to cross-check the Postgres edges; this touches agent code and is optional if 3.4 and 3.6 prove sufficient
- [ ] 3.8 Compare Postgres timeline history at scenario end (`pg_control_checkpoint()` timeline and the `.history` files) to confirm a single line of promotion, and fail on a fork the agents did not declare
- [ ] 3.9 Make `monitor.check` return its verdict instead of only failing the test, then self-test it: deliberately start a second Synapse container on the standby, and separately promote the standby's Postgres by hand, and assert the monitor reports a failure for each
- [ ] 3.10 Correct the stale header comment in `monitor_test.go` (it says 200 ms; the constant is 50 ms) and make the monitor snapshot per scenario so a report shows only that scenario's intervals

## 4. Workload and verification

- [x] 4.1 Matrix client with shared-secret registration, login, room, message send, media upload and download, history paging and health (`matrix_test.go`)
- [x] 4.2 Phase verification through a node's Synapse: room history equals the sent messages in order and every media file is byte-identical (`cluster.verifyThrough`), including media synced to the new leader (`waitMediaOn`) and configuration equal on both nodes (`assertConfigEqual`)
- [ ] 4.3 Run the workload in the background during a fault: numbered messages at a fixed rate and periodic media, through the front door, with the time and result of every attempt recorded
- [ ] 4.4 Verifier report: acknowledged messages missing from the final leader, unacknowledged messages present, media missing, and the longest interval without a successful send, written as JSON per scenario
- [ ] 4.5 Measure replication lag (`pg_stat_replication` replay lag and bytes) just before an asynchronous kill and check that every acknowledged message that is missing falls within it
- [ ] 4.6 Federation peer: a second single-node Synapse with its own server name in the environment, a stand-in for DNS so the cluster's server name reaches the front door, and TLS handled by a test CA or by disabling certificate checks on the peer for the test
- [ ] 4.7 Two-way federation check with a time limit after every leadership change, called from the scenario helpers that change leadership

## 5. Scenarios

- [x] 5.1 Planned switchover with traffic and media, twice, in both directions (`Switchover`, `switchoverWithTraffic`)
- [x] 5.2 Leader killed (all four containers) then promote with and without the old-leader-down confirmation, old leader returns with the link up and rejoins (`FailoverAndReturn`)
- [x] 5.3 Promote during a partition, healing stops the old leader's Synapse within the declared bound, expected dual-writer window declared and asserted (`PartitionForcedPromoteHeal`)
- [x] 5.4 Refusals: promote against a healthy leader needs confirmation and demotes it, promote on a demoting node refused, switchover with the standby down fails preflight and Synapse keeps running, misconfigured restart policy reported (`Refusals`)
- [x] 5.5 Rejoin after a failover, a partition and a takeover, recording which method was used (`rejoinMethods`)
- [ ] 5.6 Switchover aborted before the point of no return: make it fail after Synapse stopped and before the role flips (standby killed or paused at that moment), and assert Synapse comes back on the original leader and the invariant holds
- [ ] 5.7 Old leader returns with the link down: after a promote, boot the old leader with the link cut, assert it starts no Synapse and says it is waiting for confirmation, then heal and assert it demotes
- [ ] 5.8 Standby killed while the leader serves: hold it down for several polling intervals under the background workload and assert the leader keeps serving and no send fails
- [ ] 5.9 Agent killed on the leader: Synapse keeps running, the engine restarts the agent, and the restarted agent confirms and adopts the running Synapse without a second start (also covers "peer confirms no higher epoch")
- [ ] 5.10 Synapse killed on the leader: the agent restarts it on the same node and no other node starts one
- [ ] 5.11 Leader frozen then promoted then thawed: pause the whole old leader, promote with the confirmation, unpause, and assert the old leader's Synapse stops within the declared bound, inside a declared expected window
- [ ] 5.12 Leader misses one contact but is up: delay or briefly pause the leader's agent during `promote --confirm-old-leader-down` and assert the promote treats the leader as reachable
- [ ] 5.13 Nothing reachable at start: restart a leader's agent with its peer and the traffic leader record unreachable, assert it stays down and `status` says it is waiting; repeat with `fencing.on_unconfirmed_start: start` and assert the warning and the start; also the forced start and its log line
- [ ] 5.14 Rejoin by base backup fallback: create a divergence that rewind cannot repair and assert `rejoin` falls back to a base backup and the node streams again
- [ ] 5.15 Whole-site stop for a longer outage, then promote, then boot of the old site through the engine's restart policy (uses 2.4)
- [ ] 5.16 Latency and loss on the link during a switchover and during steady state, asserting no false demotion and no dual writer (needs 2.5)
- [x] 5.18 Automatic mode: an etcd member loses its data, repaired with `member replace` and `member rejoin` (D11.1; `EtcdMemberLosesData`, the standby's member while it leads etcd, then the witness's)
- [x] 5.19 Automatic mode: etcd NOSPACE alarm reported, leader keeps serving, repair restores failover (D11.2; `EtcdNoSpace`)
- [x] 5.20 Automatic mode: replica too far behind (WAL removed), reported, repaired with `rejoin` (D11.3; `ReplicaTooFarBehind`, with a leader loss that the stale replica must not take over)
- [x] 5.21 Automatic mode: leader disk full on WAL, bounded failover and rejoin (D11.4; `LeaderDiskFull`, on a tmpfs volume)
- [x] 5.22 Automatic mode: certificate near expiry and expired, `check` fails, renewal without downtime (D11.5; `CertExpiry`)
- [ ] 5.23 Automatic mode: standby converted first during a migration, the start guard waits (D11.6)
- [x] 5.24 Automatic mode: etcd loses all its data, restore runbook (D11.7; `WholeEtcdLost`)
- [x] 5.25 Automatic mode: the whole leader site frozen past ttl and lease, then thawed; the overlap measured, the old Synapse and Postgres stop within bounds, inside a declared expected window (D11.8; `FrozenWholeNode`)
- [x] 5.26 Automatic mode: 200 ms ± 50 ms and 2% loss between sites without failover or restart, 300 ms ± 100 ms and 5% loss with safety only, then 2 s recorded, then recovery (D11.9; `SlowLink`)
- [ ] 5.17 Mapping file from every scenario in `manual-mode-failover/specs/fencing/spec.md` to the harness scenario that covers it, and a test that fails when a spec scenario is unmapped or maps to a scenario that does not exist

## 6. Reporting and CI

- [x] 6.1 Per run, with `SYNHA_E2E_LOG_DIR`: every container's log, the command transcript and a text timeline of Synapse and Postgres intervals; uploaded as an artifact on failure (`env.captureLogs`, the `e2e` jobs)
- [x] 6.2 `make e2e` builds the images and runs the suite; the `e2e` job runs on Docker and on Podman and an `e2e-mixed` job exists (marked experimental)
- [ ] 6.3 Emit JUnit XML for the run (run the tests through `gotestsum --junitfile` in `make` and CI) and the timeline, faults, role edges, workload gaps and verifier report as one JSON file per scenario
- [ ] 6.4 Add tiers selected by `SYNHA_E2E_TIER`: smoke (switchover, kill leader and promote, old leader returns) and full; add `make e2e-smoke` and `make e2e-full`, and keep `make e2e` as the full run
- [ ] 6.5 Make the pull-request job run the smoke tier on Docker and Podman, add a scheduled nightly run of the full tier, and upload the JUnit and JSON files and the logs for every scenario, not only on failure
- [ ] 6.6 Make `e2e-mixed` reliable on CI runners (it passes, but rootless Podman 4 sometimes cannot reach the Docker node's published ports), then remove `continue-on-error` and add it to the smoke tier
- [ ] 6.7 Record the full-run result for a commit where the release workflow can read it (a commit status named `e2e-full` plus the report artifact), and document how the release workflow of `release-packaging` consumes it
- [ ] 6.8 Fix defects in `manual-mode-failover` that the new scenarios expose, with a regression scenario for each
- [ ] 6.9 Document how to run the suite locally (including the guard), how to read a report, and how to add a scenario and map it to the fencing spec
