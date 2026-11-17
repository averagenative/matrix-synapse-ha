## 1. Environment

- [ ] 1.1 Create `test/chaos` Go package behind the `chaos` build tag with a shared environment type (up, down, per-run project names)
- [ ] 1.2 Write the site Compose template (Synapse, Postgres, agent) and the link network, with an empty third-site slot
- [ ] 1.3 Add test CA, internal DNS and Synapse configs so the cluster and the federation peer can federate inside the environment
- [ ] 1.4 Implement bootstrap: `init` on site A, `join` on site B, wait until streaming

## 2. Fault injection

- [ ] 2.1 Implement container faults: kill, pause and unpause, restart
- [ ] 2.2 Implement site stop and start (simulated power loss and boot)
- [ ] 2.3 Implement full link partition and heal
- [ ] 2.4 Implement the privileged helper for one-way partition, latency and loss
- [ ] 2.5 Give every fault an undo and register it for cleanup on test failure

## 3. Invariant monitor

- [ ] 3.1 Subscribe to Docker events and build Synapse run intervals per node
- [ ] 3.2 Collect agent audit logs of Postgres role changes and run the 100 ms recovery-state probe
- [ ] 3.3 Compute overlaps for Synapse and for writable Postgres; support declaring an expected, operator-forced violation
- [ ] 3.4 Compare Postgres timeline histories at scenario end
- [ ] 3.5 Self-test the monitor by deliberately running two Synapses and confirming it fails

## 4. Workload and verification

- [ ] 4.1 Implement the Matrix client workload: register, create room, numbered messages at a fixed rate, periodic media
- [ ] 4.2 Record acknowledgements with timestamps and compute the longest send gap
- [ ] 4.3 Implement the verifier against the final leader (messages and media)
- [ ] 4.4 Implement the federation peer and the two-way message check with a time limit

## 5. Scenarios

- [ ] 5.1 Planned switchover, and switchover aborted before the point of no return
- [ ] 5.2 Leader killed then promote; leader site stopped then promote
- [ ] 5.3 Old leader returns with the link up; old leader returns with the link down
- [ ] 5.4 Forced promote during a partition, then heal
- [ ] 5.5 Standby killed while the leader serves; agent killed on the leader; Synapse killed on the leader
- [ ] 5.6 Rejoin after divergence (rewind path and base-backup fallback)
- [ ] 5.7 Add a mapping file from `fencing` spec scenarios to harness scenarios and a test that fails when one is unmapped

## 6. Reporting and CI

- [ ] 6.1 Emit JUnit XML, timeline JSON, a text timeline chart and container logs per scenario
- [ ] 6.2 Add `make chaos-smoke` and `make chaos-full`
- [ ] 6.3 Add the pull-request smoke job and the nightly full job with artifact upload, each on Docker and on Podman
- [ ] 6.3a Add the mixed-engine scenario (one data node on Docker, one on Podman)
- [ ] 6.4 Record the latest full-run result where the release workflow can read it
- [ ] 6.5 Fix defects in `manual-mode-failover` that the scenarios expose, with a regression scenario for each
- [ ] 6.6 Document how to run the harness locally and how to add a scenario
