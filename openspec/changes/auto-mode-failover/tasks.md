## 1. Images and deployment files

- [ ] 1.1 Build the Postgres-with-Patroni image per supported Postgres major, and publish it in CI
- [ ] 1.2 Write the etcd Compose service with WAN-tuned timeouts and TLS
- [ ] 1.3 Write the witness compose file (etcd and minimal agent only), verified on Docker and on rootless Podman
- [ ] 1.4 Write the Patroni configuration template (lock timing, lag limit, synchronous option, watchdog, `C` collation bootstrap)

## 2. Coordination store

- [ ] 2.1 Implement certificate issuance for etcd peers and clients at cluster setup, distributed through `join` and `witness init`
- [ ] 2.2 Implement the etcd client wrapper: member health, quorum state, and the compare-and-swap epoch key
- [ ] 2.3 Tests for epoch increment under concurrent callers

## 3. Patroni leadership provider

- [ ] 3.1 Implement the Patroni REST client (role, lock holder, lag, switchover and failover requests)
- [ ] 3.2 Implement the `patroni` provider behind `leadership.Provider`, reporting not-leader when Patroni is unreachable
- [ ] 3.3 Make the agent skip its own Postgres control when the provider is `patroni`
- [ ] 3.4 Increment the epoch on becoming leader, before announcing
- [ ] 3.5 Unit tests against a fake Patroni API for every provider scenario

## 4. Auto-mode fencing

- [ ] 4.1 Stop Synapse on lock loss or Patroni unreachability, and verify the stop completes
- [ ] 4.2 Validate that the Synapse stop timeout fits the lock timing margin; reject otherwise
- [ ] 4.3 Implement the watchdog check and its `status` warning
- [ ] 4.4 Disable `on_unconfirmed_start` and force-start in auto mode with clear refusals

## 5. Failure handling

- [ ] 5.1 Implement handover on persistent Synapse failure with its standby-health preconditions and on/off setting
- [ ] 5.2 Report withheld promotion (lag over limit) and loss of quorum in `status`
- [ ] 5.3 Make file sync direction follow leadership changes automatically and report the sync age at failover

## 6. CLI

- [ ] 6.1 `synha witness init` with reachability checks and the placement warning
- [ ] 6.2 `synha init --mode auto` and `join` for auto-mode clusters
- [ ] 6.3 `synha enable-auto`: preflight, etcd bring-up, epoch seed, convert standby, convert leader, switch providers; resumable
- [ ] 6.4 Import existing non-default Postgres settings into Patroni's configuration during migration and list what was not carried over
- [ ] 6.5 Auto-mode paths for `switchover`, `promote` and `rejoin`
- [ ] 6.6 Extend `status` with coordination members, quorum, lock holder, lock timing and watchdog

## 7. Chaos scenarios (three sites)

- [ ] 7.1 Enable the third site in the harness and bootstrap an auto-mode cluster
- [ ] 7.2 Leader site stopped; standby site stopped; witness stopped
- [ ] 7.3 Leader partitioned from both others; leader partitioned from the standby only; leader partitioned from the witness only
- [ ] 7.4 Two nodes down (no quorum); nodes return in each order
- [ ] 7.5 Patroni frozen on the leader (paused container) with and without the watchdog
- [ ] 7.6 Link latency and loss without failure: assert no leader flapping
- [ ] 7.7 Standby lagging beyond the limit when the leader dies, then operator `promote`
- [ ] 7.8 Persistent Synapse failure on the leader triggers handover
- [ ] 7.9 `enable-auto` migration under workload, including interruption and resume
- [ ] 7.10 Add the auto-mode scenarios to the spec-to-scenario mapping check

## 8. Documentation

- [ ] 8.1 Three-site quickstart using a home server, a VPS and a witness VPS, including witness placement
- [ ] 8.2 How auto mode decides, what each timing setting does, and how to tune for a poor link
- [ ] 8.3 Runbooks: migrate manual to auto, roll back auto to manual, replace the witness, recover from lost quorum
- [ ] 8.4 Update the failure-modes table for auto mode
