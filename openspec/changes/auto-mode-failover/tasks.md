## 1. Images and deployment files

- [x] 1.1a Build the Postgres-with-Patroni image on the operator's own Postgres image (`make image-patroni`, built in CI)
- [ ] 1.1b Publish the Patroni image from CI (`images.yml` does not publish it yet)
- [x] 1.2 Write the etcd Compose service with WAN-tuned timeouts and TLS
- [x] 1.3a Write the witness compose file (etcd and minimal agent only)
- [ ] 1.3b Verify the witness on Docker and on rootless Podman
- [x] 1.4 Write the Patroni configuration template (lock timing, lag limit, synchronous option, watchdog, `C` collation bootstrap)

## 2. Coordination store

- [x] 2.1 Implement certificate issuance for etcd peers and clients at cluster setup, distributed through `join` and `witness init`
- [x] 2.2 Implement the etcd client wrapper: member health, quorum state, and the compare-and-swap epoch key
- [ ] 2.3 Tests for epoch increment under concurrent callers (in the etcd integration test, not yet run; see 9.9)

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
- [x] 5.4 Back off a failing Synapse start (D54): 5 s doubling to 60 s from the last attempt, reset by a passed health check, by the node no longer allowed to run Synapse and by a new epoch; never delays a stop or the release; `start_failures`/`next_start` in status, the problem text and the warning `synapse.start_backoff`. Whether failed starts should count toward the handover (5.1, D6) is open

## 6. CLI

- [x] 6.1 `synha witness init` with reachability checks and the placement warning
- [x] 6.2 `synha auto init`, `synha auto join` and `synha witness init`: pinned TLS enrolment (the CA pin that `auto init` prints) and one-time, per-node join tokens; `auto allow-enroll` mints new tokens; `auto bootstrap new` designates the node that creates a new cluster
- [x] 6.3 Migration as a per-node procedure instead of `enable-auto`: `auto bootstrap adopt` (checks the running primary, designates it), `auto check`, then `auto finish-migration`; documented in the README with a way back
- [x] 6.4 Settings carried over by `auto bootstrap adopt` (Postgres command-line options, written to `adopted-parameters.yaml`) and listed in its output; manual mode's slots ignored until `finish-migration`
- [x] 6.5 Auto-mode paths for `switchover`, `promote` and `rejoin`
- [x] 6.6 Extend `status` with coordination members, quorum, lock holder, lock timing and watchdog
- [x] 6.7 `switchover` (both modes) tries the final sync again when ssh could not resolve the peer's name for a temporary reason (`EAI_AGAIN`): at most 3 tries, 2 s apart, none started after 10 s; every other failure aborts at once (D55). End to end not run with it yet
- [x] 6.8 `status` with one site dark (D56): the peer asked alongside the reads; the probes of a member or peer that did not answer the previous status either cut short 1 s after the reads are done and the answers show quorum (`no answer within`, `no_answer_within`); the CLI's checks skip the members the agent reported unreachable and ask status and versions together. About 1 s + 6 RTT from the second call on, instead of about 9 s (witness) and 13 s (data node) at every call (derived, not measured end to end)

## 7. Chaos scenarios (three sites)

- [ ] 7.1 Enable the third site in the harness and bootstrap an auto-mode cluster
- [ ] 7.2 Leader site stopped; standby site stopped; witness stopped
- [ ] 7.3 Leader partitioned from both others; leader partitioned from the standby only; leader partitioned from the witness only
- [ ] 7.4 Two nodes down (no quorum); nodes return in each order
- [ ] 7.5 Patroni frozen on the leader (paused container) with and without the watchdog
- [ ] 7.6 Link latency and loss without failure: assert no leader flapping
- [ ] 7.7 Standby lagging beyond the limit when the leader dies, then operator `promote`
- [ ] 7.8 Persistent Synapse failure on the leader triggers handover
- [ ] 7.9 Per-node migration under workload (`auto bootstrap adopt`, convert the leader, convert the standby, `auto finish-migration`), including a missed designation and the way back
- [ ] 7.10 Add the auto-mode scenarios to the spec-to-scenario mapping check
- [ ] 7.11 SynapseStartBackoff (D54): the leader's Synapse killed at every start backs off 5/10/20/40 s with no handover and serves again at the same epoch (written, not run yet)

## 8. Documentation

- [x] 8.1 Three-site quickstart using a home server, a VPS and a witness VPS, including witness placement
- [ ] 8.2 How auto mode decides, what each timing setting does, and how to tune for a poor link
- [x] 8.3 Runbooks: migrate manual to auto and roll back (README), replace the witness, recover from lost quorum (`docs/auto-runbooks.md`)
- [ ] 8.4 Update the failure-modes table for auto mode

## 9. Setup hardening (second review)

- [x] 9.1 Start guard in the Patroni image: only a designated node creates or adopts the cluster (D25)
- [x] 9.2 Enrolment over TLS with a pinned CA and one-time, per-node join tokens; settings compared at enrolment (D26)
- [x] 9.3 Migration carry-over of Patroni command-line settings, `ignore_slots` for manual mode's slots, refusal of md5 password roles, SCRAM verifiers computed in synha (D27)
- [x] 9.4 etcd compaction and quota, `existing` cluster state, `auto member replace`, `rejoin` and `remove`, certificate directory mount (D28)
- [x] 9.5 `auto render`, `auto renew` and `auto init --force` semantics (D29)
- [x] 9.6 `auto check` and `status` additions: member list, cluster ID, alarms, database size, clocks, versions, files, roles, slots, certificate expiry (D30)
- [x] 9.7 Runbooks for automatic mode (`docs/auto-runbooks.md`)
- [x] 9.8 `SECURITY.md` and `CONTRIBUTING.md`
- [x] 9.9 Run the guard integration test (`internal/patroni/guard_integration_test.go`) and the etcd integration tests (`internal/auto/integration_test.go`, `etcd_repair_integration_test.go`) against containers
- [x] 9.12 Third review: `bootstrap restore` and `bootstrap new` refuse when the other data node cannot be asked, unless `--other-node-down`; one-transaction designation; the guard fails closed on malformed etcd replies and sets Patroni's cached `patroni.dynamic.json` aside on adoption; `auto member reset`, `auto ensure-roles`; hello and pre-token refusals behind the join token; no `auto check` row reports ok without having looked; agents remove a spent designation (D31)
- [x] 9.13 Migration, "Going back" and runbooks runnable as written from one working directory per node, with docker compose and podman-compose (`--force-recreate`, `engine rm`, `SYNHA_ETCD_IMAGE`) (D31)
- [ ] 9.14 Re-run the guard integration test after the third review's guard changes
- [ ] 9.10 An end-to-end run of the migration procedure
- [ ] 9.11 etcd role-based access control (not built; documented as a known limit)
- [x] 9.15 `auto member replace`: an add that a member refuses as "unhealthy cluster" goes to the next member that answers at once, and to all in turn every 2 s for up to a minute; the members are listed before each further try so that an add is never made twice; the client reports that refusal as not applied instead of "outcome unknown" (D55). End to end (EtcdMemberLosesData) not run with it yet
