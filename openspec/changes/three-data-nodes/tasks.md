## 1. Agent: member list

- [ ] 1.1 Define the member record and store it in the coordination store under a cluster prefix
- [ ] 1.2 Replace single-peer fields in the agent with a member list; keep `peer.json` as the source in pair mode
- [ ] 1.3 Watch the member list and rebuild per-member state without restart
- [ ] 1.4 Tests for list changes during reconcile

## 2. Target choice and handover

- [ ] 2.1 Lag and health query across standbys via Patroni
- [ ] 2.2 `switchover --to` and automatic choice with printed rationale
- [ ] 2.3 Handover on persistent Synapse failure using the same choice
- [ ] 2.4 Report `nofailover` tags and withheld promotions in `status`
- [ ] 2.5 Unit tests for target choice, including ties and no eligible standby

## 3. Quorum commit

- [ ] 3.1 Bump the Patroni image to a quorum-capable version; report version in `status`
- [ ] 3.2 Patroni configuration for `synchronous_mode: quorum`, count and strict setting
- [ ] 3.3 Enable and disable on a running cluster; refuse with fewer than two standbys
- [ ] 3.4 Report acknowledging standbys, stalled writes and the off-guarantee state in `status`
- [ ] 3.5 Warn and confirm when a standby removal changes commit behaviour

## 4. File sync fan-out

- [ ] 4.1 One sync worker per standby with its own schedule, backoff and status
- [ ] 4.2 Per-target deletion safety and per-target credentials
- [ ] 4.3 Final sync to the chosen target on switchover; report failure on others without blocking
- [ ] 4.4 Report sync age per target at failover; convergence after unplanned failover
- [ ] 4.5 Tests with one target offline and one slow

## 5. Replication slots

- [ ] 5.1 Verify one slot per standby and report a missing one
- [ ] 5.2 Per-slot retention guard and `needs rebuild` state

## 6. Traffic backends

- [ ] 6.1 Proxy example configurations and docs for three backends
- [ ] 6.2 DNS backend per-node targets; withdraw previous leader's record
- [ ] 6.3 Tests for leadership moving between all three nodes

## 7. Membership operations

- [ ] 7.1 Resumable operation framework with persisted steps and pre-step quorum checks (reuse the `enable-auto` mechanism)
- [ ] 7.2 `join` into a running pair or pair + witness cluster, refusing manual mode
- [ ] 7.3 `witness convert` with capacity preflight
- [ ] 7.4 `remove-node` with leader and quorum refusals and confirmation
- [ ] 7.5 `replace-node` for an unreachable member
- [ ] 7.6 Placement warning for shared networks in `join`
- [ ] 7.7 `status` for all members, quorum and remaining fault tolerance

## 8. Chaos scenarios

- [ ] 8.1 Third data site in the harness, with independently impairable links
- [ ] 8.2 Each single node stopped; leader lost, rejoined, new leader lost
- [ ] 8.3 Two nodes down, return in each order
- [ ] 8.4 Partition isolating each node in turn
- [ ] 8.5 Quorum-commit failover under workload with zero-loss assertion
- [ ] 8.6 One standby offline, then both, with stall measurement and recovery
- [ ] 8.7 Switchover with and without `--to`
- [ ] 8.8 Join, witness convert, remove-node and replace-node under workload, including interruption and resume
- [ ] 8.9 Add the trio scenarios to the spec-to-scenario mapping check

## 9. Documentation

- [ ] 9.1 Trio guide: what it adds and what it does not, sizing, three failure domains
- [ ] 9.2 Quorum commit explained, with the stall trade-off and `strict`
- [ ] 9.3 Runbooks: pair + witness to trio, trio to pair + witness, replace a node, recover from lost quorum
- [ ] 9.4 Media divergence after unplanned failover and the object storage recommendation
- [ ] 9.5 Update the failure-modes table for trio
