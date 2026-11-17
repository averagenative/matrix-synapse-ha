## Why

Pair + witness survives the loss of any one node, but while a data node is down the cluster has no standby: a second problem during the repair means an outage, and recovery means rebuilding the standby from scratch. A third data node keeps a standby after one failure. It also lets the cluster promote the most up-to-date of two replicas and make commits wait for either of two standbys, so zero-loss failover no longer depends on one particular standby being reachable.

## What Changes

- Add a third deployment mode, **trio**: three data nodes, automatic failover. All three run etcd, Postgres under Patroni, the agent and the sync sidecar. Exactly one runs Synapse. The single-writer invariant and lock-based fencing from auto mode are unchanged.
- State plainly what trio does not add: it still tolerates one failure automatically. With two nodes down there is no quorum and the survivor stops. Trio is not a fault-tolerance upgrade over pair + witness; it is a redundancy and data-safety upgrade.
- Generalise "exactly one peer" to a member list: the cluster's members are learned from the coordination store, not from `peer.json`.
- Promote the most caught-up healthy standby on failure, and let `switchover` take `--to <node>`.
- Add quorum commit as its own capability: with two standbys, commits wait for any one of them (Patroni quorum `synchronous_mode`, `ANY 1`), giving zero-loss failover without the write stalls a two-node synchronous pair suffers when its only standby is unreachable.
- Fan file sync out from the leader to every standby, with independent per-target status.
- Make the handover on persistent Synapse failure pick a healthy target; make both traffic backends handle three possible leaders.
- Add membership operations: `join` adds a third data node to a running pair or pair + witness cluster, `witness convert` turns a witness into a data node, `remove-node` and `replace-node` change membership. Each keeps quorum and is resumable.
- Add chaos scenarios for three data nodes, and sizing and placement guidance.
- Depends on `auto-mode-failover` and `chaos-harness`. Not available in manual mode. Works with either traffic backend.

## Capabilities

### New Capabilities
- `multi-standby`: Member list, most-caught-up promotion, target choice, trio availability, and membership changes.
- `quorum-commit`: Quorum synchronous commit across two standbys, its stall behaviour and its reporting.

### Modified Capabilities
These capabilities exist only in earlier changes that are not archived, so each gets new requirements under new names rather than modified ones.
- `cli`: `--to`, all-member `status`, `join` into a running cluster, `witness convert`, `remove-node`, `replace-node`.
- `media-config-sync`: fan-out to several targets with independent status; convergence after unplanned failover.
- `traffic-switching`: three possible leaders for the proxy and DNS backends.
- `witness`: conversion of a witness into a data node.
- `chaos-harness`: a third data site and the trio scenario catalogue.

## Impact

- The agent's peer handling (`peer.json`, single sync target, single replication slot) becomes a member list. In pair mode `peer.json` stays as is.
- Patroni 4.0 or later is required for quorum commit; the Postgres image from `auto-mode-failover` is bumped accordingly.
- Replication and media traffic go to two targets, so the leader's outbound bandwidth roughly doubles.
- A third machine sized for Synapse, Postgres and the media store, in its own failure domain.
- Media and file state on the two standbys can differ after an unplanned failover (see design D6).
