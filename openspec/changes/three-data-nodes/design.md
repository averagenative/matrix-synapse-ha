## Context

`auto-mode-failover` gives automatic failover with two data nodes and a data-less witness. Its Open Questions list a third data node in place of the witness and name what assumes one peer: the peer registry, file sync fan-out, replication slot upkeep, the switchover target choice and the manual-mode fencing rules. This change does that work.

Patroni and etcd already handle any number of members, so most of the change is in the agent and CLI, not in the coordination layer. Whoever holds the Patroni leader lock is still the only node that may run Synapse (auto-mode D4); nothing here changes that.

What it is worth. With three etcd members any two form a quorum, exactly as with a witness, so the number of simultaneous failures tolerated is still one. The gains are:
1. After one node is lost, two data nodes remain, both able to lead, both with a full copy. The cluster can fail over again between them while the first node is repaired.
2. Patroni can choose the most up-to-date of two replicas instead of the only one.
3. Quorum commit (D3) becomes possible.

Reference deployment: three nodes in three places, for example a home server and two VPSs at different providers.

## Goals / Non-Goals

**Goals:**
- Three data nodes, automatic failover, one running Synapse, no dual writer.
- A standby remains after one node is lost.
- Zero-loss failover with commits waiting for any one of two standbys.
- Add, convert, remove and replace nodes in a running cluster without losing quorum.
- Reuse auto mode's Patroni, etcd and fencing unchanged.

**Non-Goals:**
- More than three data nodes.
- Trio in manual mode. Without a quorum there is no safe automatic choice, and a three-node manual cluster adds a peer list with none of the benefits.
- Read scaling, or Synapse workers on standbys. Standbys run no Synapse.
- Automatic failback.
- Raising the number of failures tolerated.

## Decisions

### D1. Member list from the coordination store
Pair mode keeps `peer.json` (manual-mode D14). In trio the member list lives in etcd under a cluster prefix: node ID, API address, Postgres address, sync target, sync public key, sshd host key, and role (`data` or `witness`). Each agent watches it and rebuilds its view of "other members" from it. The agent code takes a list everywhere; in pair mode the list has length one and is read from `peer.json`.
*Alternative:* each node keeps a full copy of `peer.json` entries. Rejected: three copies drift, and every join would have to reach every node.

### D2. Which standby takes over
- Automatic failover: Patroni picks. It already promotes the replica with the highest received WAL position among those within `maximum_lag_on_failover`; the agent adds nothing. Ties are broken by Patroni's own rule. A node tagged `nofailover` is never chosen; `status` shows the tag.
- `switchover --to <node>`: the target must be a healthy standby within `switchover_max_lag_bytes`; otherwise refused with the reason.
- `switchover` without `--to`: the agent asks Patroni for each standby's lag, picks the smallest that is healthy, and prints the choice before acting.
- Handover on persistent Synapse failure (auto-mode D6): same selection as `switchover` without `--to`, among healthy standbys; none eligible means no handover.

### D3. Quorum commit
With `quorum_commit.enabled`, Patroni runs `synchronous_mode: quorum` with `synchronous_node_count: 1`, which Patroni expresses to Postgres as `synchronous_standby_names = ANY 1 (a, b)`. A commit returns when either standby has flushed it. Consequences:
- Any acknowledged commit is on at least two nodes. After a failover Patroni promotes a node that has all of them, so no acknowledged write is lost.
- One standby down or slow does not stall writes. Added commit latency is the round trip to the faster standby, not the slower.
- If both standbys are unreachable for replication, behaviour depends on `quorum_commit.strict` (default true): writes stall until one returns, because the guarantee cannot be kept. With `strict: false` Patroni falls back to asynchronous commit and `status` reports that the guarantee is off. Operators choose between availability and zero loss; the default favours the second.
- Most of the time both standbys unreachable also means etcd quorum is gone, and the leader stops anyway. The stall case is chiefly Postgres or replication-network trouble while etcd is healthy.
*Alternative:* classic `synchronous_mode` naming one standby. This is what a pair has: unreachable standby, stalled writes, and a failover target fixed in advance. Quorum commit removes both.
*Alternative:* `synchronous_node_count: 2` (wait for both). Rejected as the default: it stalls on one slow node and offers no more failover safety than `ANY 1` when only one node can be lost.

### D4. File sync fans out
The leader's sync loop runs one worker per standby. Each has its own interval timer, state (last success, last error, bytes behind, files pending) and backoff. A slow or offline target never delays another. Config and signing key go first on every cycle, per target (unchanged rule). Deletion safety applies per target. On switchover the final sync must succeed to the chosen target; the other target is attempted and its failure is reported but does not block. Leaving it behind is safe, because the new leader's next cycle brings it up to date.

### D5. Replication slots
The leader keeps one physical slot per standby. Patroni manages slots for members it knows; the agent only verifies them and reports a missing one in `status`. Slot retention on a long-offline standby can fill the leader's disk; the existing `max_slot_wal_keep_size` guard applies per slot, and a standby that exceeds it is marked `needs rebuild` in `status`.

### D6. Media divergence after unplanned failover (known limit)
Files are pushed asynchronously, so after an unplanned failover the new leader may lack media uploaded since its last successful sync, and the two standbys may each hold files the other lacks. The new leader's next cycle makes the remaining standby match it, including deleting files the new leader does not have, within the existing max-delete limit. A cycle over the limit aborts and is reported, as in manual mode. Files that existed only on the lost node stay lost, or return if that node comes back and the operator copies them manually; `status` reports the sync age of each target at failover. Shared object storage remains the recommendation where this matters. Quorum commit protects the database, not the media store.

### D7. Traffic backends with three leaders
- Proxy backend: three backends, each health-checked on the agent's leader endpoint (the epoch header rule is unchanged). Example configurations list three.
- DNS backend: one target per node; the announce publishes the leader's record and withdraw removes it. Nothing in the record format assumes two nodes.

### D8. Sizing and placement
Every node needs capacity for Synapse, Postgres and the media store, since any may lead. That is a real cost over a witness. Three separate failure domains: two nodes sharing a site or provider region mean one outage removes two voters, as with a witness in D3 of auto mode. `join` and `init` warn on shared networks. The leader streams WAL and media to two targets, so its outbound traffic is about double.

### D9. Membership changes
All run inside the agent as resumable operations with persisted steps, like `enable-auto`. etcd membership changes one member at a time, and each step first checks that the cluster will still have quorum and that all remaining members are healthy.

**Add a third data node** (`synha join` against a pair or pair + witness cluster): preflight (leader healthy, quorum, new node reachable by all members, capacity). A manual-mode pair must first run `enable-auto`, since trio requires auto mode. Then: register the member, add the etcd member as a learner, promote it once synced, base-backup Postgres from the leader and start under Patroni, install keys, create the slot, start the sync worker. The cluster remains available throughout. For a pair + witness cluster this makes four etcd members until the witness is removed: quorum is 3 of 4, so the cluster tolerates one failure still.

**Witness to data node** (`synha witness convert`, run on the witness machine). Decision: convert in place. The machine already has an etcd member with credentials and sits in the member list, so the etcd membership does not change at all and quorum is never touched. Remove-and-rejoin on the same machine would pass through two etcd members, which tolerate no failure, and doing it by joining a new machine first needs a fourth host. Conversion adds Postgres, Patroni, the agent's data roles and the sidecar, and flips the member's role to `data`. Preflight checks the machine has the capacity and warns if it was sized as a witness. Cost: one more command to build and test.

**Remove a data node** (`synha remove-node <node>`): refuses if it is the leader (switch over first), if removal would leave fewer than two data nodes plus quorum, or if the cluster is unhealthy. Removes the Patroni member, slot, sync worker and etcd member in that order. Result is a pair + witness cluster if a witness exists, otherwise the node count drops below trio and the command says the cluster is then a two-node cluster with no fault tolerance and requires confirmation.

**Replace a failed node** (`synha replace-node <old>`, run on the new machine): removes the dead member from etcd (the only case where a member is removed while unreachable; allowed only if the remaining two form a quorum) and then joins the new machine as in the add flow. Between the two steps the cluster has two members and no spare fault tolerance; the command says so.

### D10. Defaults
`init --mode trio` is not offered; a trio starts as a pair (auto mode, with witness or after `enable-auto`) and grows with `join`, or begins with `init --mode auto` followed by two `join`s. Quorum commit defaults to on in a trio (see Open Questions). A trio with a fourth, data-less witness is not supported: it adds a member that does not change the quorum arithmetic usefully (four members need three for quorum, still tolerating one failure) and a machine to maintain.

## Risks / Trade-offs

- **Cost without more fault tolerance** → A third full machine does not allow two failures. Mitigation: the proposal, docs and `status` say so; pair + witness remains the cheaper choice for those who only want one-failure tolerance.
- **Quorum commit stalls writes when both standbys are unreachable but etcd is up** → Mitigation: `strict` setting, `status` shows commit state, chaos scenario.
- **Standbys differ in media after failover** → Mitigation: D6, post-failover sync report, object storage recommendation.
- **Membership change mistakes break quorum** → Mitigation: each step checks quorum first, one etcd member at a time, resumable, chaos coverage.
- **Resource use on three machines and doubled outbound traffic** → Mitigation: sizing guidance, per-target sync bandwidth limit.
- **Slot retention on an offline standby fills the leader disk** → Mitigation: D5.
- **Patroni 4.0 dependency** → Mitigation: pinned in the image; quorum commit is the only feature requiring it, and `status` reports the version.

## Migration Plan

Pair + witness to trio: `witness convert` (or `join` a new machine, then `remove-node` the witness). Manual pair to trio: `enable-auto`, then add. Trio back to pair + witness: `remove-node` the third node and add a witness; documented as a runbook. Rollback of a failed add is the resume or abort of the operation, which leaves the member list as it was.

## Open Questions

- **Convert in place or remove-and-join for the witness.** Decided as convert in place (D9). Reconsider if the command proves hard to make safe.
- **Fourth data-less witness in a trio.** Not supported (D10). Revisit only if someone needs two-failure tolerance, which would need five members and is out of scope.
- **Quorum commit default in a trio.** Proposed on, with `strict` true. The cost is commit latency equal to the nearer standby's round trip, which across a WAN is tens of milliseconds per write. Off by default would match auto mode but gives up the main reason to run a trio.
- Should `switchover` without `--to` prefer a node in a different failure domain from the current leader? Not applicable with three separate domains, so left out for now.
