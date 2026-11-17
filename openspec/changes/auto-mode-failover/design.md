## Context

Manual mode (`manual-mode-failover`) keeps the single-writer invariant by having a human decide. Automatic failover needs something that can tell "the other node is dead" from "I am cut off", which two nodes cannot do. A third voter fixes that. Patroni is the established tool for exactly this with Postgres, and because Synapse cannot create events without a writable database, **whoever holds the Postgres leader lock is the only node that can act as the homeserver**. The design ties Synapse to that lock.

Reference deployment: a home server, a VPS, and a small witness VPS in a different location from the first VPS, all on one private mesh network.

## Goals / Non-Goals

**Goals:**
- Lose any one of the three nodes and keep (or automatically regain) service, with no dual writer.
- Reuse Patroni and etcd unmodified; write only the glue.
- Migrate an existing manual-mode cluster without rebuilding the database.
- Keep manual mode fully supported for people without a third machine.

**Non-Goals:**
- More than two data nodes in this change. A third full data node in place of the witness is a planned extension (see Open Questions); nothing here should make it harder than necessary.
- Automatic failback to a preferred node (operators use `switchover`).
- Kubernetes, Consul or ZooKeeper as the coordination store.
- Workers and Redis.

## Decisions

### D1. Patroni owns Postgres; the agent follows
The agent's `patroni` provider polls the local Patroni REST API (default every second) and reports leader only when Patroni says this node is the running primary holding the leader lock. The agent never promotes or demotes Postgres in auto mode.
*Alternative:* implement election in the agent on etcd directly. Rejected: it means re-solving promotion safety, timeline handling and rejoin, which Patroni already does and has years of production exposure.

### D2. etcd on all three nodes
A three-member etcd cluster: one member beside each data node, one on the witness. Any two form a quorum. etcd's heartbeat and election timeouts are raised for WAN latency (defaults proposed: 500 ms and 5 s). Peer and client traffic use TLS with certificates issued by `synha` at cluster setup, in addition to the private link.
*Alternative:* a hosted coordination service. Adds an external dependency most self-hosters will not have.

### D3. The witness cannot lead
The witness runs etcd and a minimal agent for `status` and health only. It has no Postgres and no Synapse, so it cannot be elected. Its requirements are small (well under 1 GB RAM). Docs and `witness init` state the placement rule: it must not share a site, and should not share a datacenter, with either data node; otherwise one outage removes two voters.

### D4. Fencing in auto mode comes from the lock
- Patroni demotes Postgres when it cannot renew the leader lock within the TTL (proposed: `ttl` 30 s, `loop_wait` 10 s, `retry_timeout` 10 s), so an isolated leader's database becomes read-only before another node can take the lock.
- The agent stops Synapse as soon as Patroni stops reporting this node as the lock-holding primary, or when Patroni itself is unreachable. The Synapse stop timeout must be shorter than the margin Patroni leaves; configuration validation enforces this.
- The agent recommends and checks for a Linux watchdog (`softdog` at minimum) so a frozen Patroni cannot leave Postgres writable past the TTL.
- The manual-mode start confirmation is replaced: in auto mode a node starts Synapse only on Patroni's say-so, and `on_unconfirmed_start` does not apply.

### D5. Epoch in auto mode
The epoch stays the cross-cutting ordering used by traffic backends and `status`. A node that becomes leader increments an epoch key in etcd with a compare-and-swap before announcing. Migration seeds the key from the manual-mode epoch so it never goes backwards.

### D6. What triggers a failover
- Node or site loss, Postgres failure: Patroni handles it.
- Replica too far behind: Patroni's `maximum_lag_on_failover` prevents promoting a stale replica; the cluster then has no leader until the old one returns or an operator forces it. Default proposed: 16 MB, configurable.
- Synapse cannot be kept healthy on the leader although Postgres is fine: after a configurable number of failed restarts, and only if the standby is healthy and caught up, the agent requests a Patroni switchover. Can be disabled.
- Synchronous replication remains optional (`synchronous_mode`), with the same trade-off as in manual mode.

### D7. Existing commands in auto mode
- `switchover`: stop Synapse, final file sync, then Patroni's switchover API; zero loss.
- `promote`: Patroni's failover API, for when no automatic promotion is possible (for example lag over the limit); still demands confirmation.
- `rejoin`: normally unnecessary because Patroni rewinds and rejoins automatically; the command remains for forcing a rebuild.
- `status`: adds etcd member health, quorum state, lock holder, lock TTL and watchdog state.

### D8. File sync follows the leader
Media and config sync are unchanged, but direction now flips automatically with leadership. The new leader may be missing files uploaded in the last sync interval before an unplanned failover; this is reported after failover and documented. Shared object storage remains the recommended answer for deployments that cannot accept it.

### D9. Migration from manual mode (`synha enable-auto`)
1. Preflight: witness reachable, three-way connectivity, healthy streaming standby.
2. Bring up etcd on all three nodes; seed the epoch.
3. Convert the standby: stop Postgres, start it under Patroni adopting the existing data directory as a replica.
4. Convert the leader: stop Synapse and Postgres, start Postgres under Patroni adopting the existing data directory as primary and taking the lock, start Synapse. This is the outage, expected to be under a minute.
5. Switch both agents to the `patroni` provider and verify.
Each step is resumable, and steps 1 to 3 can be rolled back without downtime.

### D10. Postgres image
A thin image: the official `postgres` image plus Patroni and its etcd client, with the same major version the operator already runs. Published per supported Postgres major.

## Implementation decisions

These refine D1 to D10 now that manual mode exists. Where they differ from the text above, these win.

### D11. Mode is a configuration setting, and auto mode is a separate control loop
`mode: manual | auto | witness` in the node configuration, default `manual`. In `auto` the agent runs a different, much smaller reconcile loop and none of the manual-mode leadership operations:
1. Ask the local Patroni whether this node holds the leader lock and is a running primary.
2. If yes: make sure the cluster epoch names this node (D13), check Postgres is writable, start Synapse, announce to the traffic backend, push files to the other data node.
3. If no, or if Patroni does not answer: withdraw from the traffic backend and stop Synapse.
The Synapse gate, traffic backends, file sync, the persistent psql session and `status` are reused unchanged. The manual-mode fencing rules, `init`, `join`, and the manual `promote` and `switchover` paths are not used in auto mode.

### D12. One Postgres container per node; in auto mode it runs Patroni
The node's Postgres container uses the Patroni image (D10) built on the operator's own Postgres image, with `restart: unless-stopped`: Patroni must always run, and Patroni, not the engine, decides whether Postgres is a primary. The manual-mode rule that the engine must not restart Postgres does not apply in auto mode, and the agent's check for it is skipped. Synapse still has `restart: "no"` and is started only by the agent.

### D13. Cluster material, issued by the first node
The first data node's configuration lists all three members (`auto.members`: node ID, private address, role `data` or `witness`). `synha auto init` on that node creates a cluster CA, issues its own certificate, generates the replication, rewind and Patroni REST passwords, and writes into the configuration directory: the CA certificate, the node certificate and key, an environment file for the etcd container (static three-member bootstrap) and `patroni.yml`. The other data node runs `synha auto join`, and the witness runs `synha witness init`; both present the cluster token to the first node's agent, which checks the caller is a listed member and returns that member's certificate and the shared material. The CA key stays on the first node.
etcd uses mutual TLS for peers and clients with these certificates, in addition to the private link. etcd listens on the private address only.

### D14. Epoch and leader record in etcd
The key `/synha/<cluster>/leader` holds `{node, epoch}`. A node that finds itself holding the Patroni leader lock while the record names another node (or does not exist) writes `{self, epoch+1}` with a compare-and-swap on the key's revision, and only then starts Synapse and announces. The agent also persists role and epoch locally for `status` and for the traffic backend. Migration from manual mode seeds the record with the manual-mode epoch.

### D15. What stops Synapse
Postgres is the real fence: Patroni demotes it when it cannot renew the lock, before the lock can expire for the other side, and Synapse cannot write to a read-only database. On top of that the agent polls Patroni every second and stops Synapse as soon as Patroni stops reporting this node as the lock-holding running primary, or does not answer. Configuration validation rejects a Synapse stop timeout that does not fit inside `ttl - loop_wait - retry_timeout`.

### D16. Operations in auto mode
- `switchover`: stop Synapse, run a final file sync, ask Patroni for a switchover to the other data node; if Patroni refuses, the loop restarts Synapse here.
- `promote`: ask Patroni for a failover to this node, after confirmation; for when Patroni withheld promotion (lag over the limit).
- `rejoin`: ask Patroni to reinitialise this node's database from the leader.
- `init` and `join` refuse in auto mode and point to the `auto` commands.
- `status`: adds the etcd members and quorum, the lock holder, Patroni's view of both data nodes with lag, and the watchdog state.

### D17. The witness
The witness runs etcd and `synha` in `witness` mode: no engine socket, no Postgres, no Synapse, no file sync. Its agent serves `status` (its own etcd member, quorum, who leads) and nothing else.

### D18. Migration from manual mode is a per-node procedure, leader first
D9's single orchestrating command is replaced by a documented procedure, because the agent does not own the operator's compose file and cannot change a container's image.

Patroni adopts an existing data directory only on the node whose Postgres is the primary: with no cluster in etcd yet it records that database's system identifier and takes the lock, without running initdb. Started on a node whose Postgres runs as a replica, it refuses until the primary has done so. Patroni also creates roles only when it initialises a database itself, so on existing data the replication and rewind roles must exist first. The order is therefore:
1. etcd runs on all three nodes and `synha auto check` reports quorum.
2. On the leader, `synha auto init` creates the cluster material and, with Postgres still running, the rewind role.
3. Convert the leader: stop Synapse and Postgres, switch the Postgres service to the Patroni image, set `mode: auto`, start it. Patroni adopts the data directory and takes the lock, and the agent starts Synapse. This is the outage, about a minute.
4. Convert the standby: stop its Postgres, switch, start. Patroni joins it as a replica of the same system.
Between steps 3 and 4 the cluster has a leader and no replica. Patroni rewrites `pg_hba.conf` from its configuration and moves `postgresql.conf` aside as a base file; going back to manual mode means starting the plain Postgres image again and re-running the manual `init`, which re-applies its settings.

### D19. First deliverable
In order: the packages (`pki`, `etcdgw`, `patroni`) and the image; the auto loop, `auto init`, `auto join`, `witness init`, `status`; a three-site end-to-end suite that takes down the leader, the standby and the witness in turn and partitions the leader; then `switchover`, `promote`, `rejoin`, the migration procedure and the handover on persistent Synapse failure. The watchdog is reported in `status` but not required.

## Risks / Trade-offs

- **Witness shares a failure domain with a data node** → One outage removes quorum from the surviving node and service stops. Mitigation: placement rule in docs and in `witness init`, which warns when the witness and a data node have addresses in the same network.
- **WAN instability causes leader flapping** → Mitigation: conservative timeouts, `maximum_lag_on_failover`, chaos scenarios with latency and loss, guidance on tuning.
- **Home connection drops for a minute** → Leadership moves to the VPS and stays there (no failback). This is correct but may surprise; documented, with `switchover` to move back.
- **Unplanned failover with async replication loses recent writes and recent media** → Same caveat as manual mode, now happening without a human. Mitigation: synchronous option, lag limit, post-failover report of the lag at the time.
- **Watchdog needs device access** → A container needs `/dev/watchdog` passed in, which rootless Podman cannot do without extra setup. Mitigation: documented per engine; `status` reports when the watchdog is unavailable.
- **More moving parts (Patroni, etcd, certificates)** → Mitigation: `status` covers all of them; generated configuration; manual mode remains for those who want less.
- **Patroni rewrites Postgres configuration** → Operator customisations must move into Patroni's configuration; `enable-auto` imports existing non-default settings and lists what it could not carry over.

## Migration Plan

New clusters: `init --mode auto`, `join`, `witness init`. Existing manual clusters: `enable-auto` as in D9. Rollback from auto to manual: stop Patroni on the standby then the leader, restart Postgres directly with the manual replication settings, switch providers; documented as a runbook, not automated in this change.

## Open Questions

- **Third data node instead of a witness.** Requested by the first deployer. It keeps a standby after one node is lost and offers a choice of failover target, but does not raise the number of failures tolerated (still one of three), and it needs a third machine sized for Synapse and Postgres. Patroni and etcd already handle N members. What assumes exactly one peer today, and would need generalising: the peer registry, file sync fan-out, replication slot upkeep, the switchover target choice, and the manual-mode fencing rules. Design the auto-mode agent pieces around a peer list of length one so this is an extension, not a rewrite.

- Default for Synapse-failure handover: on or off?
- Should the witness be allowed to double as the reverse proxy for the `proxy` backend? Convenient, but it makes the witness a traffic single point of failure.
- Is `softdog` acceptable as the documented minimum, given hardware watchdogs are rare on home servers and VPSs?
