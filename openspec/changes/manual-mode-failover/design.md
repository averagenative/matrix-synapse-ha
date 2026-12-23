## Context

A Matrix homeserver name maps to exactly one signing identity and one event history. Two Synapse processes serving the same server name at once produce conflicting, signed room histories that other servers treat as a broken or hostile server. Every design choice here is therefore subordinate to one invariant: **at most one node runs Synapse and has a writable Postgres primary at any time.**

The target user runs single-process Synapse and Postgres in containers (Docker or Podman, usually with a compose file) on one machine and has a second machine elsewhere (a VPS, a second home server). The two machines share a private link. There is no third machine in this change, so there is no quorum and no safe automatic election; a human decides when to fail over.

The repository is empty. Later changes add a chaos harness, a DNS traffic backend, and an automatic mode built on Patroni and etcd. Interfaces defined here must accommodate those without rework.

## Goals / Non-Goals

**Goals:**
- A two-node deployment where the standby is seconds behind and can be promoted with one command.
- A planned switchover that loses no data.
- The single-writer invariant holds across crashes, reboots, partitions and operator mistakes, short of an explicit `--force`.
- Adopt an existing Compose-based Synapse with minimal change.
- Interfaces (`leadership.Provider`, `traffic.Backend`) that the Patroni provider and DNS backend can implement later.

**Non-Goals:**
- Automatic failover, leader election, witness nodes.
- Workers, Redis, bridges, MAS, TURN, Kubernetes.
- Managing the private link, TLS certificates for the public endpoint, or DNS.
- The chaos harness (specified in the next change, though code here is written to be testable by it).

## Decisions

### D1. One Go binary for agent and CLI
`synha agent` runs the reconcile loop; other subcommands talk to the local agent over a Unix socket. Go gives a static binary, a mature Docker client, and (later) etcd and libdns clients.
*Alternatives:* Python (heavier to distribute, weaker for a long-running supervisor); shell scripts (untestable state machine).

### D2. Leadership is durable state plus an epoch
Each node persists `{node_id, role, epoch}` in `/var/lib/synha/state.json`, written with write-to-temp, fsync, rename. Roles are `leader`, `standby`, `demoting` and `uninitialized`. The epoch increases by one on every leadership change, and the node with the highest epoch that claims `leader` is the legitimate leader.
The `leadership.Provider` interface exposes `Current() (role, epoch)`, `Watch()`, and is the only source the gate consults. The `manual` provider changes state only through operator commands and through self-demotion on seeing a higher epoch.
*Alternative:* derive leadership from Postgres (`pg_is_in_recovery()`). Rejected: Postgres role is an effect of leadership, not its record, and it cannot express `demoting` or carry an epoch.

### D3. Reconcile loop with a fixed ordering
The agent converges the node to its role on every tick and on every state change:
- Becoming leader: confirm fence, then Postgres primary, then start Synapse, then announce to the traffic backend, then start sync push.
- Leaving leadership: persist `demoting` (never leader, so a crash from here on cannot resurrect leadership), stop announcing, stop Synapse (graceful, then kill after a timeout), make Postgres non-writable, then reconfigure it as a replica and persist `standby`.
Synapse is always the last thing up and the first thing down.

### D4. The agent owns the Synapse container lifecycle
The Synapse Compose service must have `restart: "no"`. The agent starts and stops the existing container through the Docker API, identified by a configured container name or label (see D12). `synha init` refuses to proceed if the restart policy is anything else. It only checks: it never edits the operator's compose file, and prints the exact change needed instead. While leader, the agent polls Synapse's `/health` and restarts it in place on failure; it never fails over on its own. Before every start it writes Synapse's sequences to the WAL, unchanged, and then the start token; a failed write refuses the start (auto-mode design D38: a promoted standby's sequences are logged ahead of the old primary's pages, and Synapse reads its stream positions from them).
*Alternative:* have the agent create the container itself from a template. Rejected: operators already have a Compose file with volumes, networks and labels they understand.

### D5. Manual-mode fencing rules
1. **Boot and agent restart:** a node whose state says `leader` must confirm before starting Synapse that no higher epoch exists. It asks the peer agent and reads the traffic backend's leader record. If any source shows a higher epoch, it demotes itself. If no source can be read, it stays down and reports why. The `fencing.on_unconfirmed_start` setting (default `stay-down`, alternative `start`) lets single-site-biased operators choose availability instead.
2. **Running leader:** it keeps serving when the peer is unreachable (otherwise a standby failure would take the service down). It polls the peer and the leader record, and the moment it observes a higher epoch it stops Synapse and demotes.
3. **Promotion:** `synha promote` first tries to reach the old leader and demote it. If the old leader is unreachable, the operator must confirm that it is down (interactive prompt or `--confirm-old-leader-down`). The human is the fence in manual mode; the rules above limit the damage if the human is wrong.
4. **`demoting` is never leader.** A node that crashes mid-switchover comes back not serving.

With the `proxy` backend the leader record is simply the peer's own claim, so rule 1 reduces to the peer check. The DNS backend (later change) adds an independent record.

### D6. Plain streaming replication driven by the agent
The agent runs Postgres operations through the Docker API against the operator's Postgres container:
- **Prerequisites** applied by `init`: `wal_level=replica`, `wal_log_hints=on` (or data checksums), `max_wal_senders`, `hot_standby=on`, a replication role, a `pg_hba.conf` entry for the peer, a physical replication slot per standby, and `max_slot_wal_keep_size` so a dead standby cannot fill the leader's disk.
- **Join:** `pg_basebackup` from the leader into an empty data directory, write `standby.signal` and `primary_conninfo`.
- **Promote:** `SELECT pg_promote()` and wait for `pg_is_in_recovery()` to be false.
- **Rejoin:** stop Postgres, `pg_rewind` against the new leader, fall back to a fresh base backup if rewind fails, start as a replica.
- **Synchronous option:** `replication.synchronous: true` sets `synchronous_standby_names`; the trade-off (writes stall when the standby is unreachable) is documented and surfaced in `status`.
The database must be `UTF8` with `C` collation, which Synapse already requires; `init` verifies it.
*Alternative:* Patroni in both modes. Rejected: Patroni needs a DCS with quorum, and a two-member etcd loses quorum when either node dies, which makes Patroni demote the healthy primary. Patroni arrives with the witness in the auto-mode change.

### D7. Switchover ordering guarantees zero loss and no dual leader
1. Preflight: peer reachable, replica streaming, lag below threshold.
2. Leader stops Synapse.
3. Leader runs a final media and config sync.
4. Wait until the replica's replay LSN equals the leader's flush LSN.
5. Leader persists `demoting` and stops accepting writes (Postgres set read-only, then stopped).
6. Peer promotes Postgres, persists `leader` at epoch N+1, starts Synapse, announces.
7. Old leader reconfigures as a replica and persists `standby` at epoch N+1.
A crash at any step leaves zero or one leaders, never two. Steps before 5 are aborted by restarting Synapse on the original leader.

### D8. File sync with rsync over SSH
The leader pushes on an interval (default 30 s) and on demand:
- media store (large; `--archive --delete-after`, with a deletion safety limit),
- signing key, `homeserver.yaml`, log config, appservice registration files (small; synced first).
rsync and SSH run inside containers: the leader's agent image carries the client, and the standby runs a small sshd sidecar container that mounts only the synced directories and accepts only a restricted rsync command. `synha join` generates the dedicated key pair. The host's own sshd is never touched. Because both nodes use identical Compose service names, `homeserver.yaml` is byte-identical on both.
*Alternatives:* S3-compatible shared storage via `synapse-s3-storage-provider` (documented as the option for large media stores, not built here); a custom transfer protocol in the agent (more code and more risk than rsync).

### D9. Traffic backend interface
```
Announce(ctx, leaderNodeID, epoch) error
ReadLeader(ctx) (nodeID, epoch, error)
```
The `proxy` backend implements `Announce` as a no-op beyond exposing `GET /leader` on each agent (200 with `X-Synha-Epoch` when leader, 503 otherwise). A reverse proxy health-checks both nodes and routes to the one returning 200. Example HAProxy and Caddy configs ship in `deploy/proxy`.

### D10. Inter-agent API
HTTP on the private link only, bound to a configured address, authenticated with a shared cluster token generated by `init` and supplied to `join`. Endpoints: `GET /v1/state`, `POST /v1/demote`, `POST /v1/switchover/*` steps, `GET /leader` (unauthenticated, read-only).
*Alternative:* mTLS. Deferred: the link is already encrypted, and a token keeps `join` to one copy-paste.

### D11. Configuration
One YAML file per node (`/etc/synha/config.yaml`): node ID, peer address, cluster token path, Compose project and service names for Synapse and Postgres, paths to sync, replication and fencing settings, traffic backend selection. `synha init` and `synha join` generate it.

### D12. Container runtime: Docker and Podman behind one interface
A `runtime` interface (find, inspect, start, stop with timeout, kill, exec, run one-shot, events) has two drivers. Both use the Docker-compatible HTTP API, which Podman also serves (`podman system service`); the Podman driver handles the socket location (rootful `/run/podman/podman.sock`, rootless `$XDG_RUNTIME_DIR/podman/podman.sock`) and behavioural differences. The driver is chosen by configuration or by probing sockets.
- **Container-first:** the agent ships as an image and every helper operation (base backup, rewind, rsync, sshd) runs in a container, so a host needs only the engine. Operators run commands with `docker exec` or `podman exec` into the agent container; a small wrapper script makes that `synha ...`. A static host binary is also published.
- **Finding containers:** by configured name or label. Compose tools differ in the labels they set, so the agent does not rely on them.
- **"Only the agent starts Synapse" per engine:** the container's restart policy must be `no`. On Podman the agent additionally checks that the container is not set to be started at boot by Podman's restart service.
- **Portable compose files:** no engine-specific features, fully qualified image names, and SELinux volume labels (`:Z` for private volumes, `:z` for shared ones) so they run on Fedora-family hosts with SELinux enforcing.
- **Rootless Podman:** supported for manual mode. User lingering must be enabled so containers and the API socket survive logout; `init` checks this.
*Alternatives:* Docker only (excludes Fedora and RHEL-family self-hosters, and one of the reference nodes); Podman's native API through its Go bindings (a large dependency for little gain over the compatible API); managing systemd Quadlet units (deferred).

### D13. Agent structure and the reconcile loop
One long-running `synha agent` process per node owns all state. Every operator command is a request to it over the control socket, so two processes never change the node at once. A single mutex serialises reconcile ticks and operations; an operation in progress suspends reconciliation.

**Hands-off until initialised.** A node with no state file has never been in a cluster. The agent there takes no action on any container, so installing the agent on a working server does not disturb it before `init`. A node whose state file exists but is unusable is treated as possibly a former member: Synapse is kept down.

Each tick (default 2 s, and on every leadership change), by role:
- **leader:** observe the peer and the leader record (at most once per `fencing.poll_interval`; results are cached). A leader at epoch 1 with no registered peer has nobody to ask and serves. Otherwise, if Synapse is not running and this agent process has not yet confirmed leadership in the current epoch, apply the start check; else the running check. On *demote*: self-demote (below). Otherwise make sure Postgres is up and primary (start it; if it is still in recovery after an interrupted promotion, promote it), reconcile the gate with (leader, fence passed, Postgres writable), announce to the traffic backend once Synapse has passed a health check, keep announcing through fewer than `synapse.health_failures` failed checks in a row since the last pass, and withdraw at once when Synapse is not running or is restarted (auto-mode D48 gives the rule and the reasons; the gate's `Routable` is what the announcement and `GET /leader` follow), keep the standby's replication slot in place, and turn synchronous replication on when configured and the standby is streaming (never off automatically).
- **standby:** withdraw, keep Synapse down, adopt a higher epoch seen on the peer, keep Postgres running as a replica. A standby whose Postgres is not in recovery is an anomaly: stop Postgres and warn.
- **demoting:** withdraw, keep Synapse down, stop Postgres if it is still a writable primary. The node stays `demoting` until `rejoin` or `promote`.
- **self-demotion:** `Observe(higherEpoch)` persists `demoting` first, then the gate stops Synapse, then Postgres is stopped.

File sync runs in its own loop and pushes only while the node is leader, the fence has passed, no operation has paused it, and a peer is known.

### D14. Peer registry
What a node knows about its peer (node ID, API address, Postgres address, sync target, sync public key, sshd host key) is learned at `join` and stored in `peer.json` in the state directory, not in the operator's configuration file. `peer.address` in the configuration is only the bootstrap address for `join`.

### D15. Operations
All run inside the agent. Destructive ones require `confirm: true` in the request; the CLI sets it after prompting or from a flag.

**init** (uninitialised node): check the engine, find both containers, check that nothing else auto-starts Synapse, check Postgres prerequisites; stop if any is unfixable. Generate the cluster token, replication password and sync key pair if absent, and the sync sentinel. The node configuration file itself is written by the operator from the shipped example, because the agent needs it before it can start; `init` validates it. Apply fixable prerequisites; if a restart is needed, require confirmation, then stop Synapse, restart Postgres and re-check. Persist `leader`, epoch 1. Reconciliation then starts Synapse.

**join** (uninitialised node; needs the leader's address and the token): read the leader's state (must be leader); register with it (`POST /v1/join`: this node's ID, addresses, sync public key and sshd host key); the leader creates the replication slot, stores the peer, and returns its epoch, Postgres address, replication password, sync public key and sshd host key. Then: store secrets and the peer, install the leader's sync key in the sidecar's `authorized_keys`, pin its host key, take the base backup (refusing a non-empty data directory without the overwrite flag), start Postgres, wait for streaming, create the sentinel, persist `standby` at the leader's epoch.

**switchover** (leader): preflight (peer reachable, is standby at the same epoch, replica streaming, lag within `switchover_max_lag_bytes`). Pause sync, withdraw, stop Synapse, run a final sync. Any failure so far aborts: resume and let reconciliation restart Synapse. Point of no return: persist `demoting`, stop Postgres cleanly, read the control file (must show a clean shutdown) for the final WAL position. Ask the peer to take over (`POST /v1/switchover/promote` with the cluster epoch and that position): the peer first reads the old leader's state itself and refuses unless it is `demoting` with Synapse stopped and Postgres not writable; it then waits until it has replayed up to the position, promotes Postgres, turns synchronous replication off, persists `leader` at epoch+1, creates the slot for the old leader. The old leader then follows the new primary without a rebuild and persists `standby`. If the peer fails after the point of no return, no node is leader; the operator runs `promote` on either node.

**promote** (standby or demoting): always needs operator confirmation, shown with the lag and the time of the last file sync, because unlike switchover it copies no files. Apply the promote check. *Refuse* and *need confirmation* are returned to the CLI; stating that the old leader is down counts as the confirmation. If the peer answers but cannot report its state, refuse: it is up, so it cannot be declared down. *Demote peer* is allowed only when this node is a running, streaming replica within `switchover_max_lag_bytes` of the leader; a stale or `demoting` node is refused, since promoting it would discard the healthy leader's newer data (use `switchover` or `rejoin`). Then `POST /v1/demote` with epoch+1; the old leader self-demotes and replies only once Synapse and Postgres are stopped; abort if its reply does not show both down. Then: let received WAL finish replaying, promote Postgres (or start it, for a `demoting` node whose Postgres was primary), turn synchronous replication off, persist `leader` at the new epoch, create the peer's slot. Reconciliation then starts Synapse. The response includes how far behind the node was (replay age, time since last contact with the old leader).

**rejoin** (any non-leader): the peer must be reachable and leader at an epoch not lower than this node's. Keep Synapse down, rewind (falling back to a base backup), wait for streaming, persist `standby` at the leader's epoch. Reports which method was used.

**start --force** (leader waiting for confirmation): the explicit, logged override of the start check, for an operator who knows the peer was not promoted.

**status**: local role, epoch, fence decision and reason, Synapse, Postgres and replication, sync, traffic, engine, warnings; and the same summary for the peer when reachable, else its last contact time. `healthy` is false when the node is not doing what its role requires.

### D16. Control and peer routes
Peer (token-authenticated): `GET /v1/state`, `POST /v1/demote`, `POST /v1/join`, `POST /v1/switchover/promote`. Control socket (local, no token): `GET /v1/ctl/status`, `POST /v1/ctl/{init,join,switchover,promote,rejoin,start}`. Operation requests block until done; progress is in the agent log.

### D17. The old leader resumes when the standby refuses a takeover
After the point of no return a switchover used to end with no leader whenever the standby did not take over. When the standby answers that it refused before changing anything (a coded refusal, `takeover_refused`, which the standby may only send before promotion begins), the old leader resumes by itself. It holds every committed transaction and shut down cleanly, so nothing is lost.

The order keeps a second writer out:
1. The old leader persists `leader` at epoch N+1 and starts nothing. From here a promote on the peer sees a reachable leader and has to fence it.
2. It asks the peer to adopt epoch N+1 as a standby, using the demote request. The peer handles that under its operation lock, so a promote that started there earlier has finished and shows as a leader.
3. Only on the answer "standby, epoch N+1, no Synapse, Postgres not writable" does it start Postgres and Synapse.
On any other answer, or none, it returns to `demoting` and reports no leader; the operator decides, as before.

Any other failure of the takeover (a timeout, an error after promotion began, a peer that says it is not a standby) is ambiguous and never triggers a resume.
*Alternative:* leave recovery to `synha promote`. Rejected: it turns a refused switchover, which is safe to undo, into an outage that waits for a person.

## Risks / Trade-offs

- **Operator promotes while the old leader is alive but partitioned** → Two writers until the partition heals. Mitigation: promote demands explicit confirmation when the old leader is unreachable; the old leader self-demotes on first contact; docs tell operators to power off or isolate the old node; the DNS backend and auto mode close this properly later.
- **Proxy routes to a stale leader when both report 200** → Mitigation: the epoch header lets a proxy script prefer the higher epoch; the window ends when the stale leader observes the higher epoch.
- **Async failover loses the last seconds of writes** → Besides missing messages this can rewind stream positions and reuse E2EE one-time keys. Mitigation: `status` shows lag; `promote` prints the lag at last contact; synchronous mode is available; documented prominently.
- **`stay-down` default costs availability** → A leader that reboots while its peer is unreachable does not start. Mitigation: clear status message, one-command override, configurable default.
- **Engine socket access is root-equivalent on rootful engines** → Mitigation: documented; the agent calls a narrow set of operations; rootless Podman confines it to an unprivileged user.
- **Podman's Docker-compatible API differs in places** (events, restart handling, network operations) → Mitigation: the runtime interface hides the differences, and the integration tests and chaos harness run on both engines.
- **Podman-native units (Quadlet) are not covered** → Containers created by systemd on unit start cannot be started through the API. Mitigation: documented as unsupported for now; the runtime interface leaves room for a systemd driver.
- **Replication slot retains WAL while the standby is down** → Mitigation: `max_slot_wal_keep_size`; `status` warns; rejoin falls back to a base backup when the slot is invalidated.
- **rsync `--delete` propagates accidental deletion** → Mitigation: `--max-delete` limit and refusal to sync when the source directory is empty or unmounted.
- **Media lags the database** → A message can reference media not yet copied. Mitigation: short interval, final sync on switchover, lag reported in `status`.

## Migration Plan

Adopting an existing deployment:
1. Back up (database dump, signing key, media).
2. Install the agent on the current server; run `synha init`. It checks prerequisites, including that the Synapse container's restart policy is already `no` (the operator changes the compose file; `init` never edits it), applies Postgres settings (one restart), and writes state `leader`, epoch 1.
3. On the second server, install the same Compose stack with empty volumes; run `synha join` with the peer address and token.
4. Put the reverse proxy in front, or keep existing routing until the DNS backend exists.
5. Rehearse `switchover` in both directions before relying on it.

Rollback: stop the agent, restore the Synapse restart policy, and the original server runs as before. Replication settings are harmless if left in place; drop the replication slot to stop WAL retention.

## Open Questions

- Minimum supported PostgreSQL version: 14 is proposed; Synapse's own floor may allow lower.
