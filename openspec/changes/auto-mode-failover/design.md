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

Patroni adopts an existing data directory when etcd holds no cluster yet: it records that database's system identifier and takes the lock, without running initdb. Patroni's own refusal to do so on a replica ("Please first start Patroni on the node running as primary") fires only when Postgres is already running as a replica when Patroni starts, which in this image it never is, so on its own Patroni would adopt a standby's data directory too and promote it (review finding C1). D25 adds the guard that prevents that. Patroni also creates roles only when it initialises a database itself, so on existing data the replication and rewind roles must exist first. The order is therefore (S is the standby, L the leader):
1. S runs `synha auto init` (S issues the material, because its agent can run in automatic mode without disturbing anything) and starts etcd.
2. L, still in manual mode, runs `synha auto join` (which creates the rewind role in L's running Postgres) and starts etcd. The witness enrolls. All three pass `synha auto check`.
3. On L, `synha auto bootstrap adopt` checks L's running primary (roles, passwords, md5 hashes), carries the settings Patroni would reset into L's `patroni.yml`, and designates L in etcd with its system identifier (D25).
4. Convert L: stop the agent, Synapse and Postgres, switch the Postgres service to the Patroni image, set `mode: auto`, start it. The guard lets Patroni adopt L's data directory and take the lock, and the agent starts Synapse. This is the outage, about a minute.
5. Convert S at once: stop its Postgres, switch, start. The guard sees L's cluster in etcd with S's system identifier, and Patroni joins S as a replica. Between steps 4 and 5 S keeps streaming through its manual-mode slot, which Patroni is told to ignore (D27).
6. `synha auto finish-migration` on both drops the manual slots and the designation.
Started in any other order, S's Patroni waits in the guard until L has registered the cluster. Going back (the design's rollback, below) stops Patroni on the standby before the leader, then restores the leader's original `postgresql.conf`.

### D19. First deliverable
In order: the packages (`pki`, `etcdgw`, `patroni`) and the image; the auto loop, `auto init`, `auto join`, `witness init`, `status`; a three-site end-to-end suite that takes down the leader, the standby and the witness in turn and partitions the leader; then `switchover`, `promote`, `rejoin`, the migration procedure and the handover on persistent Synapse failure. The watchdog is reported in `status` but not required.

## Decisions after the first adversarial review

A line-by-line review of the first implementation against Patroni 4.1.5's source found that following Patroni's lock is not enough to keep Synapse on one node. Patroni releases the lock about one second after a planned demote, long before the old agent has stopped Synapse; a hung Patroni loop keeps answering "leader" past the lock's expiry; a paused Patroni never demotes; and the timing inequality in D15 left out several terms. D20 to D23 replace D15's argument.

### D20. The agent holds its own serving lease
Synapse safety no longer rests on Patroni's timing. It rests on the leader record in etcd and one duration, `auto.serve_lease` (L, default 15 s).

- **Leader.** Every poll the leader's agent reads the record with a linearizable read. If it names this node at the current epoch, the serving deadline becomes the read's start time plus L, on the monotonic clock. Synapse must be stopped by the deadline, so a timer independent of the tick starts the stop at `deadline - stop_timeout - 2 s`. The stop cannot be cancelled by the tick's context. Any explicit "not leader" from Patroni still stops Synapse at once.
- **Release.** After a node that the record names has confirmed its Synapse is stopped, it marks the record `released` by compare-and-swap, only while the record still names it at that epoch.
- **Claim.** A node claims only in one transaction that compares the record's revision and that Patroni's leader key names this node. If the record it replaced named another node and was not released, the claimant waits L plus 2 s from the acknowledgement of its own write before it starts Synapse. A released record needs no wait; one that named this node carries the rest of its own wait on (D24).
- **Why it holds.** The old leader can extend its deadline only with a read that began before the claim committed. So its Synapse is stopped before the claim time plus L, and the new one starts after that. This holds for a planned release, a hung or paused Patroni, clock steps and a stuck tick.
- **What it does not cover.** An agent process that is frozen cannot stop anything. In that case Patroni still fences the database, so the old Synapse cannot write. This is documented as a known limit.
- **Cost.** An unplanned failover takes L plus 2 s longer. A planned one does not.
- **Validation.** `synapse.stop_timeout` (rounded up to a whole second) plus 4 s must be less than L. The inequality against Patroni's ttl is dropped.

### D21. The agent is the database's software watchdog
A container cannot rely on `/dev/watchdog`, and without one a frozen or hung Patroni leaves Postgres writable after the other node has promoted.

- With each poll the agent reads Patroni's leader key and the remaining time of its lease from etcd. The database deadline is the read's start plus the remaining time, on the monotonic clock.
- If the key names another node, or the deadline is less than 2 s away, and the local Postgres is not confirmed to be in recovery, the agent kills the Postgres container. The container's restart policy brings Patroni back, and it rejoins as a replica.
- A healthy Patroni that loses etcd demotes about 10 s before the deadline, so the watchdog does not fire in that case.
- `auto.fence_postgres` (default true) turns this off. `auto.patroni.watchdog` (`off`, `automatic`, `required`; default `off`) renders Patroni's own watchdog section for hosts that have a device. Status reports both.
- A freeze of the whole node for longer than the ttl is not covered: on thaw, the old primary accepts commits for up to about two seconds before anything runs. Only synchronous replication or a hardware watchdog closes that. It is documented.

### D22. Patroni's effective settings are checked, not assumed
The agent reads Patroni's dynamic configuration at the start of a term and every few minutes. A ttl, loop_wait or retry_timeout that differs from the configuration, or pause mode, is reported as a problem in status. Neither affects Synapse safety any more (D20), so neither stops Synapse.

### D23. A blip must not restart Synapse
- One request to Patroni per poll (`GET /leader`), which carries the role, state and lock answer together.
- An explicit "no" stops Synapse at once. A transport error or timeout is "unknown": Synapse keeps running until the serving deadline of D20 says otherwise.
- The database "writable" check gates a start only. While Synapse runs, only an explicit "in recovery" answer counts.
- A failed write of the local state file after the etcd write succeeded is a loud warning, not a refusal to claim. A start of Synapse, which must be on disk before it is made (D24, D32), is refused while the file cannot be written.
- The gate publishes its status without waiting for a reconcile in progress, so the proxy's leader endpoint always answers.
- In the "record changed" path Synapse is stopped first, then state is written and etcd re-read.

### D24. Refinements found while implementing D20 to D23
- **What `released` promises.** A record is released only when its node's Synapse is confirmed stopped, no start of Synapse there is in flight or in doubt, *and* the wait the node owed for that record is over; and the node never serves under it again (serving again takes a new claim by compare-and-swap, so a release whose answer was lost cannot land under a serving node). D32 makes this a rule of its machine (rule 4).
- **The wait** (second review, C1 and C2; D32 rule 3). A claim over a record that is not released (or not a record, or gone from a store that lost its data) owes L + 2 s from the acknowledgement of its write, or, when that answer is lost, from the read that finds its nonce. A claim over this process's own record carries only the rest of its wait. A restarted process does not serve under the record of the process before it: it claims over it, with a full wait, except under D32 rule 5. `switchover` is refused during the wait.
- **Agent restarts** (D32 rule 5). The state file holds the record this node serves under (epoch, revision, nonce), its last confirmation and its wait's end, on the wall clock and on the boot clock (`CLOCK_BOOTTIME` from `/proc/uptime`, with the boot ID). A Synapse found running is kept only when that confirmation is recent on both clocks in the same boot, the wait is over and no start is in doubt; it is kept on that provisional lease, which no read extends, until the claim over that very record succeeds (same epoch, new nonce, no wait). Otherwise it is stopped first. The watchdog's lock deadline is kept the same way (third review, P4).
- **The claim's lease** counts from the start of the claim's write, or from the start of the read that found its nonce.
- **Uncertain starts** (P1; third review P2). Docker and Podman carry out a start whose client gave up. A start is written to the state file before it is made; when that cannot be written, Synapse is not started (third review, m2; this changes D23's fourth point for the start, not for the epoch). How long such a start counts as in doubt was first a fixed 30 s after the request returned; the model check found that window longer than the other node's wait, so a late start could overlap the other node's Synapse. D33 replaces the window with the start token: a start is in doubt until its token is confirmed deleted or its time has passed, and while it is, Synapse is stopped whatever the engine reports when it must not run, no release is written, and no claim is made.
- **The lease guard is independent** (C3, C4). It is a goroutine of its own, apart from the watchdog's, that asks the serving machine whether Synapse is to be stopped and stops it through the engine. It never changes the machine's state, takes no lock held across I/O, and keeps no record of what it did: a stop or an observation counts as "down" only when no start was granted after it began, so work for an earlier lease never counts for a later one. A give-up cancels a start in flight.
- **The start guard asks again** (C6, P6). When Patroni's yes or Postgres's "accepts writes" would be older than 3 s by the time both have answered, the start guard asks Postgres and then Patroni again rather than refusing. Freshness is not loosened. Patroni's 200 with state `unknown` is no answer (D32).
- **The store's lock overrides Patroni's REST answer.** When a fresh read shows Patroni's leader key held by another node or by none, that is an explicit no, whatever `/leader` says.
- **The watchdog restarts the container itself.** An engine kill (`docker kill`, `podman kill`) counts as a manual stop, so no restart policy brings the container back (checked on Podman 5.8: `StoppedByUser` is set). The agent starts it again right after the kill and persists the pending start across its own restarts (and keeps it in memory when the state file cannot be written).
- **The watchdog never acts on "the tick did not read"** (C5). When the tick has had no fresh read for 2 s (an operation or a slow step holds it, or the store is unreadable) and the deadline nears, the watchdog's guard reads the store itself, from 1 s before rule (b) would act and at most once a second, and decides on that read; only a failed read of its own lets it act on the old deadline, and then the kill is still on time: the guard decides again when rule (b)'s time comes, since its decision on a read that failed just before that time could not act yet (found in the end-to-end suite, LeaderPaused: that decision held the next one back by a second, and the kill came 0.5 s instead of 2 s before the lock could expire). A fresh read that shows no holder while the local Postgres cannot accept writes ends the tenure's deadline, so a later promotion of this node (`synha promote`) is not killed on it. A Postgres that is shutting down counts as unable to accept writes only on a live answer from Patroni that it is stopping it, asked at that moment when the last one is not fresh.
- **Rule (a) without arming** (P3). An agent that has just started, beside a Patroni that does not answer at all, never arms (it has seen neither the lock nor a primary). Rule (a) therefore acts unarmed too, but only on a definite `pg_is_in_recovery() = false` through the agent's session (never a one-shot exec, never an unknown answer) while a fresh read shows another node holding the lock. That cannot happen in a first bring-up (the bootstrapping node runs a primary while the key has no holder; the other node has no database yet), in a migration (L converts first and holds the key; S runs a manual-mode replica in recovery until it converts), or in a Patroni switchover or failover (the old primary's Patroni stops Postgres before it lets the key go). Otherwise it is exactly the orphaned primary the watchdog is for.
- **Unknown probes and promotion races** (P4, P5). Under rule (a) a kill on an unknown probe is not repeated within the same tenure of the other node (its holder and lease), so a replica that Patroni rebuilds while the exec probe fails is not killed every 30 s. The second read before a rule (a) kill may try two etcd endpoints (2 s), since that rule has no deadline to meet, so a promotion of this node that raced with the first read is not killed on one slow endpoint.
- **A lost store is not "no record"** (found by the degraded end-to-end suite, WholeEtcdLost; closes finding 17). When etcd loses its data and comes back empty while Patroni runs on both data nodes, Patroni logs "Etcd Cluster ID changed", the two race for the lock in the empty store, and the winner promotes itself within seconds, possibly the replica that lags; the agent then claimed over "no record". The agent now remembers the store it confirmed: the etcd cluster ID (learnt from its first successful read, carried by every answer's header) and the highest epoch it knows existed in it. The store is held as lost when a majority of the configured members answer for another cluster (one member that does is skipped by the client and reported, not taken for the store), or when the store with the same ID holds no record or an older one than an epoch known to exist (restored from an empty or old backup). Held as lost, across agent restarts, the node stops Synapse, never claims or releases, refuses switchover, promote and rejoin, and stops its Postgres container (Patroni with it) and keeps it stopped, so that Patroni cannot promote it in the empty store and one that already did takes no more writes. An operator who restores the cluster acknowledges the store etcd holds now (`AcceptStore` on the control socket: its cluster ID and the highest epoch floor of the data nodes); the epoch then goes on above both nodes' history, and the first claim waits a lease. The agent does not start Postgres again; the runbook does. First bring-up, a migrated node, a state file without an ID, and member replace and rejoin (which keep the cluster ID and the data) are not affected. This cannot cause a total outage that a correct cluster would have avoided: a majority answering for another cluster, or a linearizable read of the confirmed cluster without the record, means the store's data, Patroni's history with it, is gone, and D25 already makes the restart of a cluster after such a loss an operator's decision; without the hold, the outcome is a database chosen by Patroni's race. The one case a correct cluster could ride out, a store recreated empty before the old primary's Patroni demoted (about 23 s), is not a realistic failure, and the store would not show which node was primary.
- **"Not confirmed in recovery" is refined.** During Patroni's own demote Postgres is stopped, then started with `standby.signal`; killing it then would be a false kill on every switchover. A fresh probe that finds no server on the socket, or `standby.signal` in the data directory, counts as unable to accept writes. Anything else that is not `pg_is_in_recovery() = true` still counts as writable, and the store is read once more right before a kill.
- **The default lease is 20 s, not 15 s.** What is left of the lease after the stop budget (`L - ceil(stop_timeout) - 2 s`) is how long a leader rides out an unreadable etcd. Losing etcd's leader makes linearizable reads fail until a follower's election timer fires, which etcd randomises between one and two election timeouts (5 to 10 s here). With L = 15 s and a 5 s stop timeout only 8 s are left, so losing the standby's or the witness's etcd member while it led would stop Synapse on a healthy leader. With 20 s and the example's 5 s stop timeout, 13 s are left. An unplanned failover takes L + 2 = 22 s longer than Patroni alone.
- **The watchdog and Patroni's own demote.** Measured, an isolated Patroni begins to demote 23.2 s after its last renewal (loop_wait + retry_timeout + retry_timeout / 3); the lock expires at that renewal + 30 s and the watchdog acts at expiry - 2 s, 4.8 s after the demote began. Patroni's fast shutdown can then hang in "shutting down" while a WAL sender waits on the unreachable replica; with a live answer from Patroni that it is stopping Postgres, that counts as unable to accept writes. A renewal after the agent's last successful read and before the cut (about one isolation in ten with loop_wait 10 s) leaves the agent's deadline up to loop_wait early, so the watchdog can kill a few seconds before the healthy demote. That is the safe direction and cannot be told apart from a Patroni that hung right after that renewal; `loop_wait` 5 s with ttl 30 s removes the case (ttl - 2 s - (loop_wait + 1 s) >= loop_wait + 4/3 retry_timeout).
- **Fewer execs into a Postgres that is down.** Each query attempt is an exec in the container, and on Podman each failed one leaves helper processes for minutes. The persistent session backs off exponentially to 30 s, and the agent's sessions (one per database) share that backoff, so a Postgres that is down costs one attempt per step, not one per session; the agent holds every query while Patroni's answer, which each poll has anyway, reports Postgres not running, resuming at once when Patroni reports it running. The watchdog's one-shot probe reuses a result that found Postgres unable to accept writes for 10 s.
- **Every stop of Synapse that the agent makes logs why**, in the caller's words, and the gate's status carries the same reason.
- **Commands.** `switchover` marks the record released before Patroni's switchover, so the new leader does not wait, and is refused during a claim's wait; Patroni's answer is awaited even when the client goes away. The handover on persistent Synapse failure releases the record the same way (C7). `promote` is Patroni's failover to this node, refused without quorum or while another node holds the lock; `rejoin` is Patroni's reinitialize.

## Decisions after the setup review

A second review covered bring-up, migration, membership and repair. D25 to D30 are what changed.

### D25. A start guard decides whether Patroni may create the cluster
The Patroni image runs a guard (`synha-guard.py`) as its main process before Patroni. It reads, in one linearizable etcd transaction with Patroni's own etcd settings, Patroni's `initialize` key and synha's designation `/synha/<cluster>/bootstrap`.
- `initialize` holds a valid system identifier: Patroni starts if the data directory is empty (it is cloned) or belongs to that database; a directory of another database waits with an explanation.
- Otherwise Patroni starts only on the designated node. `synha auto bootstrap new` designates a node with an empty data directory (initdb); `adopt` a node whose running Postgres is a primary, with its system identifier (the data directory must have no `standby.signal`, `recovery.signal` or `recovery.conf`); `restore` a node with the given system identifier whose directory may be a standby's, for the restore after etcd lost its data, when Patroni has demoted every primary. Designations expire (one hour by default).
- etcd unreadable: wait.
The designation lives in etcd on purpose: losing etcd's data loses it too, so after such a loss no node can create a cluster until an operator designates one (review P1). The guard waits instead of exiting, so the restart policy does not loop. Alternative considered: Patroni's `nofailover` tag; rejected because it still lets a replica write `initialize` and cannot express "this data, this node".
Limit: the guard protects only a Patroni that starts. A Patroni that is already running when etcd comes back empty skips Patroni's own "replica without initialize key" exit (ha.py checks it only before Patroni has started Postgres itself, `cb_called`), logs "Etcd Cluster ID changed", and races the other running Patroni for the lock; within seconds the winner promotes and registers a new cluster from its own data, whichever node that is, a lagging replica included (seen in the degraded end-to-end run). So every procedure that empties or replaces etcd wholesale (the restore runbook, Start over, Going back) stops the Patroni containers on both data nodes before an empty etcd can come up, and starts them only at the step where the guard is to decide; `auto member reset` and `auto init --force` refuse while this node's Patroni container runs. The agent's own defence against a changed etcd cluster ID is in the safety core.

### D26. Enrolment over TLS with a pinned CA and one-time, per-node join tokens
`auto init` prints the CA pin (SHA-256 of the CA's SubjectPublicKeyInfo, kubeadm style) and one join token per member. A token is bound to one node ID, used once and expires (24 h); the issuer stores only its hash; `synha auto allow-enroll NODE` mints a replacement. Enrolment runs over TLS on the peer API port: the agent looks at the first byte of each connection and hands TLS handshakes to the enrolment handler, so a manual-mode agent on the other node keeps using the plain peer API on the same address during a migration. The joiner verifies the server certificate against the pinned CA and the dialled address before it sends the token. Both sides compare the cluster-wide settings (every `auto.*` key not known to be per node, members, synchronous replication, `max_slot_wal_keep_size`) and refuse on a difference. The witness receives the CA certificate, its own certificate and key, and the etcd token, and keeps no cluster token, so it can neither enroll as a data node nor call the data nodes' peer API. Rejected: checking the request's source address against `auto.members` (port publishing rewrites source addresses).

### D27. Migration keeps what runs
- `bootstrap adopt` reads Patroni's command-line options from the running primary (`max_connections`, `max_worker_processes`, `max_wal_senders`, `max_replication_slots`, `max_prepared_transactions`, `max_locks_per_transaction`, `track_commit_timestamp`, `wal_level`) and writes those that differ from what `patroni.yml` would give into `adopted-parameters.yaml` on that node, which renders them into `bootstrap.dcs`. `auto.patroni.parameters` sets cluster parameters explicitly and wins. Patroni takes command-line options only from the dynamic configuration, so they are not rendered locally.
- The guard removes `synchronous_standby_names` and `max_slot_wal_keep_size` from `postgresql.auto.conf` before Patroni starts; Patroni manages both and `postgresql.auto.conf` would override it.
- `bootstrap.dcs.ignore_slots` names manual mode's slots, so Patroni does not drop the standby's slot before the standby is converted.
- Adoption refuses roles with md5 password hashes, which the scram-sha-256 `pg_hba.conf` would lock out, and checks the rewind and replication roles against the stored SCRAM verifiers, without sending passwords.
- `replication.max_slot_wal_keep_size` is rendered into Patroni's parameters.
- Roles are created and changed with SCRAM verifiers computed in synha, so no password reaches a command line or the server log.

### D28. etcd keeps its history short and its membership repairable
- Periodic compaction with one hour of retention, a stated 2 GiB quota and a snapshot count of 10000 (D2's etcd has no compaction by default, and Patroni writes every loop).
- Each member's `etcd-state.yaml` holds the initial-cluster token (random per `auto init`, so separate inits never share IDs), `new` or `existing`, the initial member list and the data directory. Once its member is seen in a cluster with quorum, the agent seals the state: `existing` with an initial cluster of the member alone. etcd ignores both while it has data. Without data, a sealed member finds no peer to fetch the cluster from and refuses to start. So two members that lost their data cannot bootstrap a fresh cluster together (review P2), and one member that lost its data cannot rejoin under its old member ID with an empty log, which `existing` with the full member list would allow and which breaks raft's durability (an entry acknowledged by that member might then be on a minority only).
- `synha auto member replace NODE` (on a healthy node; refuses without quorum and while NODE answers) removes and re-adds the member; `synha auto member rejoin` (on NODE) renders `existing` with the current member list and a fresh data directory in the same volume, leaving the old data in place. `member remove` drops a stale member that is not configured.
- The etcd container mounts a directory of certificate copies, not single files, so a renewal is visible to it.

### D29. Re-rendering without a new CA, and renewal
`synha auto render` writes the generated files again from `config.yaml` and the existing material on any node, the issuing node included; it never creates a CA or a password. `auto init --force` refuses while any etcd member answers and keeps `secrets.yaml` unless `--new-secrets`. `synha auto renew` reissues the issuing node's own certificate from the same CA; other members renew by enrolling again with `allow-enroll`. CA rotation is not implemented; the CA lasts ten years and `check` and `status` warn 90 days before any certificate expires.

### D30. `auto check` and `status` look at the whole cluster
`auto check` compares the etcd member list with `auto.members` exactly, the cluster IDs, alarms, database size against the quota, clock offsets (from each member's HTTP Date header), etcd, synha, Patroni and Postgres versions (agents publish `/synha/<cluster>/nodes/<id>`), the generated files against `config.yaml`, the rewind and replication roles, md5 passwords and the replication slots. `status` adds certificate expiry, alarms, database size and slots to the agent's report.

### D31. Third review: fail closed where the setup could not look
- **Unknown is not "no".** `bootstrap restore` and `bootstrap new` ask the other data node's agent whether its Postgres runs or accepts writes. An answer that does not come (timeout, refused connection, wrong address, a 401, another node answering) is unknown, and both refuse unless the operator passes `--other-node-down`. Then the confirmation says that the other node could not be asked and what a running primary there would mean. `restore` also refuses while etcd holds synha's leader record, which means etcd did not lose its data.
- **One transaction for a designation.** A designation replaces the one read (by mod revision) and requires the initialize key to be absent, in one etcd transaction, so two `bootstrap` runs cannot both succeed. Once the initialize key holds a valid system identifier, the agents' housekeeping deletes the designation (also one transaction).
- **The guard.** A reply that is not shaped like a txn response is treated like an unreachable member: the guard waits with a message instead of crashing. In adopt mode it renames `patroni.dynamic.json` before it starts Patroni: Patroni prefers that cached dynamic configuration over `bootstrap.dcs` when etcd holds none, so a data directory that ran under Patroni before (a retried migration, a start-over with kept data) would bring back the old settings. Restore mode keeps it, because there it holds the lost cluster's settings.
- **Repairs that the procedures need.** `auto member reset` renders a new etcd cluster for a member whose seal would otherwise keep etcd from starting after all volumes were removed (keeping the cluster token). `auto ensure-roles` sets the rewind (and replication) role in a running primary when `auto init` or `auto join` could not, for example in a start-over with kept data.
- **Less before the token.** The issuing node shows its cluster settings on hello, and the refusals that depend on node IDs or settings, only to a caller with a pending join token, checked without consuming it. The joining node sends the token only after the TLS handshake has checked the issuer against the pin.
- **`auto check` says skip when it could not look**, for example the etcd database size with no member reachable, the Postgres version comparison when one Patroni reports no running Postgres. "cluster in etcd" warns on a leftover or expired designation and on a Patroni leader key without an initialize key. The certificate copies of both containers are compared.
- **Acknowledging a new store.** The agent holds an etcd that is not the cluster it confirmed, or one whose leader record went back, as lost (safety core, `auto_store.go`). `synha auto accept-store`, run on both data nodes after etcd came back and before Postgres starts, reads the cluster ID etcd reports with a linearizable read, takes the epoch floor from the other data node's agent (or `--epoch-floor`; unknown is refused unless `--other-node-down`), and asks the agent to confirm it. It refuses while the new store holds Patroni's initialize or leader key, unless `--cluster-registered`: a Patroni raced into it. `bootstrap restore` refuses while the local agent holds the store as lost.
- **Commands as written.** The migration and the runbooks run from one directory per node with `compose`/`engine` aliases, never `compose rm` (podman-compose has none), and `--force-recreate` where a container must change or pick up a rebuilt image. The etcd image is a compose variable.

## Decision after three review rounds

### D32. The serving decision is one pure state machine, checked exhaustively
Three adversarial reviews each broke the serving lease, and every break was in the same places: what `released` means, writes whose answer was lost and that commit later, and one fact kept in two places that drift apart (the term's "confirmed" flag and the lease, the agent's and the gate's view of an uncertain start). The safety argument itself held each time. The implementation was not checkable. D32 replaces the bookkeeping of D20 and D24; the argument, the wait and the durations stay.

**Rules.**
1. *A node serves only under a record it wrote itself in this process.* Every record carries a nonce unique to the writing process and claim. There is no adoption of a record by reading it. A restarted agent, a resume after a failed switchover or handover, and a re-claim all write a new record by compare-and-swap on the exact revision they read.
2. *Every change to the record is a compare-and-swap on the exact revision*, including release. A write whose answer was lost is in doubt: the node reads again. If the record carries its nonce, the write landed. Otherwise it did not, and a later landing is impossible because the revision has moved or will move with the node's next write.
3. *A claim over a record that is not released waits L plus the slack before Synapse starts*, counted from the acknowledgement (or from the read that found the nonce, if the answer was lost). This holds whoever the record named, including this node under an earlier process. The only records that need no wait are a released one and one written by this process whose wait is already over.
4. *Release means*: this node's Synapse is confirmed stopped, no start is in doubt, and the wait this node owed for the record is over. Release is only ever written over the node's own current record.
5. *A Synapse found running at agent start* may be kept only if the state file shows this node's record and a last confirmation recent enough that the lease has not run out on the wall clock; the agent then re-claims by compare-and-swap (same node, new nonce, no predecessor to wait for when the revision is the one persisted) and the lease counts from that write. In every other case it is stopped first.
6. *One source of truth.* "May Synapse run now" is a function of the machine's state and the time. Nothing else (no separate confirmed flag, no second tracker) is consulted.

**Shape.** A package with no I/O, no goroutines and no clock: `Step(state, now, event) -> (state, actions)`. Events are the results of reads, writes (acknowledged, rejected, in doubt), Patroni's and Postgres's answers (yes, no, unknown), engine results (started, stopped, in doubt), timer ticks and process start with the persisted state. Actions are read, claim, release, start, stop and persist. The agent's loop, the guard goroutine and the commands only translate between the world and this machine. The watchdog (D21) stays outside it.

**Check.** A model test drives two such machines against a model of the store (linearizable, with writes that may commit late or be lost in either direction), of the engine (starts and stops that complete late), of crashes with and without the last persist, and of clocks (monotonic stall with a wall jump). It explores every interleaving to a bound that covers two faults, and asserts: never two Synapses running; a wait is never shortened; and from every reachable state with a healthy store and Patroni, some node serves again without an operator. The model is written by someone other than the author of the machine.

**Patroni's answers.** `GET /leader` with status 200 and state `unknown` is "unknown", not "no" (Patroni's REST thread could not query Postgres). Only a 503, a non-primary role, or a state that names a stop or start counts as an explicit no.

**As built** (`internal/serve`, with the agent as a translator around it, `internal/agent/auto_serve.go`). Changes to the rules above, found while building it:
- *A missing record* needs no wait on a node that has never known a record (a new or a migrated cluster), so a first bring-up does not wait. A node that has known one and finds none holds the store as lost (D24, "A lost store").
- *Rule 5* requires the recent confirmation on both clocks and in the same boot (at least the start margin, 1 s, of its lease left), the record's wait over, no start in doubt and the store not held as lost; the kept Synapse runs on the persisted lease, which no read extends, and the claim over the kept record keeps its epoch (the same term goes on under a new nonce). A renewed confirmation is written at most every 5 s, so with L = 20 s and a 5 s stop timeout a restarted agent finds about 7 s to 12 s of kept lease, in which its first tick must claim (measured in the end-to-end suite: the restart took 0.5 s and the claim followed 0.7 s after it). When the kept lease ends before that claim, Synapse is stopped and the claim over the unchanged record follows without a wait; when the restart takes so long that the state file's confirmation is too old at the start, Synapse is stopped at once and the claim over the record of the process before owes a full wait. Both are safe and cost a restart of Synapse. The kept record is never released: when it is given up, the other node waits.
- *A claim* is made only on a fresh read and a fresh yes, and only once Synapse is confirmed down (except under rule 5): a new record never starts with a Synapse of the one before still running (finding 11). After a rejected or lost write nothing is written before the next read.
- *A hold* (a switchover's or a handover's, during which nothing is claimed) ends when the lock is seen to leave the node.
- *The lost store* is part of the machine's persisted state: StoreLost and StoreAccepted are events; the detection stays outside (D24).
- *A start in doubt* is one in flight, or one whose start token (D33) may still exist: until the token is confirmed deleted, or a step finds its time past (plus a margin of 1 s). A start that cannot be written to the state file first is not made (m2), nor one whose token cannot be written. What was learnt of Synapse while a token existed does not count after it (found by the model check: the engine carried a failed start out after the guard's last stop, and the first step after the doubt released on that stop while Synapse ran; the same after an agent restart that found a start in doubt): when the token is gone, "confirmed down" is forgotten and the start sequence advances, so a release or a claim needs a stop or an observation begun after that; until then Synapse is to be stopped. The start sequence also advances at a start's result, so an observation begun while a start was in flight never counts for after it.
- *The translator* (found while verifying D32 end to end) sends a release only while the state file holds the machine's current state: the give-up, which clears the held record on disk, is written in an earlier step than the release, and when that write failed it is written again before the release, or the release is not sent. A write that the bound on rounds of actions (16 per event) cuts off is answered as not sent; before, it stayed in flight for good and the lock holder never claimed again.
- *The watchdog* (outside the machine) acts on its deadline on the monotonic or the wall clock (P3), keeps its lock deadline across agent restarts in the same boot (P4), and gives each short read two endpoint attempts (F4).

### D33. Synapse starts only with a valid start token
The independent model found the one place the timing argument of D20 does not reach: a start request that returns an error can still be carried out by the container engine later, and nothing in the agent can stop the engine from doing so. If that happens after the other node has waited out the lease and started, two Synapses run until the guard stops the late one. The same hole exists, more plainly, when an operator runs `compose up -d` and the engine starts Synapse behind the agent's back.

Lengthening the wait to cover the engine's worst case would add about 27 s to every unplanned failover and still rest on a guess about the engine. Instead a late or foreign start is made harmless:

- The agent owns a small directory that the Synapse container mounts read-only. Right before it asks the engine to start Synapse, it writes a start token there: the wall-clock time until which a start is allowed (the lease's stop time), the epoch and a nonce.
- The Synapse container's entrypoint is a small wrapper (a shell script shipped with the project, mounted from the same directory's sibling or baked into an example image). It starts Synapse only if a token exists and its time has not passed. Otherwise it prints why and exits. It checks once, at start; a running Synapse is not affected by the token.
- The agent deletes the token when a start fails or its result is in doubt, when the lease ends or is given up, and when the agent starts. The time in the token is the backstop for a delete that could not be made.
- So every Synapse process that exists was started while its node's lease allowed a start, and D20's bound holds whatever the engine does. A start in doubt ends when the token is confirmed deleted or its time has passed; the fixed 30 s doubt window goes away.
- It also closes the documented limit "an operator or the engine starts Synapse": without a token the container exits.
- Required in automatic mode: `auto check`, `auto init` and `auto join` refuse a Synapse container without the wrapper and the mount. In manual mode it is recommended; status warns when it is absent, and nothing else changes for existing installations.
- Not covered: a host whose wall clock is stepped backwards while a stale token still exists (the delete failed and the clock moved back past the token's time). Both would have to happen together.

**As built.**
- *Where.* `synapse.start_token_dir` (default `/synha-start`), the named volume `synapse-start`, mounted read-write in the agent and read-only in Synapse at the same path. The token is `token` there: JSON with `not_after` (Unix seconds), the node, epoch and nonce. It is written by temporary file, sync, rename and directory sync right before the engine is asked; a write that is not durable counts as failed and the start is not made. A delete removes the file and syncs the directory; a token that is not there counts as deleted.
- *The gate.* `deploy/compose/synapse-start.sh`, bind-mounted read-only into the Synapse container and run by `/bin/sh` as its entrypoint. It finds the Python interpreter from `/start.py`'s first line (the images name `/usr/local/bin/python`), checks the token with it, and then execs `/start.py` with the container's arguments. Without a token, with an unreadable one or one whose time has passed, it prints one line (`synha did not authorise this start of Synapse (...)`) and exits with status 77. The bypass is the image's own two configuration modes, `generate` and `migrate_config`: `start.py` exits after writing configuration in them and refuses every mode but `run`, so neither can start the homeserver. An environment variable that switched the gate off was rejected: it could be left set in an `.env` file and would silently remove the protection.
- *The machine* (`internal/serve`). A grant writes nothing itself: `AllowStart` carries the token's time (the lease's stop, on whichever clock ends it first, as wall time), and the caller reports `NotSent` when the token cannot be written. The machine asks for the token's deletion (`DeleteToken`, answered by `TokenDeleted`) when its start failed or was not made, and whenever Synapse may not run (on a give-up before the stop); never while a start is in flight, since that start's token may not be written yet (the start is cancelled instead, and its failure leads to the delete). A failed delete is tried again a second later; no start is granted while a delete is out. A token of a start that succeeded is kept while Synapse may run and lapses at its time. At process start the agent deletes the token before it looks at Synapse, and tells the machine whether that worked and, if not, the token's time.
- *Automatic mode* refuses to start a Synapse container that does not run the gate with the token directory mounted read-only (entrypoint and mounts, inspected before each start), with a status problem; `auto init`, `auto join` and `auto check` refuse it too (without an engine to ask, init and join only warn: the agent's refusal is the safety). *Manual mode* writes a token valid for 30 s before each start and deletes it whenever Synapse must not run; a container without the gate is started as before, with a status warning.
- *The end-to-end monitor* counts a Synapse container that exited with status 77 less than 10 s after its start as a refused start, not as Synapse running.

## Risks / Trade-offs

- **Witness shares a failure domain with a data node** → One outage removes quorum from the surviving node and service stops. Mitigation: placement rule in docs and in `witness init`, which warns when the witness and a data node have addresses in the same network.
- **WAN instability causes leader flapping** → Mitigation: conservative timeouts, `maximum_lag_on_failover`, chaos scenarios with latency and loss, guidance on tuning.
- **Home connection drops for a minute** → Leadership moves to the VPS and stays there (no failback). This is correct but may surprise; documented, with `switchover` to move back.
- **Unplanned failover with async replication loses recent writes and recent media** → Same caveat as manual mode, now happening without a human. Mitigation: synchronous option, lag limit, post-failover report of the lag at the time.
- **Watchdog needs device access** → A container needs `/dev/watchdog` passed in, which rootless Podman cannot do without extra setup. Mitigation: documented per engine; `status` reports when the watchdog is unavailable.
- **More moving parts (Patroni, etcd, certificates)** → Mitigation: `status` covers all of them; generated configuration; manual mode remains for those who want less.
- **Patroni rewrites Postgres configuration** → `bootstrap adopt` carries the settings Patroni passes on the command line and lists them; other settings stay in `postgresql.base.conf` and `postgresql.auto.conf`; `pg_hba.conf` is replaced (D27).
- **etcd has no role-based access control** → Any certificate from the cluster CA, the witness's included, can write every key and change membership. The witness holds no password or token (D26), but a compromised witness can still disrupt the cluster. Enabling etcd authentication with certificate common names is a possible extension; documented as a known limit.

## Migration Plan

New clusters: `auto init`, `auto join`, `witness init`, `auto bootstrap new`. Existing manual clusters: the per-node procedure of D18 with `auto bootstrap adopt` and `auto finish-migration`; `enable-auto` (D9) is not built. Rollback from auto to manual: stop the agent and Patroni on the standby, then the agent, Synapse and Patroni on the leader, remove etcd on all three nodes together, restore the leader's `postgresql.conf` from `postgresql.base.conf` and start it with the plain image in manual mode, then rebuild the standby with `rejoin`; documented in the README, not automated.

## Open Questions

- **Third data node instead of a witness.** Requested by the first deployer. It keeps a standby after one node is lost and offers a choice of failover target, but does not raise the number of failures tolerated (still one of three), and it needs a third machine sized for Synapse and Postgres. Patroni and etcd already handle N members. What assumes exactly one peer today, and would need generalising: the peer registry, file sync fan-out, replication slot upkeep, the switchover target choice, and the manual-mode fencing rules. Design the auto-mode agent pieces around a peer list of length one so this is an extension, not a rewrite.

- Default for Synapse-failure handover: on or off?
- Should the witness be allowed to double as the reverse proxy for the `proxy` backend? Convenient, but it makes the witness a traffic single point of failure.
- Is `softdog` acceptable as the documented minimum, given hardware watchdogs are rare on home servers and VPSs?
