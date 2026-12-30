# Failure modes

This page lists what happens when something fails, what `synha` does by
itself, and what you do: first in a manual-mode cluster, then in
[automatic mode](#automatic-mode). It ends with the data-loss caveats, which
apply to both modes and which you must read before you rely on failover.

In manual mode the standby never promotes itself. When a node is lost, nothing
changes until you run a command. In automatic mode the nodes fail over by
themselves.

The tables use these terms: the leader runs Synapse, the standby holds a
replica, and "the old leader" is the node that was leader before a promotion.
Procedures are in [Runbooks](runbooks.md) for manual mode and in
[Automatic-mode runbooks](auto-runbooks.md).

## Failures and responses

This table is for manual mode.

| Failure | What happens | What you do |
| --- | --- | --- |
| The leader host dies | Users lose service. The leader's `/leader` endpoint stops answering, so the proxy has no healthy node and returns errors. The standby stays a standby. `synha status` on the standby shows the peer as `UNREACHABLE` and warns. | Confirm that the host is down. Fail over with `synha promote --confirm-old-leader-down`. See [Fail over after losing the leader](runbooks.md#fail-over-after-losing-the-leader). Recent writes can be lost. |
| The standby dies or is unreachable | The leader keeps serving. Replication stops, and the leader warns that the standby is not connected. The replication slot keeps WAL for the standby, up to `replication.max_slot_wal_keep_size`. With synchronous replication on, writes stall until the standby returns. | Restore the standby. When its Postgres starts, it catches up. If the slot was invalidated, run `synha rejoin` on the standby. You have no failover target until it is back. |
| The link between the nodes drops | Both nodes keep their roles. The leader keeps serving and the standby stays a standby. Replication and file sync stop. Each node warns that the peer is unreachable. With synchronous replication on, the leader's writes stall. | Restore the link. Do not promote the standby because the link is down. If the leader is still serving users, promoting creates two writers. See the row for promoting a cut-off leader. |
| The leader reboots while the standby is unreachable | With the default `fencing.on_unconfirmed_start: stay-down`, Synapse stays down, and the agent does not start Postgres either (as long as the engine does not, which needs `restart: "no"` on the Postgres container). `status` shows `Fence NOT PASSED` and a warning that Synapse is not started because the peer is unreachable. The node starts by itself once the peer answers and confirms that no higher epoch exists. | Restore the link, or run `synha start --force` if you know the peer was not promoted. See [Start a leader that waits for confirmation](runbooks.md#start-a-leader-that-waits-for-confirmation). With `start`, Synapse starts at once without confirmation. |
| The old leader returns after a promotion | The agent at the old leader starts and checks the peer. If it sees the higher epoch, it records `demoting` and keeps Synapse and Postgres down. `status` shows a warning that tells you to run `synha rejoin`. If the old leader cannot reach the peer, `stay-down` keeps it down. With `start`, both nodes can serve. | Run `synha rejoin` on the old leader. See [Bring the old leader back with rejoin](runbooks.md#bring-the-old-leader-back-with-rejoin). The old leader's database changes that the new leader lacks are discarded. |
| You promote while the old leader is alive but cut off | Both nodes serve. The old leader runs at the old epoch, and the new leader at the next epoch. Each accepts writes, and the proxy can send users to both. When the link returns, the old leader sees the higher epoch within `fencing.poll_interval` (5 seconds by default) and stops Synapse and Postgres. | Prevent this: before you confirm, power off or isolate the old leader. After the fact, run `synha rejoin` on the old leader. Its writes during the split are discarded. See [the split-brain note](#split-brain-after-a-wrong-confirmation). |
| Synapse crashes on the leader | The agent checks Synapse's health endpoint every `synapse.health_interval`. A Synapse that has answered since its start stays announced through fewer than `synapse.health_failures` failed checks in a row, so one slow or lost check does not move traffic away from a working node (`synha status` shows "Synapse failed its last health probe (1 of 3 before it is restarted); it is still announced to the traffic backend"). After `synapse.health_failures` failed checks in a row the agent restarts Synapse in place and `/leader` answers `503` until the new Synapse passes a check; a container that is not running is withdrawn at once. A Synapse that hangs, with the container still running, therefore stays announced for up to `health_failures` times `health_interval` plus the 5 s of a check that times out (35 s with the defaults, against 15 s before D48), and requests to it fail meanwhile; the other node cannot serve in that time either. The agent never fails over by itself. | Watch `synha status` and the Synapse logs. If Synapse keeps failing, fix the cause. If the node cannot be fixed, fail over. |
| Postgres crashes on the leader | The agent stops Synapse while Postgres is not a writable primary. It starts Postgres, which recovers, and starts Synapse again once Postgres is writable. | Check `synha status` and the Postgres logs if this repeats. If the data directory is damaged, fail over to the standby. |
| Synapse fails to start on the leader (a `homeserver.yaml` it refuses, a crash at boot, an image the engine cannot start) | A start fails when the engine returns an error, or when the container stops, or is restarted after failed health checks, before Synapse has passed a health check since that start. The agent starts Synapse again 5 seconds after the failed start's attempt, then 10, 20 and 40 seconds, and then every 60 seconds (design D54), instead of at every tick. The count ends when Synapse passes a health check, when the node may no longer run Synapse, and when its epoch changes; restarting the agent also starts it from zero. Nothing that stops Synapse waits for it. `synha status` shows the Synapse line `stopped, start BACKING OFF after 3 failed starts in a row (last: ...); next start at ...`, the problem `Synapse is not running (3 failed starts in a row; the next start is at ...)` and the warning `synapse.start_backoff`. The agent never fails over by itself. | Read the Synapse container's log (`docker logs` or `podman logs`) for why it stopped, and fix the cause. The next start comes at the time `status` shows, at most 60 seconds later; restart the agent to start Synapse at once. |
| Synapse's sequences cannot be written to the WAL before a start | The agent does not start Synapse. `status` shows the warning `synapse.sequences` with the Postgres error, and every tick tries again. Synapse starts as soon as a write succeeds. See [stream positions after a switchover and back](#stream-positions-after-a-switchover-and-back). | Read the error in `status` and the Postgres log. The write needs a writable primary, the Synapse database, and the `postgres.superuser` role. |
| Postgres crashes on the standby | The agent starts Postgres again as a replica, if its last state was a replica. Replication resumes. | Check `synha status`. If `status` says the standby is stopped and was last a primary, run `synha rejoin` on it. |
| The standby falls far behind, or the slot is invalidated | `status` on the leader warns when the slot nears its limit (`unreserved`), and again when Postgres invalidates it (`lost`). An invalidated slot cannot catch up. | Run `synha rejoin` on the standby. It rebuilds the database with a base backup. A larger `replication.max_slot_wal_keep_size` gives a standby that is offline longer more room, at the cost of disk on the leader. |
| File sync fails | The leader keeps serving. The standby's media and configuration grow stale. After `sync.warn_after` (10 minutes by default) without a successful cycle, `status` warns that file sync is behind. Only the leader warns, and a new leader counts from when it took over. | Find the cause. See [File sync fails](#file-sync-fails). Files uploaded since the last successful sync are missing after an unplanned failover. |
| The first pushes into a node that served delete files that only it has (the media of the last seconds before an unplanned failover) | For `sync.rescue_window` (24 hours) after the node starts taking pushes again, it keeps what a push deletes or replaces in `.synha-rescue` under `sync.root`, for `sync.rescue_keep` (14 days). `status` on that node shows `sync.rescued`. The leader logs the files each push deletes (`this push deletes files on the other node`). The new leader's own deletions stay there too. | Copy back the media the leader is missing. See [Restore media that a push deleted](runbooks.md#restore-media-that-a-push-deleted) and [Deletions on the new leader stay on the old leader for a while](#deletions-on-the-new-leader-stay-on-the-old-leader-for-a-while). |
| The old leader's file sync still runs when the other node takes over (a promote over a leader that runs, or a stuck agent on it) | The new leader stops the push before its Synapse starts, and takes no other push until it is a standby again with Synapse stopped. Its agent removes the marker that lets pushes in, and the sync sidecar stops a push within about a second once the marker is gone. Files the push completed before that are in place, and it deletes nothing unless its transfer had ended; all of it lands before the new leader's Synapse starts. A push that does not stop within 3 seconds holds the start back, and `status` shows the warning `sync.receive`. | Nothing if the start follows. If `sync.receive` stays, look for a hung disk on that node. |
| The container engine does not answer | The agent cannot start, stop or restart any container. Synapse and Postgres keep running as they are. `status` shows the warning `engine.unresponsive`, which names the call that waits or failed. Health restarts, fencing stops and the start of a promoted node wait for the engine. | Find and fix the cause on the host (a stalled disk, a hung engine), then restart the engine's service if it still does not answer. See [The container engine does not answer](runbooks.md#the-container-engine-does-not-answer). Do not promote the standby because the leader looks stuck: its Synapse may still serve. |
| The agent container stops | Synapse and Postgres keep running as they are, because stopping the agent leaves every container alone. Nothing supervises them: no health restarts, no fencing, no sync. | Restart the agent. The engine restarts it if its restart policy is `unless-stopped`, as in the reference stack. |
| The proxy host dies | Both nodes keep their roles and the cluster stays healthy, but users cannot reach Matrix. A failover does not help. | Restore or replace the proxy. The proxy is a single point of failure. Run it on a host that is not one of the two nodes. |

## Split-brain after a wrong confirmation

If you confirm that the old leader is down and it is not, the cluster has two
writers until they reconnect. The agent cannot prevent this in manual mode.

What `synha` does:

- The new leader runs at a higher epoch.
- When the old leader contacts the new one, it sees the higher epoch. It stops
  Synapse and Postgres, and records `demoting`.
- `rejoin` then replaces the old leader's database with the new leader's.

What `synha` does not do:

- It does not merge the two sets of writes. Everything the old leader committed
  after the promotion is discarded on rejoin. Media files that exist only on the
  old leader are deleted by the next sync.
- It does not recall events that the old leader already sent to other
  servers. Remote servers can hold events that no longer exist on your server,
  and `synha` cannot repair that.

To keep the data, back up the old leader's Postgres volume and media store
before you run `rejoin`.

## File sync fails

The leader's `status` shows the last sync error in the `Sync` line. Common
causes:

- The standby's `sync-sshd` container is stopped, or its port is not reachable
  on the private link.
- The key that the standby's sidecar accepts does not match the leader's.
  `join` installs it. Check that the `sshd-keys` volume is mounted into both
  the agent and the sidecar.
- The sentinel file `.synha-root` is missing from the standby's volume. Without
  it, every push fails and writes nothing. `join` creates it.
- The error says `refusing to write: this node does not take pushes` or `this
  node serves, or is about to`. The standby's agent has not allowed pushes: it
  allows them only while its node is a standby with Synapse stopped, by writing
  `/etc/synha-sshd/receive` in the `sshd-keys` volume. Check that the standby's
  agent runs, that it runs the same release as its sidecar (an older agent
  writes no such file), and its `status` for the warning `sync.receive.open`.
- A node that serves shows the warning `sync.receive.found`: its agent found
  `/etc/synha-sshd/receive` while the node could run Synapse, and removed it.
  The agent never writes it then, so something else did. Compare the node's
  config and media with the other node's, and report it.
- The sidecar's host key changed and no longer matches the key that the leader
  pinned.
- The cycle would delete more than `sync.max_delete` files, so it stopped
  without deleting any.
- The source directory is empty or not mounted on the leader.
- A path in `sync.config_paths` or `sync.media_path` does not exist or is not
  under `sync.root`. When sync is not set up, `status` says so, and
  `synha switchover` refuses to run.

Check the agent log on the leader for the full error. Sync resumes at the next
cycle after you fix the cause.

## Automatic mode

In automatic mode, Patroni moves the leader lock in etcd and promotes the
standby when the leader is lost. Each data node's agent starts Synapse only
while it holds a serving lease, which it confirms by reading the leader record
in etcd every second. When a leader cannot confirm its lease, it stops Synapse
before the lease ends. A lease watcher in Synapse's container stops Synapse at
the end of the lease even when the agent or the container engine cannot act.
A new leader whose predecessor did not release the leader record waits
`auto.serve_lease` plus 2 seconds before it starts Synapse. An unplanned
failover therefore takes that much longer than Patroni alone; a planned
switchover does not wait.

The times below are for the example configuration
(`deploy/compose/auto/config.example.yaml`), which the end-to-end suites use:
`auto.serve_lease` 20s, `synapse.stop_timeout` 5s, and Patroni's `ttl` 30s and
`loop_wait` 10s. With these settings, a leader begins to stop Synapse 13
seconds after the start of the last read that confirmed its lease
(`auto.serve_lease` minus `synapse.stop_timeout` minus 2 seconds), and the
watcher kills Synapse within about 18 seconds of that read, before the lease
ends.

Times marked "measured" come from runs of the automatic-mode end-to-end
suites (the scenario's name is in parentheses), on one host where every node
is a set of containers. Where two runs are given, the range shows how much
they vary; times that depend on when Patroni last renewed its lock vary by up
to about 15 seconds. Rows marked "not measured" describe the design and its
unit and model tests; no end-to-end scenario produces that failure yet.

### Failures and responses in automatic mode

| Failure | What happens | How long | What `synha status` shows |
| --- | --- | --- | --- |
| The leader host dies | Patroni's lock expires, and the standby's Patroni promotes. The standby's agent claims the leader record, which the dead leader did not release, so it waits 22 seconds before it starts Synapse. Writes that the standby had not received are lost; see [asynchronous failover](#asynchronous-failover-can-lose-the-last-seconds-of-writes). When the old leader boots again, it rejoins as a replica by itself. With `auto.etcd.place_leader: standby` (the default), the leader's agent keeps etcd's leadership on the standby's etcd member (design D43), so the leader's loss costs no etcd election, and the lock expires one `ttl` after Patroni last renewed it. With `serving`, the leader's own member leads, and its loss costs an election, which renews the lock for a full `ttl`. | Measured (LeaderSiteLost) in runs where the dead leader's etcd member did not lead, as with `standby`: the standby writable after 29 to 33 seconds, and healthy after 58 to 63 seconds. In runs where it led, as with `serving`, the election gave the lock a full `ttl` again: the standby writable after 48 to 53 seconds and healthy after 74 to 80 seconds; clients got errors for up to 80 seconds. The old leader streamed again 8 seconds after it booted (OldLeaderReturns). | On the new leader, the `Lease` line says `WAITING ... more before Synapse may start (the previous leader did not release the record)` during the wait, and the warning `auto.wait` explains it. The warning `auto.quorum` says that etcd tolerates no further failure while the old leader is down. |
| The leader is lost before the other node has joined its timeline (for example, after a switchover whose old leader never reached the new one) | Patroni does not promote the node that is behind (design D49). Its timeline is below the cluster's, so Patroni's `check_timeline` keeps it out of the leader race. When Patroni cannot see that (a timeline number was skipped), the node's `pre_promote` hook refuses the promotion: the timeline reservation in etcd names the lost node and is above this node's timeline. No node serves until the lost node runs again; it then leads again, and the other node follows it. When it comes back as a replica and Patroni defers to the other node, whose WAL position on the older timeline can be ahead, its agent asks Patroni for a failover to it once no node has held the leader lock for `ttl` + 2 x `loop_wait`, 50 seconds by default (design D53). If the lost node does not come back, `synha promote --yes` on the other node makes it the leader and loses what the lost node wrote on its timeline. See [A promotion withheld for a newer timeline](auto-runbooks.md#a-promotion-withheld-for-a-newer-timeline). | Until the lost node runs again (plus up to about a minute when Patroni defers to the other node) or you run `synha promote --yes`. Before D49, the node that was behind promoted, and the new leader's writes were discarded when it returned (TimelineStaleReplicaPromotes). Not measured end to end with D49 yet. | The warning `auto.lock`, and the line `Promotion WITHHELD`: `no member holds the leader lock, and the timeline reservation N (node-b's promotion reserved it) is above the timeline of node-a (on timeline M): Patroni does not promote a replica behind it ...`, with what to do. The Postgres container log of the node that is behind says `My timeline M is behind last known cluster timeline N`, or `promotion refused: the reservation of timeline N is above this node's timeline M`. When the agent of the returning node asks for the failover, its log says `asking Patroni for a failover to this node, whose promotion reserved the newest timeline`, and its `synha status` shows a `Standoff` line. |
| The leader is cut off from etcd and from the standby | The leader cannot confirm its lease, so it stops Synapse. Patroni demotes Postgres when it cannot renew the lock. The other side promotes once the lock expires and starts Synapse after the wait. Writes that the cut-off leader acknowledged after the standby's last received write are lost. When the link returns, the old leader rejoins as a replica by itself. | Measured (LeaderIsolated): the old Synapse stopped after 13.0s, the old Postgres read-only after 22.3s, the new primary writable after 29.3s, and the new Synapse started after 51.7s; clients got errors for 42 seconds. In that run, 64 acknowledged messages were lost, all acknowledged by the cut-off leader. It streamed again 24 seconds after the link returned. | On the cut-off node, `status` exits 1 with the problem `the coordination store has no quorum`, and the `Lease` line says `ENDED: the leader record was last confirmed ... ago`. The other node shows the wait, as in the row above. |
| etcd loses its quorum (two of the three nodes are down) | No node can hold the lock. The leader stops Synapse when its lease ends, and Patroni demotes Postgres when it cannot renew the lock. If Patroni does not demote (it is frozen or starved of CPU), the agent kills the Postgres container 2 seconds before the lock can expire. Nothing serves until a second etcd member returns. Then Patroni elects a leader, and its agent claims and starts Synapse. | At the latest, from the design (D58): Synapse is down within 20 seconds of the loss (`auto.serve_lease`): it gets SIGTERM 13 seconds and SIGKILL about 18 seconds after the last read that confirmed its lease, and that read began before the loss. Patroni demotes Postgres up to about 23 seconds after its last renewal of the lock. If it does not, the agent's kill comes up to about 28 seconds after the loss, or up to about 33 seconds when etcd's leadership changed shortly before the loss, because a new etcd leader gives the lock a full `ttl` plus etcd's 5-second election timeout again (D43). So Postgres is read-only within 35 seconds of the loss in every case. Measured (NoQuorum): Synapse stopped after 12.6 to 12.7s, and Postgres was read-only after 18.1 to 23.5s when Patroni demoted it. In one CI run, the agent had moved etcd's leadership a second before the loss, and Patroni, starved of CPU, did not demote; the agent killed Postgres 30.7s after the loss. The leader served again 9 seconds after the other nodes came back. | `status` exits 1: `the coordination store has no quorum (N of 3 members healthy): no node can hold the leader lock`. |
| The witness is lost | The leader keeps serving. etcd's leadership is on a data node's member (D43), so etcd holds no election. If the witness's member led, which happens only while the leader's agent cannot reach that member or its placement is held or turned off, etcd has no leader for up to about 10 seconds, and the leader's Patroni may demote while it lasts, as in the next row. | Measured (WitnessLost): no failed request. Measured once with the witness's member leading: etcd had no leader for 9.6s; Patroni demoted 11.4s after the loss and promoted again 1.8s later; Synapse restarted on the same node at the next epoch, and 36 requests failed over about 7 seconds. | The warning `auto.quorum`: `the coordination store tolerates no further failure: 2 of 3 members are healthy (unreachable: ...); losing one more member stops the homeserver`. Under the etcd members, `leadership: <node>'s member (term N)`. |
| The standby is lost | The leader keeps serving. A standby that comes back streams again by itself. With `auto.etcd.place_leader: serving`, etcd's leadership is on the leader's own member, and nothing else happens. With `standby` (the default), it is on the standby's member (D43), so etcd elects a leader among the other two; the leader's agent then keeps leadership on its own member until the standby is back. While etcd has no leader, up to about 10 seconds, the leader's Patroni may run out of retries for its lock's renewal and demote: then Synapse stops, and the same node serves again at the next epoch, with no failover and no lost write. A model of Patroni's renewal puts this at about 1 loss of the standby in 10. | Without a demotion, no failed request (StandbySiteLost). With one, as measured in the row above: Postgres read-only for about 2 seconds, a Synapse restart, and about 7 seconds of failed requests. The standby streamed again 5 seconds after it booted. | As in the row above. After a demotion, the agent log says why it stopped Synapse, and the epoch is one higher. |
| A node's certificate nears its end or expires | From 30 days before the end, `synha auto check` fails on that node, and the serving node's agent keeps etcd's leadership off that node's etcd member (D43), moving it at once if it leads there. A member whose certificate has expired keeps the connections it has but gets no new one: no member or client can connect to it. With leadership elsewhere, nothing else changes until that etcd restarts; then it cannot rejoin, and etcd tolerates no further failure. If its member leads when the certificate expires (the agent could not move it before), the lease renewals that the other members pass to it fail, and the serving node's Patroni may demote; the serving node's agent moves leadership off it over a connection that accepts the expired certificate, while that member's etcd has not restarted and for at most 7 days after the expiry. Renew the certificate; see [Renew certificates](auto-runbooks.md#renew-certificates). | Measured before D43's certificate rule (CertExpiry, one run): with leadership on the expired member, the restart of its etcd cost an etcd election and a Patroni demotion, and Synapse restarted at the next epoch. The move off a member within 30 days and the move past expiry are not measured yet (CertExpiry, ExpiredEtcdLeader). | On that node, the warning `certificate: node.crt expires ...`. On the serving node, the etcd `leadership` line names the certificate (`has a certificate that expires at ..., in 20 days, less than the 30 days leadership needs`). When the member that leads etcd has an expired certificate, `status` on every node exits 1 with the problem `etcd's leader is <node>'s member, whose certificate expired at ...` and what to do. |
| The agent restarts or is upgraded on the leader | Synapse keeps running. The new agent process finds the lease in its state file, still valid, and claims the same epoch again. The proxy cannot reach `/leader` while no agent runs, because the agent serves it. | Measured: a restart took 0.22s, and the claim followed 0.41s later, with 0.28s of failed requests (AgentRestartOnLeader). A recreate of the agent container took 1.2s, and Synapse kept running with at least 11.5 seconds of its lease left (AgentUpgradeOnLeader). | Nothing once the new agent runs. |
| The agent stays stopped, or freezes, on the leader | The proxy stops sending traffic to the node at once, because `/leader` gets no answer. The agent no longer renews the lease, so the lease watcher stops Synapse at the end of the last lease the agent wrote. Patroni keeps the lock, so the standby does not take over: no node serves until the agent runs again. An agent that resumes, or starts again in the same boot, after its lock's deadline has passed treats this as a lapse (see [A node frozen longer than the lock](auto-runbooks.md#a-node-frozen-longer-than-the-lock)): it kills its Postgres container once, and starts it again when a read shows that Patroni kept the lock. | Synapse gets SIGTERM 13 seconds after the agent's last confirmation and SIGKILL about 18 seconds after it. Not measured end to end for a stopped or frozen agent; the watcher's stop without the agent is measured in the engine row below. | `status` gets no answer from the agent and exits 2 after up to 30 seconds. Synapse's container log says `the serving lease ended`, and the container exits with code 78. |
| The container engine stops answering on the leader | While etcd confirms the lease, Synapse keeps serving: the agent writes the lease file without the engine. Anything that needs the engine (a start, a stop, a kill of Postgres) waits and is tried again when the engine answers. If the leader also cannot confirm its lease (it is cut off from etcd), `/leader` answers `503` from the stop point on, and the lease watcher stops Synapse without the engine. See [The container engine does not answer](auto-runbooks.md#the-container-engine-does-not-answer). | Measured with the leader also cut off (EngineStallOnLeader, two runs): Synapse down 0.37s to 0.57s after its stop point, 13.6s to 13.7s after the cut; the other node's Synapse started 47.0s to 47.5s after the cut. | The warning `engine.unresponsive`: `the container engine does not answer: looking up container ... has waited 5s or longer (since ...); synha cannot start, stop or kill containers through it meanwhile`. While a stop of Synapse waits, `auto.lease` says that whether it is stopped is not known. `auto.fence`, only when the fence would kill Postgres (this node lost the lock, or its lock is about to end, and its Postgres may accept writes; never on a node that holds the lock with time left or on a standby whose Postgres is a replica): if the engine does not answer the lookup, the agent's Postgres session fails as well (it looks its container up through the engine), and Patroni's API is asked instead: for a primary, `the Postgres container was to be killed because ... (Postgres: primary, ...), but the container engine did not answer the lookup of its container (...), so it was not killed and whether it is down is not known; synha tries again at every look`; with no answer that settles the role (Patroni frozen too), `the Postgres container is due to be killed because ..., unless a look once the container engine answers finds Postgres unable to accept writes (a replica, or not running); whether it is a primary is not known (...). It was not killed because the container engine did not answer the lookup of its container (...)`; for a running replica, nothing. If the engine does not answer the kill, `the Postgres container was to be killed because ..., but the container engine did not answer (...), so whether it is down is not known`. Once the kill is confirmed, `the Postgres container was killed at ...`, with `(the container engine did not answer the kill: ...; the container was found down after it)` when only a look after the kill showed it down; that message stays as the record of the kill. The "not known" message goes without a kill when a look finds nothing to kill, Patroni reports a running replica, or this node holds the lock again. |
| Patroni freezes on the leader (its process stops; Postgres runs) | Patroni neither renews the lock nor demotes, and its REST API does not answer. The agent kills the Postgres container 2 seconds before the lock can expire, so the old primary cannot accept writes once the other node promotes. The restart policy brings Patroni back. Usually it renews the lock in time and the node stays the leader; otherwise the other node takes over after the wait. | Measured (PatroniFrozen, two runs): Postgres killed 26.7s to 27.2s after the freeze, 2.4s to 2.5s before the lock could expire; the node stayed the leader in both. In an earlier run where the lock moved, the new primary was writable after 30.1s and its Synapse started after 53.9s. | The warning `auto.patroni` (`...; Synapse keeps running only as long as the serving lease is confirmed in the store`), then `auto.fence`: `the Postgres container was killed at ... because ...; it is started again so that Patroni rejoins it as a replica`. |
| Patroni is paused (maintenance mode) and the leader is cut off | A paused Patroni neither fails over nor demotes. The cut-off leader stops Synapse when its lease ends and kills its Postgres container 2 seconds before the lock can expire. Once you resume Patroni from the other side, that node takes over after the wait. Writes that the cut-off leader acknowledged after the standby's last received write are lost. | Measured (LeaderPaused, two runs, resumed about 6s after the cut): Synapse stopped after 12.7s to 13.3s, Postgres killed after 26.5s to 27.1s (2.3s to 2.4s before the lock could expire), the new primary writable after 29.8s to 37.9s, and its Synapse started after 52.6s to 61.6s. 61 and 65 acknowledged messages were lost. | The warning `auto.paused`: `Patroni is paused (maintenance mode): it neither fails over nor demotes a primary that loses the store ...`. |
| The whole leader node freezes, or its host suspends, for longer than the lock's `ttl` | Nothing on the node runs. Patroni's lock expires, and the other node promotes and starts Synapse after the wait. When the node resumes, the lease watcher kills Synapse at its first check, because the lease ended while the node stood still (the watcher reads the boot clock, which counts a suspend too). The agent kills its Postgres container at its first check and keeps it stopped until a read shows what happened meanwhile; then Patroni rejoins it as a replica of the new leader. Until the kill, the old primary can commit writes from clients still connected to it; they are lost when it rejoins. See [A node frozen longer than the lock](auto-runbooks.md#a-node-frozen-longer-than-the-lock). | Measured with every container of the node paused for about 2 minutes (FrozenWholeNode, two runs): the other node writable after 29.7s to 43.6s, and its Synapse started after 53.8s to 66.4s. On resume, Postgres was killed after 0.13s to 0.14s and Synapse stopped after 0.30s; the old primary committed writes for 0.06s to 0.12s; no acknowledged message was lost. A host suspend is not measured end to end; the watcher's kill on resume is measured at 0.47s to 0.49s after `podman unpause` of Synapse's container. | On the resumed node, `status` exits 1 until the lapse is resolved: `this node's leader lock ended at ... while the node was gone (frozen, paused or starved: its agent did not run), noticed at ... (D36); since then node-b has served at epoch ...`. |
| The wall clock steps | A backward step changes nothing: the monotonic and boot clocks still end the lease. A forward step past the leader's stop point (a step of more than about 12 seconds with the example settings) ends it on the wall clock for the agent and the watcher alike: Synapse stops once and starts again under the next confirmation, at the same epoch, with no failover. On the leader, a forward step past the lock's deadline (more than about 20 to 30 seconds, depending on when Patroni last renewed the lock) also counts as a lapse. The agent's next read resolves it, because Patroni kept the lock. If the step lands while the agent is between a read and its next check, or while the agent runs late, it first kills its Postgres container once and starts it again after that read. | Not measured end to end (the suites' nodes share the host's clock); from the design, the model checker, and unit tests. Expect one Synapse restart, and in the rarer case a Postgres restart too. | While the lease is over, the `Lease` line says `ENDED: the wall clock is ... past the last confirmation of the leader record`. After a step past the lock's deadline, the agent log says `THIS NODE'S LEADER LOCK LAPSED`, with how long ago the wall clock passed the deadline, and then that the lapse is resolved; after a kill, the warning `auto.fence` says that the container was killed. |
| The agent cannot write the lease file | The lease watcher keeps the last lease it read and stops Synapse at its end. The agent refuses to start Synapse while the file cannot be written. The node keeps the lock, so the standby does not take over: Synapse stays down until the file can be written. | Synapse stops at most 13 seconds after the last lease that reached the file. Not measured end to end; unit tests. | The warning `synapse.lease_file`: `Synapse's serving lease file could not be written (...); its lease watcher stops Synapse at the end of the lease it last read, and a start of Synapse is refused (D39)`. A write that takes longer than 1 second gets its own text in the same warning. |
| Synapse's container has no lease watcher (it was created from an older compose file) | The agent refuses to start Synapse in it. A Synapse that already runs in such a container, for example after an agent upgrade, keeps running without the watcher's protection. | Until you recreate the Synapse container from the current compose file. | The warning `synapse.lease_watcher`, which says how to recreate the container. `synha auto check` fails the row `synapse start gate`. |
| Synapse fails to start on the leader (a `homeserver.yaml` it refuses, a crash at boot, an image the engine cannot start) | The node keeps the lock and its serving record, and the standby does not start Synapse. The agent starts Synapse again with a growing wait from each start's attempt: 5, 10, 20 and 40 seconds, and then every 60 seconds (design D54), instead of once a second. A start fails when the engine returns an error, or when the container stops, or is restarted after failed health checks, before Synapse has passed a health check since that start; a start that the agent itself refuses (the sequences above, the lease file) does not count. The count ends when Synapse passes a health check, when the node may no longer run Synapse, and at a new epoch; restarting the agent also starts it from zero. Stops never wait: a node that loses the lock stops Synapse and releases its record as before. Failed starts do not count toward `auto.patroni.handover_after_restarts`, so the agent does not hand the lock to the standby for them. | The first five starts come in about 75 seconds, then one a minute. After a fix, Synapse starts at the next due time, at most 60 seconds later. Not measured end to end (SynapseStartBackoff is written but has not run); unit tests. | The Synapse line `stopped, start BACKING OFF after 3 failed starts in a row (last: the container stopped (exit code 1) before Synapse passed a health check); next start at ...`; the problem `this node holds the leader lock but Synapse is not running (3 failed starts in a row; the next start is at ...)`; the warning `synapse.start_backoff`: `Synapse failed to start 3 times in a row (...)`. In `--json`, `node.synapse.start_failures`, `start_failure` and `next_start`. |
| Synapse's sequences cannot be written to the WAL before a start | The agent does not start Synapse and tries again at every tick. The node keeps the lock, so Synapse stays down until a write succeeds. A missing Synapse database refuses the start the same way. See [stream positions after a switchover and back](#stream-positions-after-a-switchover-and-back). | Each attempt takes at most 10 seconds; the next follows a second later. A lasting failure is not measured end to end; unit tests. | The warning `synapse.sequences`: `Synapse is not started: the values of its database sequences could not be written to the WAL (...)`. |
| The leader's Postgres data volume fills up | If Postgres stays up but cannot write, the agent hands the lock to the standby, which starts Synapse without a wait. If Postgres crashes, Patroni fails over. Once you free space, the old leader rejoins as a replica by itself. See [Disk full on the leader](auto-runbooks.md#disk-full-on-the-leader). | Measured (LeaderDiskFullStaysUp): the decision 20.65s after the volume filled, the new primary writable after 21.3s, and its Synapse started after 22.4s. With a crash (LeaderDiskFullCrashes): the new primary writable 4.1s after the crash, and its Synapse started after 4.8s. No acknowledged message was lost in either. | `status` exits 1: `the Postgres data volume is full: a test write of one block failed (...)`, and after the handover `this node gave up leadership at ... to ... because its Postgres data volume was full (D37)`. |
| etcd loses all its data on every member | Every data node stops Synapse, and Patroni demotes Postgres. When etcd runs again, empty, the agents hold the store as lost: nothing is claimed, and Postgres stays stopped until you restore the cluster. See [Restore after losing etcd entirely](auto-runbooks.md#restore-after-losing-etcd-entirely). | Measured (WholeEtcdLost): Synapse stopped 12.0s after the quorum was lost, and Postgres was read-only 16.0s after. With the runbook's steps run by the test, Synapse served again 49 seconds after the designation of the node to restore from. | `status` exits 1: first `the coordination store has no quorum (0 of 3 members healthy)`, then `the coordination store is held as lost (the store holds no leader record, although this node knows that epoch N existed in it: ...)` until `synha auto accept-store`. |
| etcd is restored from an older snapshot, or a majority of its members loses writes it had acknowledged | A node whose read shows the leader record at a lower revision, or a lower epoch, than an earlier read showed holds the store as lost, as in the row above, until `synha auto accept-store`. Some restores go unseen; see the limits below. | Not measured end to end; the model checker and unit tests. | `status` exits 1: `the coordination store is held as lost (the store's leader record is at revision ..., although this node read it at revision ...: ...)`. |
| The old leader's file sync still runs when the other node takes over (its tick is late, or its agent is stuck) | The old leader's agent cancels the sync cycle at its stop point, without its tick. Whatever the old leader does, the new leader stops the push before its Synapse starts and takes no other push until it is a standby again with Synapse stopped: its agent removes the marker that lets pushes in, and the sync sidecar stops a push within about a second once the marker is gone. What the push completed lands before the new leader's Synapse starts, and it deletes nothing unless its transfer had ended. | The start waits up to 3 seconds for a push to stop. Not measured end to end; from unit tests and a test of the sidecar's forced command. | While a push holds the start back, the warning `sync.receive`. On the old leader, the failed cycle says `refusing to write: this node serves, or is about to`. |
| The disk under the agent's state file stops taking writes | The watchdog's kills, the reads of etcd and the ticks do not wait for it: the agent keeps its state in memory and writes it in the background. A release of the leader record and a start of Synapse wait for the state file, at most 5 seconds each, and are not made while it cannot be written: a leader that gives up its record does not release it, so the other node takes over after the wait instead of at once. | Each release or start attempt waits at most 5 seconds. Not measured end to end; from unit tests. | The warning `auto.state`: `writing the auto-mode state file ... has taken more than 5s`, or `cannot write the auto-mode state file`. |
| The node that a rewind copies from is lost during the rewind (its host dies, or the link drops traffic without a reset) | Patroni on the rewound node waits for `pg_rewind`, and its Postgres stays stopped. With the Patroni image's libpq keepalives (design D52), the connection ends after 2 minutes in which the other side answered nothing, `pg_rewind` fails, and Patroni tries again in its next cycle, from whichever node leads then. A slow link that still answers is not cut. On rootless Podman between hosts the container's connection ends at Podman's network helper (pasta or slirp4netns), and the wait can last as long as before; `synha rejoin` then stops the rewind and copies the database instead. | About 2 to 2.5 minutes until Patroni acts again. Without the keepalives: about 15 minutes or more (13 min 48 s seen in the degraded suite, SlowLink). Not measured end to end with them. | `Patroni reports Postgres stopped`. Patroni does not report that a rewind runs; the Postgres container's log repeats `running pg_rewind from <node> in progress` every 10 seconds. |

### How long `synha status` takes while a site is dark

A site that is powered off behind a VPN drops packets instead of refusing
connections, so every question to its etcd member or its agent waits for its
timeout. `synha status` waits for its reads of the store, Patroni and Postgres
as always. It stops waiting for a member or a peer that did not answer the
previous `status` either, one second after the reads are done and a majority
of the etcd members have answered and agree on a leader (design D56). The
member line then says `UNREACHABLE: no answer within 1.12s; ...`, the `Peer`
line `UNREACHABLE (no answer within 1.12s; ...)`, and the JSON output sets
`no_answer_within` on that member or peer. The checks that `status` adds
(alarms, database size, etcd's cluster version) skip the members that the
agent reported unreachable.

With one site dark, on the witness and on the surviving data node alike, the
first `status` after the site went dark takes about 5 seconds, and each one
after that about 1 second plus six round trips between the sites (about 1.6
seconds at 100 ms). These times are derived from the code's timeouts, not
measured. A member that answered the previous `status` is always waited for,
so a slow link does not show a live member as unreachable. When the members
that answer do not show quorum, `status` waits up to 5 seconds for every
answer, as before. `synha auto check` asks every member in full, but asks the
members and the kinds of probe at the same time: with one member dark it takes
about 7 seconds with the defaults (the read-time row waits twice the agent's read
budget, at most 10), not the sum of the timeouts (about 20 seconds or more).

### Known limits in automatic mode

- **Patroni stuck while the container engine hangs.** The agent kills a
  primary whose Patroni stopped renewing the lock through the container
  engine. If the engine does not answer and Patroni neither renews the lock nor
  demotes, nothing stops the old primary. The lock expires, the other node
  promotes, and the old primary still accepts writes from clients connected to
  it. Synapse is not among them, because the lease watcher stopped it. The
  agent tries the kill again as soon as the engine answers; meanwhile `status`
  shows `engine.unresponsive` and `auto.fence`. To cover this case, set
  `auto.patroni.watchdog` and give the Postgres container `/dev/watchdog` (or
  load `softdog`): the kernel then resets the node when Patroni stops feeding
  the watchdog, whatever the engine does.
- **Writes on a frozen primary.** A node that freezes or suspends for longer
  than the lock's `ttl` can commit writes from connected clients for a moment
  after it resumes, before its agent kills Postgres. These writes are lost when
  it rejoins. Only synchronous replication or a hardware watchdog removes that
  window.
- **A frozen agent stops Synapse but does not fail over.** Patroni keeps the
  lock, so the other node cannot claim it. The node does not serve until the
  agent runs again or you stop that node's Postgres container.
- **A restored etcd snapshot.** A node does not notice a restore that happened
  entirely between two of its reads when both show the same or a higher
  revision (the other node's reads usually see it), and a restore can undo
  writes that the agents had acknowledged. The runbooks never restore etcd from
  a snapshot. If you must, restore with `--bump-revision` and
  `--mark-compacted`, so that etcd never reuses a revision.
- **No history after a reboot.** A node that reboots, or whose agent state file
  is lost, does not know whether its lock lapsed while it was gone; Patroni's
  own rules apply.
- **Fencing turned off.** With `auto.fence_postgres: false`, nothing kills a
  primary whose Patroni hangs, and the lapse handling is off. `status` shows
  the warning `auto.fence_off`.
- **A process in uninterruptible sleep**, such as one blocked on a hung file
  system, dies only when the kernel lets it. No stop or kill from user space
  can end it sooner. A file push stuck that way into a node keeps that node
  from starting Synapse (warning `sync.receive`) until it ends. So does a
  write of the receive marker that the volume does not answer: the agent does
  not remove the marker until that write has returned, since the write could
  land after the removal.
- **A crash right after a kill.** The agent kills its Postgres container
  without waiting for the record of the kill to reach its state file, so that a
  slow disk cannot delay the kill. If the agent or the host crashes in the
  moment between the two, the restarted agent does not know that it killed the
  container, and does not start it again. The node is safe: it has no database,
  so it does not serve. Status shows the warning `postgres.stopped` with the
  container's exit code (137 for a kill). Start the container with
  `compose start postgres`. synha does not start it by itself: the container
  engine does not record who stopped a container, and the same state follows
  an operator's stop or kill.
- **One data node's loss costs an etcd election.** With
  `auto.etcd.place_leader: standby` (the default), the leader's agent keeps
  etcd's leadership on the standby's member (design D43), so that the loss
  of the leader, or of the witness, costs no etcd election. The loss of the
  standby then does, and about 1 time in 10 the leader's Patroni demotes
  while etcd has no leader, which restarts Synapse on the same node (see
  [Failures and responses in automatic
  mode](#failures-and-responses-in-automatic-mode)). A standby that is often
  lost, such as a home server on a residential connection, meets this at
  each outage. With `serving`, the loss of the standby costs nothing, and
  the loss of the leader takes the longer failover instead: writable after
  48 to 53 seconds rather than 29 to 33. See [Choose where etcd's leadership
  stays](configuration.md#choose-where-etcds-leadership-stays). When the
  leader's agent cannot place etcd's leadership for 3 minutes, for example
  because the witness's member leads and the leader cannot reach it,
  `status` shows the warning `auto.etcd_leader` with the reason.
- **etcd's cluster version stays at 3.0.** Every member runs etcd 3.5, and
  the cluster has quorum, but the etcd leader cannot read the version of one
  member because that member's peers cannot connect to its peer port: a
  firewall blocks the port, or the peers' source address is rewritten (NAT, or
  a VPN node that advertises subnet routes and masquerades the traffic it
  forwards to a published container port), so the member's check of the peer
  certificate fails. etcd then keeps the cluster version at 3.0. Patroni
  refuses to start with `Detected Etcd version 3.0.0 is lower than 3.1.0`.
  `synha auto check` fails in the row `etcd cluster version`, and `synha
  status` shows a problem. In the log of the member that refuses (`compose
  logs etcd`), look for lines that name a peer address and `does not match any
  of DNSNames` or a timeout. Fix the path so that the peers arrive with their
  own address: remove the masquerade for the peer port, or run that etcd member
  with host networking and listen URLs bound to the node's address on the
  private link. The cluster version rises by itself after the
  leader can read every member again.
- **A lost peer on rootless Podman between hosts.** The Patroni image ends
  a `pg_rewind`, base backup or walreceiver connection whose other side has
  answered nothing for 2 minutes (design D52). On rootless Podman, traffic to
  the other host leaves through Podman's network helper (pasta or
  slirp4netns), which answers the container's keepalive probes itself. A
  connection that waits for an answer with nothing of its own outstanding
  then waits until the kernel gives up, as before: a rewind can hold the
  node's Postgres stopped for 15 minutes or more. Run `synha rejoin` on that
  node to stop the rewind and copy the database (see
  [A replica cannot catch up](auto-runbooks.md#a-replica-cannot-catch-up)).
- **The sync sidecar and the agent upgraded apart.** A sync sidecar from the
  release that adds the receive marker (design D40) refuses every push until
  its node's agent runs that release too. See
  [Rolling upgrade](auto-runbooks.md#rolling-upgrade).

## Data-loss caveats

These limits are properties of the design. They are not bugs, and a better
configuration cannot remove all of them.

### Asynchronous failover can lose the last seconds of writes

With the default asynchronous replication, the leader commits before the
standby has the data. If the leader is lost, whatever the standby had not
received is gone. This is usually a few seconds of writes, as long as the
link between the nodes carries the rate at which the leader writes WAL.

On a link that does not (the tests use 300 ms of latency each way with 5%
packet loss, which carries about 13 KB/s), the standby can stay connected and
still fall minutes of writes behind. If the leader then demotes itself, the
standby can take over as long as it is within `auto.patroni.maximum_lag_on_failover`
(16 MiB by default), and everything it had not received is lost. In one test
run that was 331 messages, 66 seconds of writes. The loss is bounded by that
setting, not by time. A lower value stops such a takeover, but then ordinary
bursts of lag can leave the cluster without a leader until the old one returns
or you run `synha promote`.

When the leader's Patroni cannot reach etcd, it demotes the leader by shutting
Postgres down, and Postgres waits to send the last WAL to the standby before
it stops. On a slow link that wait took 15 to 35 seconds in the tests, and
Patroni does not renew its lock during it, so the lock expired and the standby
took over. The agent therefore limits that wait (design D50): once Postgres
has written its shutdown checkpoint and the lock has
`auto.patroni.demote_stop_margin` (8 seconds by default) or less left, the
agent ends the shutdown at once. Patroni then starts Postgres again as a
replica and, if it can reach etcd before the lock ends, keeps the lock and
promotes the same node again: nothing is lost, and Synapse restarts on the
same node at the next epoch. If the lock ends anyway, the standby takes over
as before, and it also lacks what the leader would have sent in those last
seconds. The agent does not limit the shutdown of a switchover or failover
that you or the agent asked for, because that shutdown is what lets the new
leader start with every write. `synha status` counts the cuts on the
`Fencing` line (`cut Patroni's shutdown short N time(s)`), and the agent log
says `cut Patroni's shutdown of this primary short`. To keep the old
behavior, set `auto.patroni.demote_stop_margin: 0s`.

Before Patroni promotes a node, the `pre_promote` hook in the Patroni image
reserves a timeline number in etcd (design D45). On a slow link that takes
longer, and the hook has up to `ttl` minus `loop_wait` for it (20 seconds with
the defaults; design D51) while Patroni keeps renewing the lock. If etcd does
not answer in that time, the hook refuses the promotion: Patroni releases the
lock and stays out of the leader race for `ttl` seconds, so no node may lead
for that long. The Postgres container log then says `promotion refused: etcd
did not answer: ...`, with what each etcd member returned and how much of the
time was used. Each etcd request that got no answer is logged before that
(`etcd did not answer the read of the reservation` or `etcd did not answer
the reservation of timeline ...`), and a reservation that succeeds ends with
`took N s`.

`synha status` shows the lag while the nodes are connected. `synha promote`
shows the lag at last contact before you confirm, and the age of the last
transaction the standby replayed. After the leader is lost, these numbers are
the best estimate available. Anything the old leader committed after them is
lost.

The loss is more than missing messages:

- **Stream positions can rewind.** Synapse hands out ever-increasing stream
  positions to clients and to other servers. After the standby takes over with
  older data, it can issue positions that clients and remote servers have
  already seen. Clients can then miss events, show a stuck or inconsistent
  timeline, or need a full re-sync.
- **End-to-end encryption one-time keys can be reused.** Devices upload
  one-time keys to the server, and other devices claim them to start
  encrypted sessions. If keys were claimed on the old leader and the claim was
  lost, the new leader can hand the same key out again. Sessions that use a
  reused key can fail to decrypt. Affected users can see messages they cannot
  decrypt, and their clients can need to reset the session or log in again.

`synha` cannot detect or repair either problem. Tell your users to expect that
some clients need a re-sync or a fresh login after an unplanned failover.

A planned [switchover](runbooks.md#planned-switchover) does not have these
problems. It stops Synapse, waits for the standby to replay every transaction,
and then promotes it, so it loses nothing.

### Stream positions after a switchover and back

Postgres writes a sequence to the WAL 32 values ahead of the value it hands
out, so a promoted standby starts with its sequences up to 32 ahead of the old
leader's own copy. Synapse reads its stream positions from these sequences
when it starts, and gives clients tokens with them. Before the agent wrote the
sequences to the WAL before each start, a switchover and a switchover back
could leave the leader below the tokens that clients got from the other node,
even though no data was lost. Synapse then logs `Got to-device.since from the
future` or `Bounding token from the future`, and those clients get no
to-device messages, and so no new room keys, until the stream passes their
token. Messages written at the positions in between never reach them.

The agent now writes the current value of every sequence in the Synapse
database to the WAL before every start of Synapse, in both modes. See
[Stream positions and sequences](how-it-works.md#stream-positions-and-sequences).
This covers switchovers, and failovers where the standby received the
leader's WAL. It does not cover writes lost in an asynchronous failover. See
the section above.

A cluster that ran an earlier version can already have such clients. To
repair it, see
[Repair stream positions after a switchover and back](runbooks.md#repair-stream-positions-after-a-switchover-and-back).

### Synchronous replication avoids the loss and costs availability

`replication.synchronous: true` makes each commit wait until the standby has
the data. No committed write is then lost in a failover. The cost is that
writes stall when the standby is unreachable, so Synapse stops accepting
changes while the link between the nodes is down or the standby is offline.

The configuration decides the mode. When `replication.synchronous` is `true`,
the agent turns synchronous replication on once the standby is streaming. When
it is `false`, the leader clears `synchronous_standby_names` and reloads
Postgres, if it finds the setting still in place. To turn synchronous
replication off, set `replication.synchronous` to `false` and restart the agent.
The agent reads its configuration only at start. A standby that drops out does
not turn synchronous replication off, so writes stall until it returns or you
change the configuration. `promote` and `switchover` turn it off on the new
leader, and the agent turns it on again when the old leader streams, if you
configure it.

`status` shows the mode that is in effect (`async` or `sync (<standby>)`), and
warns when synchronous replication is on and the standby is not in sync.

### Media since the last sync is missing after an unplanned failover

The leader pushes files every `sync.interval`, 30 seconds by default. Media uploaded since the last successful cycle exists only on the lost leader. Postgres replicates continuously, so after an unplanned failover the new leader's database usually has the upload and the message that refers to it, but not the file. Those downloads fail.

`synha promote` runs no final file sync, because the old leader is not available. The prompt shows the time of the last successful media sync.

When the old leader comes back and you rejoin it, the new leader's next push deletes the files that only the old leader has. For `sync.rescue_window` (24 hours by default) after a node that served starts taking pushes again, it keeps what a push deletes or replaces instead: rsync moves each such file to `.synha-rescue/<stamp>/` under `sync.root`, at its path from the root, with its owner, mode and times. `status` on that node shows the warning `sync.rescued` with the number of kept files, their size and the directory. To copy the missing files to the leader, see [Restore media that a push deleted](runbooks.md#restore-media-that-a-push-deleted). The agent removes each push's kept files `sync.rescue_keep` (14 days by default) after the push. If the rescue directory reaches `sync.rescue_max` (2 GiB by default), the window ends early, `status` shows `sync.rescue.cap`, and later pushes delete without keeping.

A planned switchover runs a final sync first.

For very large media stores, consider storing media in S3-compatible storage with `synapse-s3-storage-provider` instead. `synha` does not manage this.

### Deletions on the new leader stay on the old leader for a while

The rescue window keeps everything a push deletes or replaces, because the old leader cannot tell a file the new leader lacks from a file the new leader deleted. So, for `sync.rescue_window` after a node that served starts taking pushes again, these stay on its disk, in `.synha-rescue` under `sync.root`, for up to `sync.rescue_keep` (14 days by default):

- Media that a user deletes on the new leader, and media that an admin purges or that a retention policy removes there.
- The old versions of config files that you change on the new leader, such as `homeserver.yaml`.

This happens after every switchover, planned or not, on the node that served before it. If such a file must not stay (for example, after a purge for legal reasons), remove it at once on that node. To remove all kept files, run this on the node that keeps them:

```sh
docker exec synha-agent sh -c 'rm -rf /data/.synha-rescue/2*'
```

A backup that archives the Synapse data directory should exclude `.synha-rescue` (for example `tar --exclude=.synha-rescue`). The agent makes it owned by the owner and group of the data directory, mode 0700, so a backup that runs as that owner can read it; a directory that an older release made as root is corrected the next time a rescue window is open. With Podman, use `podman` (or `sudo podman`) instead of `docker`. Replace `/data` if your `sync.root` is different. The command removes only stamp directories, whose names start with the year. A push that runs at that moment can fail to keep a file; that push fails and the next cycle repeats it. To keep nothing in the next windows, set `sync.rescue_window: 0s` and restart the agent. The restarted agent writes its marker without a window.

### Federation follows only after remote caches expire

If your public DNS name points directly at a node, or you change DNS during a
failover, other Matrix servers keep sending to the old address until their DNS
and delegation caches expire. This can take minutes. Their messages are
delayed, not lost, because remote servers retry.

With a proxy that has a stable address in front, the address does not change at
failover, so this delay does not apply. The proxy remains a single point of
failure.

### A promotion over a newer timeline discards that timeline's writes

In automatic mode, a node that is behind another node's newer timeline does not
become the leader by itself (design D49). This happens when the newer leader is
lost before the other node has received its timeline, for example when that
node's replication connection never reached it. Without this rule, the node
that is behind would promote, and every write the newer leader acknowledged
would be discarded when it returned.

The cost is availability: no node serves until the newer leader runs again. If
it is lost for good, `synha promote --yes` on the other node makes it the
leader. Its prompt says that the writes on the newer timeline are lost. The
command records your acceptance in the node's record for 10 minutes, and it
lets exactly one promotion through. See
[A promotion withheld for a newer timeline](auto-runbooks.md#a-promotion-withheld-for-a-newer-timeline).

The same rule can hold back a node that lacks nothing:

- A promotion that was cancelled after it reserved its timeline number leaves
  the reservation naming a node that never ran on that number. If that node is
  then lost, the other node is refused. `synha promote --yes` on it ends this
  without losing anything.
- Patroni defers to a replica whose WAL position is ahead, whatever its
  timeline. A refused replica that is ahead on an older timeline can keep the
  node with the newer timeline from taking the lock, and neither node leads.
  The agent on the node with the newer timeline ends this (design D53): once no
  node has held the leader lock for `ttl` + 2 x `loop_wait` (50 seconds by
  default), it asks Patroni for a failover to its own node. It does so only
  with two data nodes, when its node runs as a replica on the timeline it
  reserved and the other node is a replica on an older timeline, and when the
  other node cannot have served since. The other node is then rewound, which
  discards what it wrote after the newer timeline forked off. The failover to
  the newer node already gave those writes up. `synha status` on that node
  shows a `Standoff` line with what the agent did, or why it does not act. Run
  `synha promote --yes` on that node to end the standoff at once.

### The old leader's changes are discarded on rejoin

`synha rejoin` rewinds the old leader's database to match the new leader's. It
discards every change that the new leader does not have. It then deletes media
that the new leader lacks, at the next sync. Back up the old leader first if
you need those changes.

## What is out of scope

`synha` does not cover these. Plan for them separately:

- Synapse workers. `synha` supervises one Synapse container.
- Redis.
- Application service bridges and their state.
- Matrix Authentication Service (MAS).
- TURN and other voice or video relays.
- Certificates for the public endpoint, public DNS, and the private link.
- Systemd-managed (Quadlet) Synapse containers. The agent cannot start a
  container that systemd creates, and `init` refuses a container that systemd
  manages.
- A kernel watchdog device for automatic mode. `auto.patroni.watchdog` turns on
  Patroni's watchdog, but giving the Postgres container `/dev/watchdog` (or
  loading `softdog`) is up to you. See
  [known limits in automatic mode](#known-limits-in-automatic-mode).
