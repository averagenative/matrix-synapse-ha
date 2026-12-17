# Failure modes

This page lists what happens when something fails in a manual-mode cluster,
what `synha` does by itself, and what you do. It ends with the data-loss
caveats, which you must read before you rely on failover.

In manual mode the standby never promotes itself. When a node is lost, nothing
changes until you run a command.

The table uses these terms: the leader runs Synapse, the standby holds a
replica, and "the old leader" is the node that was leader before a promotion.
Procedures are in [Runbooks](runbooks.md).

## Failures and responses

| Failure | What happens | What you do |
| --- | --- | --- |
| The leader host dies | Users lose service. The leader's `/leader` endpoint stops answering, so the proxy has no healthy node and returns errors. The standby stays a standby. `synha status` on the standby shows the peer as `UNREACHABLE` and warns. | Confirm that the host is down. Fail over with `synha promote --confirm-old-leader-down`. See [Fail over after losing the leader](runbooks.md#fail-over-after-losing-the-leader). Recent writes can be lost. |
| The standby dies or is unreachable | The leader keeps serving. Replication stops, and the leader warns that the standby is not connected. The replication slot keeps WAL for the standby, up to `replication.max_slot_wal_keep_size`. With synchronous replication on, writes stall until the standby returns. | Restore the standby. When its Postgres starts, it catches up. If the slot was invalidated, run `synha rejoin` on the standby. You have no failover target until it is back. |
| The link between the nodes drops | Both nodes keep their roles. The leader keeps serving and the standby stays a standby. Replication and file sync stop. Each node warns that the peer is unreachable. With synchronous replication on, the leader's writes stall. | Restore the link. Do not promote the standby because the link is down. If the leader is still serving users, promoting creates two writers. See the row for promoting a cut-off leader. |
| The leader reboots while the standby is unreachable | With the default `fencing.on_unconfirmed_start: stay-down`, Synapse stays down, and the agent does not start Postgres either (as long as the engine does not, which needs `restart: "no"` on the Postgres container). `status` shows `Fence NOT PASSED` and a warning that Synapse is not started because the peer is unreachable. The node starts by itself once the peer answers and confirms that no higher epoch exists. | Restore the link, or run `synha start --force` if you know the peer was not promoted. See [Start a leader that waits for confirmation](runbooks.md#start-a-leader-that-waits-for-confirmation). With `start`, Synapse starts at once without confirmation. |
| The old leader returns after a promotion | The agent at the old leader starts and checks the peer. If it sees the higher epoch, it records `demoting` and keeps Synapse and Postgres down. `status` shows a warning that tells you to run `synha rejoin`. If the old leader cannot reach the peer, `stay-down` keeps it down. With `start`, both nodes can serve. | Run `synha rejoin` on the old leader. See [Bring the old leader back with rejoin](runbooks.md#bring-the-old-leader-back-with-rejoin). The old leader's database changes that the new leader lacks are discarded. |
| You promote while the old leader is alive but cut off | Both nodes serve. The old leader runs at the old epoch, and the new leader at the next epoch. Each accepts writes, and the proxy can send users to both. When the link returns, the old leader sees the higher epoch within `fencing.poll_interval` (5 seconds by default) and stops Synapse and Postgres. | Prevent this: before you confirm, power off or isolate the old leader. After the fact, run `synha rejoin` on the old leader. Its writes during the split are discarded. See [the split-brain note](#split-brain-after-a-wrong-confirmation). |
| Synapse crashes on the leader | The agent checks Synapse's health endpoint every `synapse.health_interval`. While Synapse is unhealthy, `/leader` answers `503` and the proxy stops sending traffic to the node. After `synapse.health_failures` failed checks in a row, the agent restarts Synapse in place. The agent never fails over by itself. | Watch `synha status` and the Synapse logs. If Synapse keeps failing, fix the cause. If the node cannot be fixed, fail over. |
| Postgres crashes on the leader | The agent stops Synapse while Postgres is not a writable primary. It starts Postgres, which recovers, and starts Synapse again once Postgres is writable. | Check `synha status` and the Postgres logs if this repeats. If the data directory is damaged, fail over to the standby. |
| Synapse's sequences cannot be written to the WAL before a start | The agent does not start Synapse. `status` shows the warning `synapse.sequences` with the Postgres error, and every tick tries again. Synapse starts as soon as a write succeeds. See [stream positions after a switchover and back](#stream-positions-after-a-switchover-and-back). | Read the error in `status` and the Postgres log. The write needs a writable primary, the Synapse database, and the `postgres.superuser` role. |
| Postgres crashes on the standby | The agent starts Postgres again as a replica, if its last state was a replica. Replication resumes. | Check `synha status`. If `status` says the standby is stopped and was last a primary, run `synha rejoin` on it. |
| The standby falls far behind, or the slot is invalidated | `status` on the leader warns when the slot nears its limit (`unreserved`), and again when Postgres invalidates it (`lost`). An invalidated slot cannot catch up. | Run `synha rejoin` on the standby. It rebuilds the database with a base backup. A larger `replication.max_slot_wal_keep_size` gives a standby that is offline longer more room, at the cost of disk on the leader. |
| File sync fails | The leader keeps serving. The standby's media and configuration grow stale. After `sync.warn_after` (10 minutes by default) without a successful cycle, `status` warns that file sync is behind. | Find the cause. See [File sync fails](#file-sync-fails). Files uploaded since the last successful sync are missing after an unplanned failover. |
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

## Data-loss caveats

These limits are properties of the design. They are not bugs, and a better
configuration cannot remove all of them.

### Asynchronous failover can lose the last seconds of writes

With the default asynchronous replication, the leader commits before the
standby has the data. If the leader is lost, whatever the standby had not
received is gone. This is usually a few seconds of writes.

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

The leader pushes files every `sync.interval`, 30 seconds by default. Media
uploaded since the last successful cycle exists only on the lost leader. After
an unplanned failover, the new leader's database can reference files that it
does not have. Those downloads fail.

`synha promote` runs no final file sync, because the old leader is
not available. The prompt shows the time of the last successful media sync.

A planned switchover runs a final sync first.

For very large media stores, consider storing media in S3-compatible storage
with `synapse-s3-storage-provider` instead. `synha` does not manage this.

### Federation follows only after remote caches expire

If your public DNS name points directly at a node, or you change DNS during a
failover, other Matrix servers keep sending to the old address until their DNS
and delegation caches expire. This can take minutes. Their messages are
delayed, not lost, because remote servers retry.

With a proxy that has a stable address in front, the address does not change at
failover, so this delay does not apply. The proxy remains a single point of
failure.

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
- Automatic failover and witness nodes. Automatic mode is planned.
