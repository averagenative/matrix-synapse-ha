# How it works

This page explains the model behind `synha` in manual mode: one active node,
one standby, and an operator who decides when to fail over. It describes what
the agent does and what it does not do.

Automatic mode, where a witness, Patroni and etcd elect the leader, builds on
the same model. Its setup is in
[`deploy/compose/auto/README.md`](../deploy/compose/auto/README.md) and its
runbooks are in [Automatic mode runbooks](auto-runbooks.md).

## Active/passive, never active-active

A Matrix server name maps to one signing identity and one event history. If
two Synapse processes serve the same server name at the same time, they sign
conflicting room histories. Other servers treat the result as a broken or
hostile server, and you cannot merge the histories afterward.

For that reason `synha` keeps one rule above all others: at most one node runs
Synapse and has a writable Postgres primary at any time. Every design choice
serves that rule, and it is the reason there is no active-active mode.

## Leader, standby, and epoch

Each node has a role, stored in a state file in `state_dir`:

| Role | Meaning |
| --- | --- |
| `uninitialized` | The node has never been in a cluster. The agent takes no action on any container. |
| `leader` | The node runs Synapse and a writable Postgres primary. |
| `standby` | The node runs Postgres as a streaming replica. Synapse is stopped. |
| `demoting` | The node gave up leadership and is not yet a standby. It serves nothing. |

Each node also stores an epoch, a number that starts at 1 when you run `init`.
The epoch increases by one on every change of leader. The node with the
highest epoch that claims to be the leader is the legitimate leader. A node
that sees a higher epoch than its own adopts it. A leader that sees a higher
epoch stops serving.

A node writes its state to disk before it acts on a change. A node that
crashes while giving up leadership comes back as `demoting`, never as
`leader`. A `demoting` node does not serve until you run `synha rejoin` or
`synha promote` on it.

If the state file exists but cannot be read, the agent treats the node as a
possible former cluster member and keeps Synapse down, and `status` reports the
problem. If the file does not exist, the node is `uninitialized`.

## What the agent does

Each node runs one long-lived process, `synha agent`. It owns all state on the
node. Every command you run, such as `synha promote`, is a request to the local
agent over a Unix socket, so two processes never change the node at the same
time. One lock serializes the agent's periodic checks and your commands.
While a command runs, the periodic checks wait.

The agent is also the only thing that starts Synapse. For that reason the
Synapse container must have `restart: "no"`. The Postgres container must have
it too, so that a returning old leader's database does not come up as a writable
primary on its own. `init` and `join` refuse either container otherwise, and
`status` warns if the policy changes later. The agent starts and stops the
existing container through the engine API. It does not create the container
or edit your Compose file. If you stop the agent, it leaves every container as
it is.

When the engine does not answer (a call has waited 5 seconds or longer, or
ended without an answer), `synha status` shows the warning
`engine.unresponsive` until a later call is answered. The agent cannot start
or stop containers meanwhile; see
[The container engine does not answer](runbooks.md#the-container-engine-does-not-answer).
In automatic mode Synapse's start gate also watches the serving lease and
stops Synapse when it ends, without the engine (see the automatic-mode
[node stack README](../deploy/compose/auto/README.md)).

### Each tick

The agent runs a check every 2 seconds, and again on every change of role. It
brings the node in line with its role.

On a leader, each tick does this:

1. It checks the peer and the traffic backend for a higher epoch, at most once
   every `fencing.poll_interval` (5 seconds by default). See
   [Fencing rules](#fencing-rules).
2. If another node holds a higher epoch, the node gives up leadership: it
   records `demoting`, stops Synapse, and stops Postgres.
3. Otherwise, if the fencing check passes, it makes sure Postgres is running
   and is a writable primary. It starts Postgres if needed. If Postgres is
   still in recovery after an interrupted promotion, it promotes it.
4. It starts Synapse only if the node is the leader, the fencing check passed,
   and Postgres is writable. Right before every start, it writes the current
   values of Synapse's database sequences to the WAL. See
   [Stream positions and sequences](#stream-positions-and-sequences). If that
   fails, Synapse is not started, `status` warns, and the next tick tries
   again. If a start fails (the container engine returns an error, or the
   container stops before Synapse passes a health check), the agent waits
   before the next start: 5 seconds after the failed start, then 10, 20 and
   40 seconds, and then 60 seconds for every start after that. The count ends
   when Synapse passes a health check, when the node may no longer run
   Synapse, and when the epoch changes. `synha status` shows the count and the
   next start, and warns with `synapse.start_backoff` (design D54). If any of
   these conditions stops being true, the agent stops Synapse; the wait never
   delays a stop. Synapse is the last thing to start and the first to stop.
5. It announces the node to the traffic backend once Synapse has passed a
   health check, and keeps the announcement through failed checks until
   `synapse.health_failures` of them have failed in a row since the last pass:
   a Synapse that answered requests and misses one check is not withdrawn. It
   withdraws at once when Synapse is not running, when the node may not serve
   (in automatic mode the serving lease has ended: `/leader` answers `503` at
   that moment, whatever the agent has done), and when Synapse is restarted.
   While a check has failed and the node is still announced, `synha status`
   says so (design D48).
6. It keeps the standby's replication slot in place, and turns on synchronous
   replication when you configure it and the standby is streaming. When you
   configure it off, it clears any synchronous setting left in Postgres.
7. It checks Synapse's health endpoint every `synapse.health_interval`. After
   `synapse.health_failures` failed checks in a row, it restarts Synapse in
   place, which also ends the announcement until the new Synapse passes a
   check. A restart of a Synapse that has not passed a check since its start
   counts as a failed start (item 4). The agent never fails over on its own.

On a standby, each tick keeps Synapse stopped, keeps Postgres running as a
replica, and adopts a higher epoch that the peer reports. A standby whose
Postgres is a writable primary is an anomaly. The agent stops Postgres and
warns, and does not start it again until you run `synha promote` or
`synha rejoin`. A standby does not start a Postgres whose last state was a
primary, for the same reason.

On a `demoting` node, each tick keeps Synapse stopped and stops Postgres if it
is a writable primary. The node stays `demoting` until you run `synha rejoin`
or `synha promote`.

A node that has never been initialized does nothing. Installing the agent on a
working server does not disturb it before you run `synha init`.

## How replication, file sync, and traffic fit together

Three separate mechanisms keep the standby ready and send users to the leader.
Each works on its own schedule.

### Database replication

The leader runs Postgres as a primary. The standby runs Postgres as a
streaming replica that follows the leader through a physical replication slot.
The slot makes the leader keep the WAL that the standby has not yet received.
`replication.max_slot_wal_keep_size` (8GB by default) caps that retention, so a
standby that stays offline cannot fill the leader's disk. If the standby falls
behind that limit, Postgres invalidates the slot, and you must rebuild the
standby with `synha rejoin`.

Replication is asynchronous by default. The leader commits without waiting for
the standby, so the standby is usually a fraction of a second to a few seconds
behind. With `replication.synchronous: true`, commits wait for the standby.
See [data-loss caveats](failure-modes.md#data-loss-caveats) for the cost and
benefit of each.

The `init` command prepares Postgres for replication, and `join` copies the
leader's database with a base backup. A promotion runs `pg_promote()` on the
standby. A rejoin of an old leader uses `pg_rewind`, and falls back to a base
backup if the rewind fails. It copies without a rewind when the old leader's
database is on the leader's current timeline, where `pg_rewind` sees no
divergence.

### Stream positions and sequences

Synapse gives clients tokens that hold stream positions, for example the
position of the to-device stream that carries room keys. When Synapse starts,
it reads each position from a Postgres sequence. Postgres writes a sequence to
the WAL 32 values ahead of the value it hands out, so the standby's copy of a
sequence is up to 32 ahead of the leader's own copy.

After a switchover, Synapse on the new leader starts from those higher
values and gives clients tokens with them, even if it writes nothing to the
stream. If nothing on the new leader takes a value from that sequence, no WAL
record carries the higher value back to the old leader. After a switchover
back, Synapse there would start below the tokens that clients hold. Those
clients then get no to-device messages, and no new room keys, until the
stream passes their token, and they never get the messages in between. Room
events and other streams are affected the same way.

To prevent this, the agent writes the current value of every sequence in the
Synapse database to the WAL, unchanged, right before it starts Synapse. It
does this on every start, in manual and automatic mode, in one transaction on
the local primary. The values then reach the standby, so the standby's copy is
never below what Synapse on the leader reads. The transaction waits only for
the local disk, not for a standby, so a missing standby never keeps Synapse
from starting. With a few dozen sequences it takes milliseconds.

A cluster that ran a version without this step can already have clients with
tokens ahead of the leader. To repair it, see
[Repair stream positions after a switchover and back](runbooks.md#repair-stream-positions-after-a-switchover-and-back).

### File sync

The database does not hold the media store, the signing key, `homeserver.yaml`,
or other files Synapse needs. The leader pushes them to the standby with
`rsync` over SSH, every `sync.interval` (30 seconds by default).

- Each cycle syncs the files in `sync.config_paths` first, then the media
  store in `sync.media_path`. The files in `sync.config_paths` are small.
- The standby runs a small sshd sidecar container. It mounts only the synced
  volume and accepts only one restricted `rsync` write command. The host's own
  sshd is not used.
- The leader pushes only while it is the leader, the fencing check has passed,
  no operation has paused the sync, and the peer has reported itself a
  standby.
- A cycle that would delete more than `sync.max_delete` files stops before it
  deletes anything. A cycle also refuses to run when the source directory is
  empty or not mounted, so an unmounted volume cannot empty the standby.

Sync is a separate stream from database replication. A message can reference
media that has not been copied yet. The two streams are not consistent with
each other at a single point in time.

### Traffic switching

The `proxy` traffic backend is the only backend. Each agent serves
`GET /leader` on `traffic.proxy.listen` (port 7481 by default). It answers
`200` with `X-Synha-Node` and `X-Synha-Epoch` headers only on a leader that has
passed the fencing check and has a healthy Synapse. Every other node answers
`503`.

You run a reverse proxy that health-checks `/leader` on both nodes and sends
traffic to the node that answers 200. The proxy needs no change at a
failover. See [`deploy/proxy`](../deploy/proxy/README.md) for HAProxy, Caddy,
and Traefik examples.

The `/leader` endpoint is read-only and has no authentication. Expose it only
on the private link.

The proxy backend keeps no record outside the two nodes. A node cannot ask it
who the leader is, so the peer is the only source of information about a higher
epoch.

## Fencing rules

Fencing is how `synha` keeps a stale leader from serving next to a new one.
The rules never make a node the leader. They only confirm, withhold, or
revoke the leadership that the node's own state already claims.

In manual mode, nothing but you can tell a dead leader from an unreachable
one. For that reason **you are the fence**: when `synha promote` cannot reach
the old leader, it asks you to confirm that the old leader is down. The rules
below limit the damage if you are wrong.

### When a node starts

A node whose state says `leader` must confirm, before it starts Synapse, that
no node holds a higher epoch. This check runs when the agent starts, and
whenever the leader's Synapse is not running and this agent has not yet
confirmed leadership in the current epoch. For example, it runs after a reboot.

The agent asks the peer. Then:

- If the peer holds a higher epoch, the node was superseded. It records
  `demoting`, keeps Synapse and Postgres stopped, and warns you to run
  `synha rejoin`.
- If the peer also claims to be leader at the same epoch, the node refuses to
  start and reports a leadership conflict. This cannot arise from `synha`
  commands. It needs an operator.
- If the peer answers and is not ahead, the node starts Synapse.
- If the peer does not answer, the setting `fencing.on_unconfirmed_start`
  decides.

The one exception is a leader at epoch 1 with no registered peer. No standby
has joined, so no other node can hold a higher epoch, and the node serves.

The agent does not start Postgres as a primary until the check passes.

### While running

A running leader keeps serving when the peer is unreachable. Otherwise, a
standby failure would take the service down. The leader polls the peer, and the
moment it sees a higher epoch, it stops Synapse, stops Postgres, and records
`demoting`.

If the peer claims to be leader at the same epoch, the running leader keeps
serving and reports the conflict. Stopping would risk both nodes stopping.

### On promote

`synha promote` runs on the standby and works in three ways:

- If the old leader is reachable, `promote` demotes it first. The old leader
  stops Synapse and Postgres and reports that both are down. Only then does
  this node take over. If the old leader's reply does not show both stopped,
  `promote` stops and changes nothing on this node. `promote` allows this
  only if this node is a running, streaming replica within
  `replication.switchover_max_lag_bytes` of the leader. Otherwise, taking over
  would discard the running leader's newer data, and `promote` refuses. For
  a planned move, use `synha switchover`.
- If the old leader answers but cannot report its state, `promote` refuses.
  It is up, so it cannot be declared down.
- If the old leader cannot be reached, you must confirm that it is not
  running. You confirm at the prompt or with `--confirm-old-leader-down`. If it
  is running, both nodes serve until the old leader can reach the new one.

The new leader's epoch is one higher than the highest epoch it knows. When the
old leader makes contact again, it sees the higher epoch and stops.

### The `fencing.on_unconfirmed_start` setting

This setting decides what a leader does at start when it cannot reach the
peer and nothing confirms its leadership. It trades safety for availability.

| Value | Behavior | Cost |
| --- | --- | --- |
| `stay-down` (default) | Synapse stays down until the peer answers, or until you run `synha start --force`. | A leader that reboots while its peer is unreachable does not serve, even if the peer is simply offline. |
| `start` | Synapse starts without confirmation. `status` reports `serving without confirmed leadership`. | If you promoted the peer while this node was down, both nodes serve until they can reach each other. |

Choose `stay-down` unless a short outage on a leader reboot costs more than
the risk of two nodes serving. `stay-down` is right for most deployments.

`synha start --force` bypasses the start check for one start. It is logged, and
`status` shows the override. It never overrides evidence of a higher epoch or a
leadership conflict.

## What `synha` does not do

- It does not promote a node by itself. The standby stays a standby until you
  run a command.
- It does not detect that a leader is dead. It reports that the peer is
  unreachable, and you decide what that means.
- It does not protect against a wrong confirmation. If you tell `promote`
  that the old leader is down and it is not, both nodes serve until they
  reconnect. See [Failure modes](failure-modes.md).
- It does not manage the private link, TLS certificates, public DNS, or the
  reverse proxy.
- It does not cover Synapse workers, Redis, bridges, Matrix Authentication
  Service, or TURN. See [out of scope](failure-modes.md#what-is-out-of-scope).
