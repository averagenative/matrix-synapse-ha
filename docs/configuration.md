# Configuration

Each node reads one YAML file. The default path is `/etc/synha/config.yaml`.
Override it with `--config`. In the reference Compose stack, you write
`config/config.yaml` next to `compose.yaml`, and the stack mounts it at
`/etc/synha/config.yaml` in the agent container.

The agent needs this file before it can start, so you write it by hand.
Start from [`config.example.yaml`](../deploy/compose/config.example.yaml).
`synha init` and `synha join` validate it but do not write it.

Keys you leave out take their defaults. Unknown keys are an error, so a typo
does not silently fall back to a default. The agent reports every problem it
finds in one message.

Durations use Go syntax, such as `500ms`, `30s`, `2m`, or `1h`. Paths are
paths inside the agent container.

What a node learns about its peer at `join` (the node ID, addresses, and
sync keys) is stored in `peer.json` in `state_dir`, not in this file.

## Settings that differ per node

These settings have no default or differ between the two nodes. Everything
else is normally the same on both.

| Key | Why it differs |
| --- | --- |
| `node_id` | Must be unique in the cluster. |
| `private_address` | This node's private address. The usual way to set the three advertise addresses below. |
| `listen.advertise` | This node's private address and API port. Derived from `private_address` when not set. |
| `postgres.advertise_address` | This node's private address and Postgres port. Derived from `private_address` when not set. |
| `sync.advertise_address` | This node's private address and sync sidecar port. Derived from `private_address` when not set. |
| `peer.address` | The other node's API address, used by `join`. |

## Top level

| Key | Default | Meaning |
| --- | --- | --- |
| `version` | `1` | The configuration format version. A newer version than the build supports is an error. |
| `node_id` | none, required | The name of this node. Must be unique in the cluster. It must not contain whitespace or any of `/ = ;`. Also used to name the node's replication slot, as `synha_` followed by the lowercase ID. |
| `state_dir` | `/var/lib/synha` | The directory that holds the durable node state (`state.json`), the peer registry (`peer.json`), and the sync host-key pins. Keep it on a persistent volume. |
| `cluster_token_file` | `/etc/synha/cluster-token` | The file that holds the shared secret that authenticates the two agents to each other. `init` creates it, and `join` writes it. |

## `listen`

The agent's own endpoints.

| Key | Default | Meaning |
| --- | --- | --- |
| `listen.peer` | none, required | The `host:port` where the agent serves the inter-agent API. Use an address on the private link, never a public one. In a container, use `0.0.0.0:7480`, and publish the port on the private address in Compose. |
| `listen.control` | `/run/synha/control.sock` | The Unix socket that the `synha` commands use to reach the local agent. It has no token, so protect access to it with file permissions. |
| `private_address` | empty | This node's address on the private link: a host name or IP address, with no port. When set, any advertise address you leave empty is derived from it: `listen.advertise` with the port of `listen.peer` (`7480` if that has none), `postgres.advertise_address` with port `5432`, and `sync.advertise_address` with port `2222`. An address you set explicitly always wins, so set it yourself if you publish a service on a different host port. It must not be a wildcard such as `0.0.0.0`. |
| `listen.advertise` | empty; derived from `private_address` if set, otherwise `listen.peer` | The `host:port` where the peer reaches this node's API. Required when `listen.peer` binds every interface, because the peer cannot connect to `0.0.0.0`. It must name a specific host. |

## `peer`

The other node.

| Key | Default | Meaning |
| --- | --- | --- |
| `peer.address` | empty | The other node's API address. It is only the bootstrap address for `synha join`. It can stay empty. |
| `peer.timeout` | `5s` | The time limit for each request to the peer. |
| `peer.operation_timeout` | `5m` | The time limit for a request that makes the peer do work, such as stopping Synapse and Postgres or promoting its database. |

## `runtime`

The container engine.

| Key | Default | Meaning |
| --- | --- | --- |
| `runtime.engine` | `auto` | `auto`, `docker`, or `podman`. `auto` probes the sockets. |
| `runtime.socket` | empty | The path of the engine's API socket. Empty means probe the usual locations. In the Compose stack, `/run/engine.sock`. |

## `synapse`

How the agent finds and supervises the Synapse container. Set `container` or
`label`, not both. If you set only `label`, the default container name does not
apply.

| Key | Default | Meaning |
| --- | --- | --- |
| `synapse.container` | `synapse` | The container name. |
| `synapse.label` | empty | A container label in the form `key=value`, as an alternative to the name. |
| `synapse.health_url` | `http://synapse:8008/health` | Synapse's health endpoint as the agent reaches it. |
| `synapse.stop_timeout` | `30s` | How long a graceful stop can take before the agent kills the container. |
| `synapse.health_interval` | `10s` | The time between health checks. |
| `synapse.health_failures` | `3` | The number of failed checks in a row after which the agent restarts Synapse in place. Until then a Synapse that has passed a check since its last start stays announced to the traffic backend (`/leader` stays `200`), so the longest a hung Synapse stays announced is `health_failures` times `health_interval` plus a 5 s check timeout: 35 s with the defaults (D48). Set 1 to withdraw at the first failed check. Must be at least 1. |
| `synapse.startup_grace` | `2m` | How long Synapse can take to become healthy after a start before failed checks count. A start after which Synapse stops, or is restarted, before it passes a check is a failed start: the next start waits 5 seconds, doubling to at most 60 seconds (design D54; not configurable). |
| `synapse.start_token_dir` | `/synha-start` | Where the agent writes Synapse's start token, as the agent sees it. The Synapse container mounts the same directory read-only at the same path, and its entrypoint (`deploy/compose/synapse-start.sh`) starts Synapse only with a valid token (design D33). |
| `synapse.lease_dir` | `/synha-lease` | Automatic mode: where the agent writes Synapse's serving lease, as the agent sees it, on a tmpfs volume. The Synapse container mounts the same directory read-only at the same path and names the file in `SYNHA_SERVE_LEASE`; its entrypoint stays the main process and stops Synapse when the lease ends, without the container engine (design D39). Must be an absolute path. Manual mode does not use it. |

## `postgres`

Access to the Postgres container and the Synapse database. Set `container` or
`label`, not both.

| Key | Default | Meaning |
| --- | --- | --- |
| `postgres.container` | `synapse-postgres` | The container name. |
| `postgres.label` | empty | A container label in the form `key=value`, as an alternative to the name. |
| `postgres.data_dir` | `/var/lib/postgresql/data` | The data directory inside the container. |
| `postgres.database` | `synapse` | The Synapse database name. It must use UTF8 encoding and `C` collation. |
| `postgres.superuser` | `postgres` | The role the agent uses for administration, through the local socket inside the container. The reference stack uses `synapse`. |
| `postgres.replication_user` | `synha_repl` | The role the standby streams as. `init` creates it. |
| `postgres.replication_password_file` | `/etc/synha/replication-password` | The file that holds the replication role's password. `init` creates it, and `join` writes it. |
| `postgres.advertise_address` | empty; required unless `private_address` is set | The `host:port` where the peer reaches this node's Postgres over the private link. |

## `replication`

Streaming replication.

| Key | Default | Meaning |
| --- | --- | --- |
| `replication.synchronous` | `false` | When `true`, commits wait for the standby. This avoids losing writes in a failover, and writes stall while the standby is unreachable. The configured value is authoritative: when `true`, the agent turns it on once the standby streams. When `false`, the leader clears any `synchronous_standby_names` it finds and reloads Postgres. To change it, edit the file and restart the agent. `status` shows the mode in effect. See [data-loss caveats](failure-modes.md#synchronous-replication-avoids-the-loss-and-costs-availability). |
| `replication.max_slot_wal_keep_size` | `8GB` | The most WAL the leader keeps for an offline standby, in Postgres size syntax. When the standby falls further behind, Postgres invalidates the slot and you must run `synha rejoin` on the standby. Required. |
| `replication.switchover_max_lag_bytes` | `16777216` (16 MiB) | The most lag that a switchover accepts in its preflight check. `promote` also uses it to decide whether a node is up to date enough to take over from a running leader. Must not be negative. |

## `sync`

File replication from the leader to the standby.

| Key | Default | Meaning |
| --- | --- | --- |
| `sync.interval` | `30s` | The time between sync cycles. |
| `sync.root` | `/data` | The sync root. Every synced path must be inside it. The standby's sidecar mounts the same volume at the same path. Must be absolute. |
| `sync.config_paths` | none | Files and directories that sync first in each cycle: `homeserver.yaml`, the signing key, the log config, and appservice registration files. Paths are literal, with no wildcards, and must be inside `sync.root`. Required for file sync. |
| `sync.media_path` | none | The media store directory. Required for file sync. |
| `sync.max_delete` | `1000` | A cycle that would delete more files than this stops before it deletes any. Must not be negative. The leader logs the files that each push deletes. |
| `sync.rescue_window` | `24h` | For this long after a node that served starts taking pushes again, it keeps what a push deletes or replaces on it, in `.synha-rescue` under `sync.root`, instead of removing it. This keeps the media that only the old leader had after an unplanned failover. It also keeps the new leader's own deletions. See [Deletions on the new leader stay on the old leader for a while](failure-modes.md#deletions-on-the-new-leader-stay-on-the-old-leader-for-a-while). `0s` turns it off. Must not be negative. |
| `sync.rescue_keep` | `336h` (14 days) | The agent removes the files that a push kept this long after the push. Must be positive while `sync.rescue_window` is set. |
| `sync.rescue_max` | `2GiB` | When the rescue directory holds this much, the window ends early, and later pushes delete without keeping. Kept files stay until `sync.rescue_keep`. A whole number of bytes, or a whole number followed by `KiB`, `MiB`, `GiB` or `TiB`. Must be positive while `sync.rescue_window` is set. |
| `sync.warn_after` | `10m` | `status` warns when no cycle has succeeded for this long. |
| `sync.target` | empty | The peer's sync endpoint as `host:port`. Empty means use the value learned at `join`. Set it only to override. |
| `sync.advertise_address` | empty | The `host:port` where the peer reaches this node's sync sidecar. Empty means `private_address` with port `2222`, or, without it, the host of this node's API address with port `2222`. It must name a specific host. |
| `sync.key_file` | `/etc/synha/sync_ed25519` | This node's private key for sync. `init` or `join` creates it, with the public key next to it as `.pub`. |
| `sync.host_key_file` | empty | This node's sidecar public host key, as the agent sees it. The agent gives it to the peer at `join` so the peer can pin it. |
| `sync.authorized_keys_file` | empty, means `sync_authorized_keys` in `state_dir` | The file where the agent writes the restricted key line that the sidecar reads. |
| `sync.known_hosts_file` | empty, means `sync_known_hosts` in `state_dir` | The file that pins the peer sidecar's host key. |

Without `sync.config_paths` and `sync.media_path`, file sync is not set up.
`status` reports it, and `synha switchover` refuses to run.

## `fencing`

The single-writer safety checks. See
[How it works](how-it-works.md#fencing-rules).

| Key | Default | Meaning |
| --- | --- | --- |
| `fencing.on_unconfirmed_start` | `stay-down` | What a leader does at start when it cannot reach its peer. `stay-down` keeps Synapse down until the peer answers or you run `synha start --force`. `start` starts Synapse without confirmation, and risks two nodes serving if you promoted the peer. |
| `fencing.poll_interval` | `5s` | How often a running leader checks for a higher epoch. Must be positive. |

## `traffic`

Traffic switching.

| Key | Default | Meaning |
| --- | --- | --- |
| `traffic.backend` | `proxy` | The traffic backend. `proxy` is the only supported value. |
| `traffic.proxy.listen` | `:7481` | The `host:port` of the unauthenticated `GET /leader` endpoint that a reverse proxy checks. It answers `200` on the leader and `503` elsewhere. In a container, use `0.0.0.0:7481`, and publish the port on the private address only. |

## `auto.etcd`

The etcd members of automatic mode. For the other `auto` keys, see the
comments in
[`auto/config.example.yaml`](../deploy/compose/auto/config.example.yaml).

| Key | Default | Meaning |
| --- | --- | --- |
| `auto.etcd.client_port` | `2379` | The port on which every member's etcd takes client connections, on its address in `auto.members`. |
| `auto.etcd.peer_port` | `2380` | The port on which every member's etcd talks to the other members. |
| `auto.etcd.place_leader` | `standby` | Where the serving node's agent keeps etcd's raft leadership: `standby` keeps it on the standby's etcd member, `serving` on the serving node's own member, and `off` leaves it where etcd's elections put it. With `standby` or `serving`, the agent uses the other data node's member when the chosen one is not healthy or not caught up, and never the witness's member while a data node's member can lead. It never gives leadership to a member whose certificate expires within 30 days, and moves it off such a member at once; when that member's certificate has expired and no data node's member can take over, the witness's member takes it. It moves leadership at most once a minute otherwise, and never during a switchover or a takeover wait. `status` shows where leadership is and why, and warns when the agent cannot place it for 3 minutes. An agent from before this key refuses a configuration that names it. See [Choose where etcd's leadership stays](#choose-where-etcds-leadership-stays). |

### Choose where etcd's leadership stays

When the etcd member that leads dies, etcd needs up to about 10 seconds to
elect a new leader. While it has none, the serving node's Patroni may fail to
renew its lock and demote Postgres: Synapse then stops and starts again on
the same node at the next epoch. A model of Patroni's renewal puts this at
about 1 such loss in 10. Measured once, it cost 36 failed requests over about
7 seconds. An election also lengthens a failover, because it renews Patroni's
lock for a full `ttl`. `auto.etcd.place_leader` chooses which data node's loss
costs that election:

| Choice | The serving node dies | The standby dies | The witness dies |
| --- | --- | --- | --- |
| `standby` | No election: the standby is writable after 29 to 33 seconds and healthy after 58 to 63 seconds (measured). | An election: about 1 time in 10, Synapse restarts on the serving node. | No election. |
| `serving` | An election: the standby is writable after 48 to 53 seconds and healthy after 74 to 80 seconds (measured). | No election. | No election. |

With `standby`, the serving node also sends every etcd read and Patroni's lock
renewals to the standby's member, one more round trip between the data nodes
each. With `serving`, they stay on its own member.

Use `standby` when both data nodes are about equally reliable: it gives every
unplanned failover the shorter path. Use `serving` when the standby is the
less reliable node, for example a home server on a residential connection
with a VPS serving. With `standby`, each outage of that home server's power or
connection is an etcd election, with its chance of a Synapse restart on the
VPS, and every etcd request from the VPS crosses the home connection.
`serving` removes both, at the price of the longer failover when the serving
node dies. Leadership follows the serving node, so with `serving` a home
server that serves keeps leadership on its own member, and the loss of it
takes the longer path.

Whatever the choice, the agent keeps leadership off a member whose
certificate expires within 30 days, the point where `synha auto check` fails
and asks for a renewal, because no member can connect to a leader whose
certificate has expired. Until you renew that certificate, the cluster runs
with the other placement. See
[Renew certificates](auto-runbooks.md#renew-certificates).

## `auto.patroni.demote_stop_margin`

| Key | Default | Meaning |
| --- | --- | --- |
| `auto.patroni.demote_stop_margin` | `8s` | How little time the leader lock may have left before the agent cuts short the shutdown of a primary whose Patroni demotes it because it cannot reach etcd (design D50). `0s` turns the cut off. It must be a whole number of seconds below `auto.patroni.ttl`, and it applies only with `auto.fence_postgres: true`. An agent from before this key refuses a configuration that names it. |

When Patroni loses etcd on the leader, it shuts Postgres down, and Postgres
waits until the standby has received all of its WAL. Patroni does not renew
the lock during that wait, which on a slow link took up to 35 seconds in the
tests, so the lock could expire and a standby that was behind could take
over. The agent ends the shutdown at once (it sends the postmaster SIGQUIT,
as `pg_ctl stop -m immediate` does) when all of these are true:

- Patroni reports this node's Postgres as a primary that is stopping.
- The agent's read of etcd shows that the lock this node holds has
  `demote_stop_margin` or less left, or that no node holds it.
- No switchover or failover is pending in Patroni's failover key, and no
  handover of the agent's own is running.
- Postgres has written its shutdown checkpoint, so it starts again without
  crash recovery.

Patroni then starts Postgres as a replica with all of its WAL, and keeps the
lock and promotes the same node again if it reaches etcd before the lock
ends. With the default timings, Patroni begins such a demotion about 23
seconds after it last renewed its 30-second lock, so `8s` cuts the shutdown as
soon as its checkpoint is written. A smaller value leaves Patroni less time to
start Postgres and renew the lock. A larger one cuts shutdowns that could
still have finished in time. If the lock ends anyway, the standby takes over
as it did without the cut, and it also lacks what the leader would have sent
in those last seconds. See
[asynchronous failover](failure-modes.md#asynchronous-failover-can-lose-the-last-seconds-of-writes).

## `auto.patroni.parameters`

Postgres parameters for the whole cluster in automatic mode, as strings in
Postgres syntax. The comments in
[`auto/config.example.yaml`](../deploy/compose/auto/config.example.yaml)
describe how they reach Patroni. One of them has a default of synha's own:

| Key | Default | Meaning |
| --- | --- | --- |
| `auto.patroni.parameters.wal_keep_size` | `1GB` | The WAL that each data node keeps in `pg_wal`, whatever its replication slots hold. After a failover, Patroni rewinds the old leader with `pg_rewind`, and the rewound node starts by replaying the WAL from the last checkpoint before the two nodes diverged. When neither node still has that WAL, the rewound node stays `starting` until you run `synha rejoin` on it (see [A replica cannot catch up](auto-runbooks.md#a-replica-cannot-catch-up)). Patroni's own default, `128MB`, is WAL that a busy leader writes within minutes. Patroni ignores a value below `16MB` and uses `128MB`. Manual mode does not set it. |

The default costs disk space on both data nodes. Once a node has written 1 GB
of WAL, its `pg_wal` holds at least the last 1 GB: up to about 900 MB more
than with Patroni's default. Leave room for it on the Postgres data volume;
`status` warns when less than 10% of that volume is free. A replication slot
loses its WAL only when its standby falls further behind than the larger of
`wal_keep_size` and `replication.max_slot_wal_keep_size`, so with the defaults
the slot's `8GB` stays the limit.

Patroni takes `wal_keep_size` only from the configuration that it stores in
etcd, and it writes that configuration from `patroni.yml` when it creates the
cluster. Set `wal_keep_size` on both data nodes, to the same value, before
`synha auto bootstrap new` or `synha auto bootstrap adopt`. In a cluster that
runs already, `synha auto render` does not change it. To change it there, see
the `wal_keep_size` step in [Rolling
upgrade](auto-runbooks.md#steps-the-synha-agent). `synha auto check` warns in
its `wal_keep_size` row while the value in etcd differs from the one the node
renders, and prints the command.

## libpq keepalives in the Patroni image

The Patroni image sets these libpq connection settings for every connection
that Patroni and Postgres make in the container: `pg_rewind`'s connection to
the node it copies from, base backups, the walreceiver, and Patroni's own
connections to the other node (design D52). They are not in `config.yaml` or
`patroni.yml`: Patroni drops such settings from the connection strings it
builds, so they come with the image, in its libpq service file
`/usr/local/lib/synha/pg_service.conf`.

| Setting | Value | Meaning |
| --- | --- | --- |
| `keepalives` | `1` | TCP keepalives on. |
| `keepalives_idle` | `10` | Seconds of silence before the first probe. |
| `keepalives_interval` | `10` | Seconds between probes. |
| `keepalives_count` | `11` | Unanswered probes before the connection ends, where `tcp_user_timeout` is not available: 10 + 11 x 10 = 120 seconds. |
| `tcp_user_timeout` | `120000` | Milliseconds that sent data, or a probe, may stay unanswered before the connection ends. |

A connection therefore ends 2 minutes after the other side stopped answering
at all, for example because its host died or the link drops everything. A
slow link, or a long query on the other side, does not end it: the other
side's kernel answers the probes. Without these settings such a connection
waits about 15 minutes, or for hours. Connections over a Unix socket ignore
them, and a connection that sets one of them itself keeps its own value.

| Variable in the Postgres container's environment | Effect |
| --- | --- |
| `SYNHA_LIBPQ_KEEPALIVES=off` | The image does not set them. |
| `PGSERVICE` or `PGSERVICEFILE` | The image does not set them either, because libpq reads only one service. |

The container's log says which applies, in a line that starts with
`synha-guard: libpq keepalives`. On rootless Podman between hosts, Podman's
network helper answers the probes for the other host, so they detect less
there; see the [known
limits](failure-modes.md#known-limits-in-automatic-mode).

## Command-line flags

These flags apply to every `synha` command.

| Flag | Default | Meaning |
| --- | --- | --- |
| `--config` | `/etc/synha/config.yaml` | The path of the node configuration file. |
| `--socket` | `listen.control` from the configuration | The control socket of the local agent. |

The `synha agent` command also accepts `--log-format` (`text` or `json`, the
default is `text`) and `--log-level` (`debug`, `info`, `warn`, or `error`, the
default is `info`).
