# Quickstart

This guide takes an existing Compose-based Synapse server and turns it into a
two-node cluster in manual mode: one leader that serves users, and one standby
that stays a few seconds behind. You put a reverse proxy in front so that users
always reach the leader. When the leader is lost, you fail over with one
command.

Manual mode has no witness and no automatic failover. You decide when to fail
over. See [How it works](how-it-works.md) before you rely on it.

Read the [data-loss caveats](failure-modes.md#data-loss-caveats) before you
start. Failing over after losing the leader can lose the last seconds of
writes.

## What you need

- Two machines, each running Docker or Podman. Podman must be 4.4 or later.
  The leader is your current server. The standby is a second machine in a
  different place.
- A private link between the two machines, such as Tailscale or WireGuard.
  The agents, Postgres replication, and file sync all run over this link. Do
  not expose these ports to the internet.
  - On Tailscale, disable key expiry for both machines in the admin console.
    An expired key cuts the link, and you cannot recover it remotely.
- An existing Synapse that runs as a Compose service next to a Postgres
  container. Synapse must use Postgres, not SQLite. The database must have
  UTF8 encoding and `C` collation, which Synapse already requires. Postgres
  must be version 14 or later.
- A reverse proxy host for the public name. A third machine is best, because
  the proxy is a single point of failure.
- Backups of the database, the signing key, and the media store. `init`
  restarts Postgres.

With rootless Podman, enable lingering and the API socket on both machines:

```sh
loginctl enable-linger "$USER"
systemctl --user enable --now podman.socket
```

With rootful Podman, run `sudo systemctl enable --now podman.socket`. With
Docker, the socket exists once the daemon runs.

The agent controls your containers through the engine's API socket. On a
rootful engine, access to that socket is equivalent to root on the host. On
rootless Podman it is limited to your user.

## Plan your addresses

Pick values for these names and use them throughout. The examples use these:

| Name | Example | Meaning |
| --- | --- | --- |
| Node A | `home`, `100.64.0.1` | Your current server and its private address |
| Node B | `vps`, `100.64.0.2` | The new standby and its private address |
| Server name | `example.org` | Your Matrix server name |

The two node names must differ. They go in `node_id` in each node's
configuration.

## Step 1: Build the images

On each machine, build the agent and sync images from the repository root:

```sh
make image image-sshd
```

You can instead pull images from your own registry and set `SYNHA_IMAGE` and
`SYNHA_SSHD_IMAGE` in `.env`.

## Step 2: Adapt your Compose file on node A

The reference stack is in [`deploy/compose`](../deploy/compose/). Its
[README](../deploy/compose/README.md) describes every file. To adopt an
existing deployment, add the `synha` and `sync-sshd` services from
[`compose.yaml`](../deploy/compose/compose.yaml) to your own Compose file, and
change your Synapse and Postgres services to meet these requirements:

1. Set `restart: "no"` on the Synapse service. Only the agent may start
   Synapse. `synha init` refuses to continue if the restart policy is
   anything else, and it prints the change it needs. It never edits your
   Compose file.
2. Set `restart: "no"` on the Postgres service too. The agent decides when
   Postgres runs and whether it is a primary or a replica. `synha init` and
   `synha join` refuse to continue if the Postgres restart policy is anything
   else, and print the change they need, as for Synapse. A Postgres that the
   engine restarts by itself on a returning old leader comes up as a writable
   primary without the agent deciding so. The agent also warns in `status` if
   it finds the policy changed later.
3. Give the Synapse and Postgres containers fixed names, and set the same
   names in `synapse.container` and `postgres.container` in the node
   configuration. The reference stack uses `synapse` and `synapse-postgres`.
   You can use `synapse.label` and `postgres.label` (`key=value`) instead.
4. Mount the Synapse data volume at `/data` in the Synapse, `synha`, and
   `sync-sshd` services. The agent reads the signing key, `homeserver.yaml`,
   and the media store from it, and the standby's sidecar writes into it.
5. Publish Postgres (5432), the agent API (7480), the leader endpoint (7481),
   and the sync sshd (2222) on the node's private address only, never on
   `0.0.0.0`.
6. Mount the engine socket into the `synha` service. Set `ENGINE_SOCKET` in
   `.env`. The comments in `.env.example` list the path for each engine.
7. On Fedora-family hosts with SELinux enforcing, keep the volume labels from
   `compose.yaml` (`:z` for shared volumes, `:Z` for private ones) and the
   `security_opt: label=disable` on the `synha` service.
8. Set `postgres.superuser` in the node configuration to a Postgres
   superuser role. The agent connects as that role through the local socket
   inside the Postgres container. The reference stack uses `synapse`, the
   role that `POSTGRES_USER` creates.
9. Recommended: run Synapse through synha's start gate, as the reference
   stack does (the Synapse service's `entrypoint:` and its two
   `synapse-start` mounts, and the `synapse-start` mount of the `synha`
   service; see "Synapse's start gate" in the node stack README). Then a start
   the agent did not make exits before Synapse runs. With the gate, Synapse
   does not start when you recreate it below; the agent starts it after
   `synha init`.

Recreate the changed containers. This restarts Synapse and Postgres once, so
users see a short outage:

```sh
compose up -d synapse postgres
```

`compose` stands for `docker compose` or `podman compose`. Do not run a bare
`compose up` after this point, because it would start Synapse. Name the
services you want.

## Step 3: Write the node configuration on node A

Copy [`config.example.yaml`](../deploy/compose/config.example.yaml) to
`config/config.yaml` next to your Compose file. Change at least these keys:

- `node_id`: `home`
- `private_address`: `100.64.0.1`. This is the one address you set. The agent
  derives `listen.advertise` (`100.64.0.1:7480`),
  `postgres.advertise_address` (`100.64.0.1:5432`) and
  `sync.advertise_address` (`100.64.0.1:2222`) from it. If you published the
  agent, Postgres or sync sshd on other host ports, set the matching key
  yourself. A key you set always wins.
- `postgres.superuser`: the Postgres role the agent uses
- `sync.config_paths`: replace `example.org` with your server name, and list
  every file Synapse needs that is not in the database. Include
  `homeserver.yaml`, the signing key, the log config, and any appservice
  registration files.
- `sync.media_path`: your media store directory under `/data`

Every key is described in [Configuration](configuration.md). Unknown keys are
an error, so a typo does not silently fall back to a default.

## Step 4: Start the agent on node A

Start the agent and the sync sidecar. Name the services so that Synapse is
not started by Compose:

```sh
compose up -d synha sync-sshd
./synha status
```

`./synha` is a wrapper that runs `synha` inside the agent container. It is in
the `deploy/compose` directory. Set `SYNHA_ENGINE` to force `docker` or
`podman`.

Expect the node to be `uninitialized`. Until you run `init`, the agent takes
no action on any container, so your running Synapse is not disturbed.

## Step 5: Initialize the leader

Run `init` on node A:

```sh
./synha init
```

`init` checks the engine, finds both containers, checks that nothing but the
agent starts Synapse, and checks Postgres. If a check fails and `synha` cannot
fix it, `init` stops and changes nothing.

`init` checks these Postgres settings and fixes the ones that are wrong:
`wal_level`, `wal_log_hints` (or data checksums), `max_wal_senders`,
`max_replication_slots`, `hot_standby`, `listen_addresses`, and
`max_slot_wal_keep_size`. It also creates the replication role and a
`pg_hba.conf` entry for replication. Most of the settings need a restart. If a restart is needed, `init` lists the settings and
asks you to type `yes`. It then stops Synapse, restarts Postgres, and starts
Synapse again under the agent. This is the one planned Postgres restart.
Synapse is down while Postgres restarts. To skip the prompt, run
`./synha init --yes`.

When `init` finishes, it prints the node's new state and a cluster token:

```text
Initialised home: leader at epoch 1.
...
Cluster token (keep it secret): <token>

On the second node, run:
  synha join --peer 100.64.0.1:7480 --token <token>
```

Keep the token secret. Anyone who has it and can reach the agent port can
join the cluster. The agent also saves the token in the file named by
`cluster_token_file`.

Check the result:

```sh
./synha status
```

Expect the first lines to show the node as `leader` at `epoch 1` and
`healthy`, Synapse as `running, healthy`, and Postgres as a writable
`primary`. The `Peer` line reads `none has joined`. The command exits with
status 0 when the node is doing what its role requires.

## Step 6: Bring up node B

On node B, set up the same stack with empty volumes. Follow the steps in the
[node stack README](../deploy/compose/README.md#bring-up-a-node): build or
pull the images, create `.env` and `config/config.yaml`, then create the
Synapse container without starting it and start the others:

```sh
compose up --no-start synapse
compose up -d postgres synha sync-sshd
```

Skip the steps that generate `homeserver.yaml` and edit its database section.
File sync copies `homeserver.yaml`, the signing key, and the media from the
leader after the join, so both nodes have identical files.

In `config/config.yaml` on node B, set a different `node_id` (`vps`) and
`private_address` to node B's private address (`100.64.0.2`). Set `peer.address` to `100.64.0.1:7480` so that
`join` can read it. Keep `postgres.superuser`, `sync.config_paths`, and
`sync.media_path` the same as on node A.

Use the same `POSTGRES_PASSWORD` in `.env` on both nodes. The standby takes
its database from the leader, so the passwords must match.

Run `join` on node B. Pass the token as a value, or put it in a file and pass
`@file` to keep it out of your shell history:

```sh
./synha join --peer 100.64.0.1:7480 --token @/path/to/token-file
```

`join` registers with the leader, copies its database with a base backup,
installs the file-sync keys, and starts Postgres as a streaming replica. The
new Postgres container already has an empty database, so `join` asks before it
replaces it. Type `yes`, or pass `--overwrite`. The base backup of a large
database can take a long time, and the command waits for it.

Nothing changes on node B if the leader rejects the token. When the join
finishes, `join` prints:

```text
Joined: vps is a streaming standby of home at epoch 1. Synapse is not running here.
```

A standby never runs Synapse.

## Step 7: Check both nodes

On node B, run `./synha status`. Expect the node to be a `standby` at `epoch
1`, `healthy`, with Synapse `stopped` and Postgres a `replica, streaming`. The
`Peer` line shows node A as `leader at epoch 1`.

On node A, run `./synha status`. Expect the `Peer` line to show node B as a
`standby` with `Postgres replica streaming`. Under `Postgres`, expect a
`replica` line with state `streaming`, and a `slot` line for the standby.

The `Sync` line on node A shows `active` and the standby's address. Within a
minute, it shows a time for both `config` and `media`. If it shows `never` or
an error, see [Sync failing](failure-modes.md#file-sync-fails).

If `status` exits with 1, read the `Problems` and `Warnings` lists at the
end of the output. They say what is wrong.

## Step 8: Put the proxy in front

The agent on each node serves `GET /leader` on port 7481. It answers `200`
only on the leader when Synapse is healthy, and `503` otherwise. A reverse
proxy health-checks both nodes and sends traffic to the one that answers 200.

Check the endpoint from the proxy host:

```sh
curl -i http://100.64.0.1:7481/leader
curl -i http://100.64.0.2:7481/leader
```

Expect `200` with `X-Synha-Node: home` and `X-Synha-Epoch: 1` from node A,
and `503` from node B.

Pick an example from [`deploy/proxy`](../deploy/proxy/README.md):
[HAProxy](../deploy/proxy/haproxy.cfg), [Caddy](../deploy/proxy/Caddyfile), or
[Traefik](../deploy/proxy/traefik/). Replace the placeholders with your
nodes' private addresses and your public name, start the proxy, and point your
public DNS name at it. The proxy examples also describe the ports and timeouts
to check.

Confirm that clients reach Synapse through the proxy. For example,
`curl https://matrix.example.org/_matrix/client/versions` returns JSON.

Move your public DNS record only after the proxy works, because that is the
step that sends users through it.

## Step 9: Rehearse a switchover in both directions

Do not rely on the cluster until you have switched over in both directions.
A planned switchover loses no data, so it is safe to practice.

1. On node A, run `./synha switchover`. Node B becomes the leader.
2. Run `./synha status` on both nodes. Check that Synapse is running on node B
   and stopped on node A, and that clients still work through the proxy.
3. On node B, run `./synha switchover`. Node A becomes the leader again.
4. Run `./synha status` on both nodes and check again.

The steps, checks, and failure cases are in the
[planned switchover runbook](runbooks.md#planned-switchover).

Then read the [failure modes](failure-modes.md) and the other
[runbooks](runbooks.md), especially
[failover after losing the leader](runbooks.md#fail-over-after-losing-the-leader),
and practice that too. Practice it on a copy of your deployment first if you
can, because an unplanned failover can lose recent writes.

## Next steps

- [How it works](how-it-works.md): the leader, standby, and epoch model, and
  the fencing rules.
- [Failure modes](failure-modes.md): what happens when something breaks.
- [Runbooks](runbooks.md): step-by-step procedures.
- [Configuration](configuration.md): every setting.
