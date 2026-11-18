# Automatic mode stack

Automatic mode runs three nodes: two data nodes and a witness. Each node
runs etcd. The data nodes also run Postgres under Patroni. Patroni holds the
leader lock in etcd and decides which data node is the primary. The synha
agent follows Patroni: it runs Synapse on the node that holds the lock and
stops it everywhere else. The witness holds a vote and no data.

This directory has the reference files:

| File | What it is |
| --- | --- |
| `compose.yaml` | A data node: Synapse, Patroni Postgres, etcd, agent, sync sidecar |
| `config.example.yaml` | The agent configuration of a data node |
| `.env.example` | The compose variables of a data node |
| `witness/compose.yaml` | The witness: etcd and the agent |
| `witness/config.example.yaml` | The agent configuration of the witness |
| `witness/.env.example` | The compose variables of the witness |

Everything works with Docker and with Podman, rootless or not. Write
`compose` for `docker compose`, `podman compose` or `podman-compose`. Run the
commands in the directory of the compose file you use. `../synha` runs `synha`
inside the agent container, so no host binary is needed.

## Placement

The witness must be in a different failure domain from both data nodes: a
different site, power feed, network and provider. If one outage can remove two
of the three voters, the cluster stops. `synha witness init` warns you when the
witness address is in the same /24 network as a data node. On an overlay
network such as Tailscale every address is in one range and the address says
nothing about location, so you must check the placement yourself.

## Prerequisites

- Three machines with a private link between them (WireGuard, Tailscale, a
  LAN). Each has an address on it.
- The same synha version on all three. The data nodes need the engine socket
  as in manual mode; see `../README.md`. The witness needs none.
- Time that is in sync on all three, because certificates have validity dates.
- Images. From the repository root:

  ```sh
  make image image-sshd
  podman build \
    --build-arg BASE_IMAGE=docker.io/library/postgres:17-alpine \
    -t localhost/synha-postgres-patroni:latest deploy/images/postgres-patroni
  ```

  Use your own Postgres image as `BASE_IMAGE`. It must have the major version
  of any existing data directory. The witness needs only the agent image.

## What each file holds

`synha auto init`, `auto join` and `witness init` write into
`config/auto/` (the `auto.dir` setting, `/etc/synha/auto` in the agent
container):

| File | Nodes | Mode | Used by |
| --- | --- | --- | --- |
| `ca.crt` | all | 0644 | everything |
| `ca.key` | first data node only | 0600 | enrolling members; never leaves the node |
| `node.crt`, `node.key` | all | 0644, 0600 | etcd and the agent |
| `etcd.env` | all | 0644 | `env_file` of the etcd container |
| `secrets.yaml` | data nodes | 0600 | the passwords of the data nodes |
| `patroni/patroni.yml`, `patroni/tls/*` | data nodes | 0600 | the Patroni container |

The etcd container sees only `ca.crt`, `node.crt` and `node.key`, mounted
one by one at `/etc/synha-etcd`. It never sees `ca.key` or `secrets.yaml`.
The witness gets no `secrets.yaml` and no replication password.

Each certificate names the member's address, its node ID and `etcd` (the
service name on the compose network). Add another name with
`synha auto init --host NAME`.

## Bring up a new cluster

Pick the three nodes first. Write down each node ID and private address. The
examples use `home` (100.64.0.1), `vps` (100.64.0.2) and `witness`
(100.64.0.3). The first data node is where you run `auto init`. It stays the
only node that can enroll members, so keep its `config/auto/ca.key` safe.

Use `compose.yaml` exactly as it is on both data nodes. Never run a bare
`compose up`: it would start Synapse, and only the agent may start Synapse.
The etcd and Postgres services read files from `config/auto/` (`etcd.env`,
the certificates, `patroni/`), which do not exist until `auto init` or
`auto join` has run. Compose cannot even create those two containers before
that, so you create and start them only after it, with `compose up -d`.

### 1. First data node (home)

1. Create the files:

   ```sh
   cp .env.example .env
   mkdir config
   cp config.example.yaml config/config.yaml
   ```

   Edit `.env`: `PRIVATE_ADDR`, `POSTGRES_PASSWORD`, `ENGINE_SOCKET`. Edit
   `config/config.yaml`: `node_id`, `private_address`, the three
   `auto.members` (the same on all three nodes), the server name in
   `sync.config_paths`.

2. Generate Synapse's configuration as in `../README.md`, steps 3 and 4. The
   `host:` in the database block is `postgres`.

3. Create the Synapse container without starting it, and start the agent
   and the sync sidecar:

   ```sh
   compose up --no-start synapse
   compose up -d synha sync-sshd
   ```

4. Create the cluster material and note the token it prints:

   ```sh
   ../synha auto init
   ```

   It creates the CA, this node's certificate, the passwords, `etcd.env` and
   `patroni.yml`, and the cluster token if there is none. It also marks the
   Synapse volume as the root of file sync, as `synha init` does in manual
   mode. It refuses to run twice.

5. Restart the agent so it reads the token and the material, then start etcd:

   ```sh
   compose restart synha
   compose up -d etcd
   ```

   etcd waits for the other two members. That is normal.

### 2. Second data node (vps)

1. Create `.env` and `config/config.yaml` as above, with this node's values.
   `auto.members` is identical to the first node's.
2. Create the Synapse container and start the agent and the sync sidecar:

   ```sh
   compose up --no-start synapse
   compose up -d synha sync-sshd
   ```

3. Enroll with the first node. The peer is its `PRIVATE_ADDR:API_PORT`:

   ```sh
   ../synha auto join --peer 100.64.0.1:7480 --token <token>
   ```

   The first node checks that `vps` is listed in `auto.members`, issues its
   certificate and returns the passwords. The command also sets up file sync
   with the first node, as `synha join` does in manual mode. Nothing changes if
   the first node rejects the token.

4. Restart the agent and start etcd:

   ```sh
   compose restart synha
   compose up -d etcd
   ```

### 3. Witness

On the witness, use the files in `witness/`:

```sh
cd witness
cp .env.example .env
mkdir config
cp config.example.yaml config/config.yaml
compose up -d synha
../../synha witness init --peer 100.64.0.1:7480 --token <token>
compose restart synha
compose up -d etcd
```

`witness init` prints the placement rule. It checks that both data nodes
answer before it changes anything, and it asks for confirmation (or `--yes`)
when the addresses suggest a shared network. Set `SYNHA_CONTAINER` if you use
`CONTAINER_PREFIX`.

### 4. Check every node

When etcd runs on all three nodes, run this on each of them:

```sh
../synha auto check
```

It is read-only. It prints a table and exits with status 1 when something is
missing. It checks that the configuration is valid, that the files exist, that
the certificate is valid for 30 more days and names this node, that every etcd
member answers over mutual TLS, and that etcd has quorum. Wait until the
quorum line says `3 of 3 members; can lose 1 more`. A member that does not
answer is only a warning when the other two do, because the cluster still
works, but fix it.

### 5. Start Patroni

Start the Patroni containers one at a time, first node first. The first node
finds an empty data directory and an empty etcd, so it creates the database
and takes the leader lock. The second node finds a leader, copies its data and
becomes the standby.

```sh
compose up -d postgres        # first node
../synha auto check --patroni # first node, until it shows role primary, state running
compose up -d postgres        # second node
```

On a new cluster the database that Synapse uses does not exist yet. On the
first node, create it with the superuser role named in `postgres.superuser`
and give that role the password from `.env`. Adjust the role name if
`\du` shows another one:

```sh
podman exec -i synapse-postgres psql -U synapse -d postgres <<SQL
ALTER ROLE synapse PASSWORD '<POSTGRES_PASSWORD>';
CREATE DATABASE synapse OWNER synapse ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0;
SQL
```

The standby gets both by replication. Then start the boot helper if you use
it, and check the cluster:

```sh
../synha status
```

`status` should show three etcd members with quorum, the data node that holds
the leader lock as the leader with Synapse running, and the other data node as
a streaming standby with its lag. Wait until the leader's Synapse is healthy
before you point your proxy at it.

## Starting after a reboot

The same rule as in manual mode applies: the engine cannot publish a port on
`PRIVATE_ADDR` before the private link is up. Set
`net.ipv4.ip_nonlocal_bind = 1` as root, or run the optional boot helper
(`compose --profile boot-helper up -d boot-helper`). On a data node it watches
the agent, the sidecar, etcd and Postgres. On the witness it watches the agent
and etcd.

## Moving a manual-mode cluster to automatic mode

You change one node at a time, and the leader goes first. Patroni can adopt
an existing database only on the node whose Postgres is the primary. If it
starts on a running replica before any cluster exists in etcd, it aborts with
"Please first start Patroni on the node running as primary". So the order is:
etcd on all three nodes, then the leader (the outage, about a minute), then the
standby. Until the standby is converted, the cluster has a leader and no
replica.

Call the two data nodes `L` (the leader) and `S` (the standby).

### What Patroni does to an existing database

- Patroni writes `pg_hba.conf` from its own configuration on every start.
  `synha` puts the replication and rewind lines there, and one line that lets
  Synapse and other clients in (`host all all all scram-sha-256`, the line the
  official image uses). Anything else your old `pg_hba.conf` allowed is lost.
- Patroni renames `postgresql.conf` to `postgresql.base.conf` and writes a new
  `postgresql.conf` that includes it. Your settings stay in effect.
- Patroni creates or changes roles only when it runs `initdb` itself. On
  existing data it never creates the replication or rewind role and never
  changes their passwords. The replication role exists in a manual-mode
  cluster, and `auto init` keeps its password. The `synha_rewind` role does
  not exist, so `auto join` creates it on L, as long as L's Postgres is running
  when you run it (step 2).

### Before you start

- `./synha status` on both nodes shows a healthy leader and a streaming
  standby. Fix anything else first.
- You know the witness's address, and you have read the placement section.
- The same synha version on all three nodes, and the images from the
  prerequisites section. Build the Patroni image from the same Postgres image
  as the data directories. It adds about 80 MB.
- Plan for about one minute without Synapse in step 4.

On each data node use `auto/compose.yaml` instead of `../compose.yaml`. Both
files have the project name `synha`, so the volumes and containers carry over.
In `.env` set `SYNHA_CONFIG_DIR` to your existing config directory, and keep
`PRIVATE_ADDR` and `POSTGRES_PASSWORD`. Never run `compose down`. Name only
the services you mean to change.

In your existing `config/config.yaml` add the `auto:` section and the
changes from `config.example.yaml`: the members, `auto.patroni`, and a
`synapse.stop_timeout` shorter than `ttl - loop_wait - retry_timeout` (5s with
the defaults). `postgres.superuser` stays the role you use now. Keep
`mode: manual` on L until step 4. `auto init`, `auto join` and
`auto check` accept it and check the file as an automatic-mode file.

### 1. S: create the cluster material

S issues the certificates. It is a standby, so running it in automatic mode
disturbs nobody: a restarted agent there has nothing to stop. L cannot issue
them, because its agent would have to run in automatic mode before Patroni
exists, and that agent stops Synapse whenever Patroni does not answer.

On S set `mode: auto` in `config/config.yaml`, then:

```sh
../synha auto init
compose -f auto/compose.yaml up -d synha etcd
```

Your cluster token and replication password are kept. S's Postgres keeps
running as it is. `auto init` says it did not create the rewind role because
this Postgres is a replica. That is expected.

### 2. L: enroll, create the rewind role, start etcd

L keeps `mode: manual` and its manual agent keeps serving. Do not restart it.

```sh
../synha auto join --peer <S address>:7480 --token @/etc/synha/cluster-token
compose -f auto/compose.yaml up -d etcd
```

`auto join` writes the material and also creates the `synha_rewind` role in
L's running Postgres, with the four function grants `pg_rewind` needs. It
prints that it did. If it prints a warning instead, fix that before step 4:
Patroni will not create the role on existing data.

### 3. The witness, and the check

```sh
../../synha witness init --peer <S address>:7480 --token <token>
compose restart synha
compose up -d etcd
```

Run `../synha auto check` on all three nodes. Do not go on until etcd has
quorum 3 of 3 and every check passes.

### 4. L: the outage

Set `mode: auto` on L. Stop Synapse, stop Postgres
and start the Patroni container in its place:

```sh
compose stop synha synapse postgres
compose -f auto/compose.yaml rm -f postgres
compose -f auto/compose.yaml up -d postgres synha
```

Patroni adopts L's primary data directory, writes the cluster's identity into
etcd, and takes the leader lock. The agent then starts Synapse. Watch it with
`../synha status`. Users are back when Synapse is healthy.

### 5. S: convert the standby

S keeps replicating from L until now, with the old container. Stop its
Postgres, switch it to the Patroni image and start it. S already runs in
automatic mode.

```sh
compose stop postgres
compose -f auto/compose.yaml rm -f postgres
compose -f auto/compose.yaml up -d postgres
../synha auto check --patroni
../synha status
```

Patroni adopts S's replica data directory and S joins as a replica of the
same cluster. `status` now shows the full automatic cluster.

### Going back

Before step 4, nothing about the leader changed: stop and remove the etcd
containers and keep running in manual mode.

After step 4, stop Synapse on both nodes first. Put the manual compose file
and your old Postgres image back, set `mode: manual`, and start Postgres on L.
L's data directory is a normal primary directory. Patroni's `pg_hba.conf` has
the replication lines, but the manual agent expects its own: run
`../synha init` on L, which applies them again. Rebuild S with
`../synha rejoin`. Then remove the etcd containers on all three nodes. Keep
`config/auto/` until you are sure you do not want to try again.
