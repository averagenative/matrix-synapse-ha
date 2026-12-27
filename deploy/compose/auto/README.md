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
`compose` for `docker compose`, `podman compose` or `podman-compose`, and
`engine` for `docker` or `podman`; with shell aliases the commands run as
written:

```sh
alias compose='docker compose' engine=docker              # Docker
alias compose=podman-compose engine=podman                # Podman, rootless
alias compose='sudo podman-compose' engine='sudo podman'  # Podman, rootful
```

With rootful Podman the containers belong to root: every `compose` and
`engine` command runs as root, and so does `../synha` (it finds the agent
container through `sudo -n podman` when your own Podman and Docker do not have
it; `SYNHA_ENGINE='sudo podman' ../synha ...` names the engine). Where
`docker` is the podman-docker wrapper around rootful Podman, the Docker
aliases work as they are. Rootful and rootless Podman keep separate
containers and volumes: use the same one for every command on a node.

On Docker the agent container runs as root, so `config/auto/` belongs to
root. synha gives it mode 0711: `compose`, run as your user, can read the
etcd service's `env_file` (`config/auto/etcd.env`) but cannot list the
directory, and every file in it that holds a key or a password is 0600. If
`config/auto/` has exactly mode 0700, which earlier synha versions created,
`../synha auto render` (or `auto init`, `auto join`, `witness init`) changes it
to 0711 and says so. synha never changes any other mode you set.

On Podman, every command run in a container through its API (an exec)
leaves two `conmon` helper processes alive for five minutes after it ends.
The agent therefore keeps its commands in the Postgres container running
instead of starting one per look: one `psql` session and one shell for the
data volume probe. A data node in steady state has two such `conmon`
processes besides the one of each container (`pgrep -xc conmon` counts
them all). While Postgres is down inside a running container, the agent
retries its `psql` session with a backoff that grows to 30 s, which keeps
up to about 20 more alive; each `synha auto check` adds a few for five
minutes. Docker keeps no such processes.

Run the commands of a data node in `deploy/compose/auto` and those of the
witness in `deploy/compose/auto/witness`. `../synha` (on the witness
`../../synha`) runs `synha` inside the agent container, so no host binary is
needed. podman-compose has no `rm` command, so these instructions replace a
container with `compose up -d --force-recreate <service>` and remove one with
`engine rm -f <container>`.

## Placement

The witness must be in a different failure domain from both data nodes: a
different site, power feed, network and provider. If one outage can remove two
of the three voters, the cluster stops. `synha witness init` warns you when the
witness address is in the same /24 network as a data node. On an overlay
network such as Tailscale every address is in one range and the address says
nothing about location, so you must check the placement yourself.

## Prerequisites

- Three machines with an encrypted private link between them: WireGuard or
  Tailscale. Each has an address on it. A bare LAN is not enough. etcd and
  enrolment use TLS, but the agents' peer API, Postgres replication, Patroni's
  REST API and the file-sync control traffic rely on the link for
  confidentiality: the peer API is plain HTTP with a bearer token, and
  replication is plain Postgres (the password itself is protected by SCRAM,
  the data is not). See `SECURITY.md` at the repository root.
- The same synha version on all three. The data nodes need the engine socket
  as in manual mode; see `../README.md`. The witness needs none.
- Time that is in sync on all three (NTP), because certificates have validity
  dates and the bootstrap designation expires. `synha auto check` warns when a
  member's clock is more than 3s off.
- On a rootless Podman host (the witness, typically): lingering for the user
  that runs the containers, and Podman's restart service, or the containers do
  not come back after a reboot:

  ```sh
  sudo loginctl enable-linger "$USER"
  systemctl --user enable --now podman-restart.service
  ```
- On a rootful Podman host: Podman's restart service as a system unit, for
  the same reason, and the API socket the agent uses (`ENGINE_SOCKET` is
  `/run/podman/podman.sock`):

  ```sh
  sudo systemctl enable --now podman-restart.service podman.socket
  ```

  Podman restarts a container that exits at once, with no growing pause as
  Docker has. A container that cannot start (an etcd member without its data,
  say) then restarts several times a second until you repair it, which loads
  the engine and the host; `compose stop <service>` ends the loop while you
  work on it.
- Images. The Patroni image is published to the GitHub Container Registry for
  Postgres 15 and 17, and `compose.yaml` pulls it by default (see
  [the image's README](../../images/postgres-patroni/README.md#get-the-image)
  for the tags). Set `SYNHA_PATRONI_IMAGE` in `.env` to the major of your data
  directory, for example `ghcr.io/averagenative/matrix-synapse-ha/postgres-patroni:15-0.3.0`.
  To build the Patroni image yourself, for another Postgres major or your own
  Postgres image, use the commands below and set `SYNHA_PATRONI_IMAGE` to the
  name you give it. From the repository root:

  ```sh
  make image image-sshd
  podman build \
    --build-arg BASE_IMAGE=docker.io/library/postgres:17-alpine \
    -t localhost/synha-postgres-patroni:latest deploy/images/postgres-patroni
  ```

  Use your own Postgres image as `BASE_IMAGE`. It must have the major version
  of any existing data directory. The published image is built on
  `postgres:<major>-alpine`; build your own for a Debian-based image. The witness needs only the agent image.

  Podman finds the `Containerfile` in the build directory by itself. Docker
  looks for a `Dockerfile` and does not, so on Docker name the file:

  ```sh
  docker build -f deploy/images/postgres-patroni/Containerfile \
    --build-arg BASE_IMAGE=docker.io/library/postgres:17-alpine \
    -t localhost/synha-postgres-patroni:latest deploy/images/postgres-patroni
  ```

  `make image image-sshd image-patroni` does this for the engine in `ENGINE`.
- etcd's peers must see each other's real source address. The peer port is
  served with TLS, and a member checks the certificate of each peer that
  connects against the address the connection comes from. Anything that
  masquerades traffic in front of the peer port breaks that check. An example
  is a VPN node that advertises subnet routes and rewrites the source address
  (SNAT) of the traffic it forwards to a published container port. The
  member then refuses its peers' connections with `tls: "<address>" does not
  match any of DNSNames`. The cluster can keep quorum through that member's
  outbound streams, so it looks healthy, but the etcd leader cannot read that
  member's version and etcd's cluster version stays at 3.0. Patroni then
  refuses to start with `Detected Etcd version 3.0.0 is lower than 3.1.0`, and
  `synha auto check` fails in the row `etcd cluster version`. The way out is to
  run that etcd member with host networking and `ETCD_LISTEN_PEER_URLS` and
  `ETCD_LISTEN_CLIENT_URLS` bound to the node's own address on the private
  link, so that no published-port translation sits in front of it. See
  [etcd's cluster version stays at 3.0](../../../docs/failure-modes.md#known-limits-in-automatic-mode).
- Podman with netavark 2.1.0: a new bridge that reuses the interface name of
  a deleted internal network (`podman1`, say) can come up with forwarding off,
  because a file from the deleted network is left in `/run/sysctl.d`
  (containers/netavark issue 1497). Containers on it then cannot reach
  anything outside. Remove the leftover file and turn forwarding on:

  ```sh
  sudo rm /run/sysctl.d/10-netavark-podman1.conf
  sudo sysctl -w net.ipv4.conf.podman1.forwarding=1
  ```

  Use the interface's own name in both commands.
- `etcd.env` is rendered again after the cluster's first start. Once the agent
  has seen a member in a running cluster, it seals the member's etcd state:
  the initial cluster state changes from `new` to `existing` and the initial
  cluster becomes that member alone. The env file is read only when the
  container is created, so a later plain `compose up -d` sees a changed
  `etcd.env` and wants to recreate the etcd container. Do that recreate on
  purpose, on one node at a time, while the other data node leads. Never let
  it happen by accident on the serving node: it takes that node's etcd member
  down. See [Steps: etcd](../../../docs/auto-runbooks.md#steps-etcd).
- Backups that archive the Synapse data directory (`sync.root`) should
  exclude `.synha-rescue`, for example `tar --exclude=.synha-rescue`. It holds
  what pushes deleted, for up to `sync.rescue_keep`, and it is not part of the
  media. The agent gives it the owner and group of the data directory and
  mode 0700, so a backup that runs as that owner can read it, but the copy is
  not needed. A directory made by an older release is root-owned: the agent
  corrects it the next time a rescue window is open, or run
  `sudo chown "$(stat -c %u:%g <data dir>)" <data dir>/.synha-rescue` once.

## What each file holds

`synha auto init`, `auto join` and `witness init` write into
`config/auto/` (the `auto.dir` setting, `/etc/synha/auto` in the agent
container):

| File | Nodes | Mode | Used by |
| --- | --- | --- | --- |
| `config/auto/` itself | all | 0711 | compose, to read `etcd.env` as a user who does not own the directory |
| `ca.crt` | all | 0644 | everything |
| `ca.key` | first data node only | 0600 | enrolling members; never leaves the node. Back it up (see the runbooks) |
| `enrolment.yaml` | first data node only | 0600 | join tokens (as hashes) and past enrolments |
| `node.crt`, `node.key` | all | 0644, 0600 | the agent |
| `etcd/ca.crt`, `etcd/node.crt`, `etcd/node.key` | all | 0644, 0600 | copies for the etcd container |
| `etcd-state.yaml` | all | 0644 | how this member's etcd starts: cluster token, `new` or `existing`, data directory |
| `etcd.env` | all | 0644 | `env_file` of the etcd container, rendered from config.yaml and `etcd-state.yaml` |
| `secrets.yaml` | data nodes | 0600 | the passwords of the data nodes |
| `adopted-parameters.yaml` | the migrated leader only | 0644 | Postgres settings carried over by `synha auto bootstrap adopt` |
| `patroni/patroni.yml`, `patroni/tls/*` | data nodes | 0600; `tls/*.crt` 0644 | the Patroni container |

The directories `etcd/`, `patroni/` and `patroni/tls/` are 0700: only the
engine reads them, for the bind mounts.

The etcd container mounts only the directory `etcd/`, at `/etc/synha-etcd`.
It never sees `ca.key` or `secrets.yaml`. A directory is mounted, not single
files, so a renewed certificate reaches the running etcd. The witness gets no
`secrets.yaml`, no replication password and no cluster token.

Never edit the generated files by hand. After a change to `config.yaml` run
`../synha auto render`: it writes them again from the material that exists,
never creates a CA or a password, and says what to restart. `synha auto
check` warns when they no longer match `config.yaml`.

Once an agent has seen its etcd member in a cluster with quorum, it seals
`etcd-state.yaml` (initial cluster state `existing`, with an initial cluster of
this member alone) and renders `etcd.env` again. etcd reads those settings only
when its data directory is empty, so a member that keeps its data starts as
before. A member whose etcd data is lost refuses to start: it cannot start a
new, empty cluster, and it cannot rejoin under its old identity, which would be
unsafe for etcd. It needs the repair in the runbooks. If the etcd volumes of
all three members are removed on purpose (going back from a migration,
starting etcd over), run `synha auto member reset` on all three first.

A member is not sealed while its agent does not run in automatic or witness
mode (a manual-mode leader during a migration, or a stopped agent), and for a
few seconds after it joins or rejoins. Do not remove etcd volumes then.

Each certificate names the member's address, its node ID and `etcd` (the
service name on the compose network). Add another name with
`synha auto init --host NAME`.

## Bring up a new cluster

Pick the three nodes first. Write down each node ID and private address. The
examples use `home` (100.64.0.1), `vps` (100.64.0.2) and `witness`
(100.64.0.3). The first data node is where you run `auto init`. It stays the
only node that can enroll members, so keep its `config/auto/ca.key` safe and
back it up off the node.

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

   The Synapse container runs synha's start gate (`../synapse-start.sh`; see
   "Synapse's start gate" in `../README.md`): it starts Synapse only with the
   agent's start token. `auto init` and `auto join` refuse a Synapse
   container without it.

4. Create the cluster material:

   ```sh
   ../synha auto init
   ```

   It creates the CA, this node's certificate, the passwords, the etcd files
   and `patroni.yml`, and the cluster token if there is none. It also marks the
   Synapse volume as the root of file sync, as `synha init` does in manual
   mode. It refuses to run twice.

   It prints the CA pin and one join command for each other member, for
   example:

   ```text
   CA pin, which every joining node checks this node against: sha256:6b1f...
   Join commands. Each token works once, only for its node, until 2026-11-18 21:40 UTC:
     vps: synha auto join --peer 100.64.0.1:7480 --token 3f9a1c2e.8d... --ca-hash sha256:6b1f...
     witness: synha witness init --peer 100.64.0.1:7480 --token 77b0e4d1.c2... --ca-hash sha256:6b1f...
   ```

   Copy each command to its node. A token works once, for that node only, for
   24 hours (`--token-ttl`). The joining node checks this node's certificate
   against the pin before it sends the token, over TLS. If a token expires or
   is used up, `../synha auto allow-enroll <node-id>` here prints a new
   command. To keep a token off the command line, write it to a file in the
   joining node's config directory and pass `--token @/etc/synha/<file>`.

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

3. Enroll with the first node: run the command `auto init` printed for `vps`
   in the agent container:

   ```sh
   ../synha auto join --peer 100.64.0.1:7480 --token <vps token> --ca-hash sha256:<pin>
   ```

   The first node checks the token, that `vps` is listed in `auto.members` and
   that both nodes have the same cluster settings (the members, ports, Patroni
   timings, `serve_lease`, synchronous replication and the other cluster-wide
   keys). A difference is refused with the list of keys. Then it issues the
   certificate and returns the passwords and the cluster token. The command
   also sets up file sync with the first node, as `synha join` does in manual
   mode. Nothing changes if the first node refuses.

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
../../synha witness init --peer 100.64.0.1:7480 --token <witness token> --ca-hash sha256:<pin>
compose restart synha
compose up -d etcd
```

`witness init` prints the placement rule. It checks that both data nodes
answer before it changes anything, and it asks for confirmation (or `--yes`)
when the addresses suggest a shared network. Set `SYNHA_CONTAINER` if you use
`CONTAINER_PREFIX`. The witness receives the CA certificate, its own
certificate and key, and the etcd settings. It gets no password and keeps no
cluster token.

### 4. Check every node

When etcd runs on all three nodes, run this on each of them:

```sh
../synha auto check
```

It is read-only. It prints a table and exits with status 1 when something
FAILs. Among other things it checks the configuration and the files, that the
certificates are valid for 30 more days (a warning within 90) and name this
node, that every etcd member answers over mutual TLS, that etcd has quorum,
that the etcd member list is exactly `auto.members`, one cluster ID, no etcd
alarm, the database size, clocks and versions. Wait until the quorum line says
`3 of 3 members; can lose 1 more` and nothing FAILs. A member that does not
answer is only a warning when the other two do, because the cluster still
works, but fix it.

### 5. Start Patroni

While etcd holds no cluster, the Patroni image starts Patroni only on the one
node you designate, and every other node waits (its log says why). So first
designate the first node, which is allowed to create an empty database:

```sh
../synha auto bootstrap new   # first node; valid for one hour (--for)
compose up -d postgres        # first node
../synha auto check --patroni # first node, until it shows role primary, state running
```

The first node finds an empty data directory, runs initdb and takes the
leader lock. The database that Synapse uses does not exist yet. Create it now,
on the first node, before you start the second node's Patroni. Until then the
agent does not start Synapse here: `../synha status` warns that Synapse's
sequences could not be written to the WAL because the database does not
exist, and the agent tries again every few seconds. Use the superuser role
named in `postgres.superuser` and give it the password from `.env`. Adjust
the role name if `\du` shows another one:

```sh
compose exec -T postgres psql -U synapse -d postgres <<SQL
ALTER ROLE synapse PASSWORD '<POSTGRES_PASSWORD>';
CREATE DATABASE synapse OWNER synapse ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0;
SQL
```

Then start the second node's Patroni. Its guard sees the cluster in etcd,
and Patroni copies the first node's data and becomes the standby, with the
role and the database included:

```sh
compose up -d postgres        # second node
```

Then start the boot helper if you use it, and check the cluster:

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
and etcd. On rootless Podman, lingering and `podman-restart.service` must be on
(see Prerequisites), or nothing starts at boot; `../synha status` on a data
node then shows the witness's etcd as unreachable.

A Patroni container that starts before etcd has quorum waits in its start
guard until etcd answers, then starts Patroni. That is normal after a reboot
of several nodes.

Before you reboot or stop the node that serves, run `synha switchover` so the
other node takes over cleanly. A reboot without it works, but it is an
unplanned failover: about 80 s of unavailability were observed, and the
rebooted node needs a `pg_rewind` when it comes back, so the last moments of
writes before the shutdown can be lost.

## Moving a manual-mode cluster to automatic mode

Call the two data nodes `L` (the leader, whose Postgres is the primary) and
`S` (the standby). The order is fixed:

1. S creates the cluster material. S keeps replicating from L as before.
2. L enrolls. L's manual agent keeps serving.
3. The witness enrolls, and all three nodes pass `synha auto check`.
4. L: `synha auto bootstrap adopt`, then the outage of about a minute, in
   which L's Postgres moves to the Patroni image.
5. S: straight after step 4, S's Postgres moves to the Patroni image.
6. Both: `synha auto finish-migration`.

What keeps the order safe: while etcd holds no cluster, the Patroni image
starts Patroni only on the node that `synha auto bootstrap adopt` designated,
and only if that node's data directory is a primary's, with the system
identifier adopt recorded. Everywhere else Patroni does not start; the
container waits and logs why (`compose logs postgres`). Without that guard, a
replica's data directory started under Patroni with an empty etcd would make
itself a second primary next to L, because Patroni's own check against it
only fires when Postgres is already running, and in this image it never is.
So a mistake in the order costs time, not data: S's Patroni, started too
early, waits until L has registered the cluster in etcd and then starts by
itself.

### What Patroni does to an existing database

- Patroni writes `pg_hba.conf` from its own configuration on every start.
  `synha` puts the replication and rewind lines there, and one line that lets
  Synapse and other clients in (`host all all all scram-sha-256`, the line the
  official image uses). Anything else your old `pg_hba.conf` allowed is lost.
  Because that line accepts SCRAM only, a role whose password is stored as an
  md5 hash could not log in any more; `bootstrap adopt` refuses until every
  such role has a SCRAM password (it lists them and says how).
- Patroni renames `postgresql.conf` to `postgresql.base.conf` and writes a new
  `postgresql.conf` that includes it. Settings there and in
  `postgresql.auto.conf` stay in effect, with two exceptions:
  - Patroni passes `max_connections`, `max_worker_processes`,
    `max_wal_senders`, `max_replication_slots`, `max_prepared_transactions`,
    `max_locks_per_transaction`, `track_commit_timestamp`, `wal_level`,
    `wal_log_hints` and the listen settings on the postmaster command line,
    which wins over every file, with its own defaults (`max_connections` 100,
    for example). `bootstrap adopt` reads the values L runs with and writes
    the ones that differ into L's `patroni.yml`
    (`config/auto/adopted-parameters.yaml`), so they stay as they are. It
    prints them. To set one yourself, use `auto.patroni.parameters` in
    `config.yaml` on both data nodes; that wins.
  - Patroni also sets `wal_keep_size`, in the `postgresql.conf` it writes.
    synha sets it to `1GB`, so that a node rewound after a failover finds the
    WAL it needs; manual mode leaves Postgres's default, `0`. A value in
    `postgresql.base.conf` no longer applies, while one set with `ALTER
    SYSTEM` still wins. To choose another value, use `auto.patroni.parameters`
    before step 4. See
    [`auto.patroni.parameters`](../../../docs/configuration.md#autopatroniparameters).
  - The image removes `synchronous_standby_names` and `max_slot_wal_keep_size`
    from `postgresql.auto.conf` before Patroni starts: Patroni sets both.
    Manual mode's `synchronous_standby_names` names the old standby slot,
    which under Patroni no standby uses, so every commit would wait forever.
- Patroni creates or changes roles only when it runs `initdb` itself. On
  existing data it never creates the replication or rewind role and never
  changes their passwords. The replication role exists in a manual-mode
  cluster, and `auto init` keeps its password. `auto join` creates the
  `synha_rewind` role on L while L's Postgres runs (step 2). `bootstrap adopt`
  checks both roles against the passwords in `secrets.yaml` without sending
  the passwords anywhere.
- Patroni drops replication slots it does not manage. synha's
  configuration tells it to leave manual mode's slots (`synha_<node>`) alone,
  so S keeps streaming from L through its old slot between steps 4 and 5.
  `finish-migration` drops them in step 6. That slot holds WAL for S only up
  to `replication.max_slot_wal_keep_size`, so do step 5 right after step 4.
- Patroni keeps a copy of its cluster-wide settings in `patroni.dynamic.json`
  in the data directory. On a data directory that ran under Patroni before (a
  second attempt after "Going back"), that copy would win over what
  `bootstrap adopt` renders. The image moves it aside (it renames it to
  `patroni.dynamic.json.synha-set-aside-<time>`) when it starts Patroni for an
  adoption, and "Going back" removes it.

### Where you run the commands

Every command in this section runs, on a data node, in the directory
`deploy/compose/auto` of your checkout (where `compose.yaml` of automatic mode
is), and on the witness in `deploy/compose/auto/witness`. Change into it once
and stay there:

- `compose` alone is the automatic-mode file of the directory you are in.
- `compose -f ../compose.yaml` is the manual-mode file you ran so far.
- `../synha` (on the witness `../../synha`) runs synha in the agent
  container, whichever file created it.
- Set two shell aliases before you start, so that the commands run as
  written. With Docker:

  ```sh
  alias compose='docker compose' engine=docker
  ```

  With Podman: `alias compose=podman-compose engine=podman` (or
  `compose='podman compose'`).

podman-compose has no `rm` command, so this section never uses `compose rm`.
It replaces a container with `compose up -d --force-recreate <service>`, and
removes the etcd container with `engine rm -f synha-etcd`. Put your
`CONTAINER_PREFIX` in front of the container name if you set one.

The two compose files read different `.env` files: docker compose reads the
`.env` next to the compose file, so `deploy/compose/auto/.env` for `compose`
and `deploy/compose/.env` for `compose -f ../compose.yaml`; podman-compose
reads both of those and then the `.env` of the directory you are in, which
wins. So make `deploy/compose/auto/.env` a copy of `deploy/compose/.env` with
one line added, `SYNHA_CONFIG_DIR` set to the **absolute** path of your
existing config directory, for example:

```sh
cp ../.env .env
echo "SYNHA_CONFIG_DIR=$(cd ../config && pwd)" >> .env
```

Then both files mount the same config directory whichever tool you use. Do the
same on the witness only if its `.env` already exists; it has no manual file.

### Before you start

- `../synha status` on both data nodes shows a healthy leader and a streaming
  standby. Fix anything else first. Note which node is L.
- Take a backup of L's database that you could restore without synha, for
  example `pg_dumpall` into a file off the machine, or a snapshot of the
  volume while Postgres is stopped.
- The same synha version on all three nodes, and the images from the
  prerequisites section. Upgrade the manual cluster to it first, standby
  first. Build the Patroni image from the same Postgres image (same major
  and minor version) as the data directories. It adds about 80 MB.
- The private link between all three is encrypted (WireGuard, Tailscale).
- You know the witness's address, and you have read the placement section.
- Plan for about one minute without Synapse in step 4, and do steps 4 to 6 in
  one sitting.
- `bootstrap adopt` does not carry `wal_keep_size` (a known limit): L gets
  `1GB` under Patroni. If L's `postgresql.conf` sets more, put that value in
  `auto.patroni.parameters.wal_keep_size` on both data nodes before step 4.
- Both data nodes' Synapse containers run synha's start gate, which
  `auto init` and `auto join` require. A container created from an older
  `compose.yaml` does not: recreate it from `../compose.yaml` of this release
  without starting it, first on S:

  ```sh
  compose -f ../compose.yaml up --no-start --force-recreate synapse
  ```

  On L this is a short outage. Stop the agent first, or it may start the old
  container again in the middle of the recreate, which then fails; started
  again, the agent starts the new container with its token:

  ```sh
  compose -f ../compose.yaml stop synha
  compose -f ../compose.yaml up --no-start --force-recreate synapse
  compose -f ../compose.yaml start synha
  ```

  Synapse then needs its usual start time before it answers (about 15s in
  the test suite). Do it at a quiet moment, and before step 1 wait until the
  `Synapse` line of `../synha status` on L says `running, healthy`.

  Steps 1 (on S) and 4 (on L, in its outage) recreate the Synapse container
  once more, from this directory's `compose.yaml`. That adds the lease
  watcher (design D39): the start gate stays the container's main process and
  stops Synapse when the serving lease the agent renews ends, whatever the
  container engine does. In automatic mode the agent starts no Synapse
  container without it, and `auto check` fails a node in automatic mode whose
  container lacks it (on L, still in manual mode, it only warns until step
  4). A manual-mode agent writes no lease, so a container with the lease
  watcher does not start in manual mode: "Going back" recreates it from
  `../compose.yaml`.
- If you run the boot helper, stop it on both data nodes for the migration,
  and start it again after step 6:

  ```sh
  compose --profile boot-helper stop boot-helper
  ```

Both compose files have the project name `synha` and the same service and
volume names, so the containers and volumes carry over. Never run `compose
down`. Name only the services you mean to change.

In your existing config directory's `config.yaml` add the `auto:` section and
the changes from `config.example.yaml`: the members, `auto.patroni`, and a
`synapse.stop_timeout` that, rounded up to a whole second and plus 4s, is
shorter than `auto.serve_lease` (at most 15s with the default lease of 20s;
the example's 5s leaves the agent 13s to ride out an unreadable etcd).
`postgres.superuser` stays the role you use now. Every cluster-wide setting
must be the same on both data nodes and the witness; enrolment refuses and
lists the differences otherwise. Keep `mode: manual` on L until step 4.
`auto init`, `auto join`, `auto check` and `auto bootstrap adopt` accept it
and check the file as an automatic-mode file.

Until a node's agent runs in automatic mode, nothing seals its etcd settings
(see "What each file holds"): L's etcd during steps 2 to 4, and any member
whose agent is stopped. A member that loses its etcd data in such a window can
rejoin by itself; avoid removing etcd volumes during the migration.

### 1. S: create the cluster material

S issues the certificates. It is a standby, so running it in automatic mode
disturbs nobody: its agent has no Synapse to stop, and its Postgres keeps
replicating from L in the old container. L cannot issue them, because its
agent would have to run in automatic mode before Patroni exists, and that
agent stops Synapse whenever Patroni does not answer.

On S set `mode: auto` in `config.yaml`, then:

```sh
../synha auto init
compose up --no-start --force-recreate synapse
compose up -d --force-recreate synha
compose up -d etcd
```

S's Synapse does not run (S is the standby); the second command recreates its
container from this directory's file, with the lease watcher, without starting
it. Your cluster token and replication password are kept. S's Postgres keeps
running as it is, in the container the manual file created. `auto init`
notices that this Postgres is a replica, says that this is the standby of a
migration, and prints the join commands for L and the witness. Copy them; each
works once, for 24 hours.

### 2. L: enroll, create the rewind role, start etcd

L keeps `mode: manual` and its manual agent keeps serving. Do not restart it.
Run L's join command from step 1:

```sh
../synha auto join --peer <S address>:7480 --token <L token> --ca-hash sha256:<pin>
compose up -d etcd
```

`auto join` checks S's certificate against the pin, writes the material and
creates the `synha_rewind` role in L's running Postgres, with the four
function grants `pg_rewind` needs. It prints that it did, and that L is the
leader to convert first. If it prints a warning instead, run
`../synha auto ensure-roles` while L's Postgres runs: Patroni will not create
the role on existing data.

### 3. The witness, and the check

On the witness, in `deploy/compose/auto/witness`, with `.env` and
`config/config.yaml` prepared as in "Bring up a new cluster", section 3:

```sh
compose up -d synha
../../synha witness init --peer <S address>:7480 --token <witness token> --ca-hash sha256:<pin>
compose restart synha
compose up -d etcd
```

Run `../synha auto check` on both data nodes and `../../synha auto check` on
the witness. Do not go on until etcd has quorum 3 of 3 and nothing FAILs. On
L, the `migration` row lists what step 4 will carry over into `patroni.yml`,
and the role and `md5 passwords` rows must be ok.

### 4. L: adopt, then the outage

Still with L's manual Postgres running:

```sh
../synha auto bootstrap adopt
```

It refuses, and changes nothing, unless L's Postgres runs as a primary, the
replication and rewind roles log in with the passwords in `secrets.yaml`, and
no role that can log in has an md5 password. Then it writes the settings it
carries over into L's `patroni.yml`, prints them, and designates L in etcd,
with L's system identifier, for one hour (`--for`). Go on at once.

Set `mode: auto` in L's `config.yaml`. Stop the agent first, so that nothing
restarts Synapse, then Synapse, then Postgres. Then recreate the Synapse
container from this directory's file (with the lease watcher, without starting
it), replace the Postgres container with the Patroni one, and the agent with
one in automatic mode:

```sh
compose stop synha
compose stop synapse
compose stop postgres
compose up --no-start --force-recreate synapse
compose up -d --force-recreate postgres synha
```

Watch it:

```sh
compose logs postgres | grep -E 'starting Patroni|Patroni not started'
../synha status
```

The guard logs `starting Patroni: ... designated to adopt its primary data`.
(Look in the whole log, as above: once Patroni runs, its own lines soon push
the guard's out of the last few.)
Patroni adopts L's data directory, writes the cluster's identity into etcd,
and takes the leader lock. The agent then starts Synapse. Users are back when
Synapse is healthy.

If the guard logs `Patroni not started` instead, it says why; Postgres has
not been started and nothing in the data directory has changed. The usual
reason is that the designation expired. Then put L back the way it was, and
repeat step 4:

```sh
compose stop postgres
compose -f ../compose.yaml up -d --force-recreate postgres
compose -f ../compose.yaml up --no-start --force-recreate synapse
# set mode: manual in config.yaml
compose -f ../compose.yaml up -d --force-recreate synha
../synha status
```

The manual agent starts Synapse again, in a container from the manual file:
one with the lease watcher would refuse to start without a lease.

### 5. S: convert the standby

S has kept replicating from L, with the old container, through its old slot.
Now replace its Postgres container with the Patroni one. S already runs in
automatic mode.

```sh
compose stop postgres
compose up -d --force-recreate postgres
compose logs postgres | grep -E 'starting Patroni|Patroni not started'
../synha auto check --patroni
../synha status
```

S's guard finds L's cluster in etcd with the same system identifier as S's
data and starts Patroni, which joins S as a replica of L. `status` now shows
the full automatic cluster, with S streaming.

### 6. Both: finish

On L, then on S:

```sh
../synha auto finish-migration
../synha auto check --patroni
```

It drops manual mode's replication slots that nothing uses any more, which
would otherwise hold WAL. Start the boot helper again if you use it
(`compose --profile boot-helper up -d boot-helper`).

### Going back

The rule: at no point may two nodes run Postgres as a primary. Patroni can
promote a node only while that node's Patroni runs, so Patroni is stopped on
the standby before anything happens to the leader. The working directories and
aliases are those of "Where you run the commands".

**Before step 4** nothing about L changed. On all three nodes stop and remove
etcd and its volume (on the witness the volume is `synha-witness_etcd-data`):

```sh
compose stop etcd
engine rm -f synha-etcd
engine volume rm synha_etcd-data
```

On S set `mode: manual` in `config.yaml`, recreate its Synapse container from
the manual file (step 1 recreated it with the lease watcher, which refuses to
start in manual mode), and start its agent with the manual file again:

```sh
compose -f ../compose.yaml up --no-start --force-recreate synapse
compose -f ../compose.yaml up -d --force-recreate synha
```

On the witness, stop the agent: `compose stop synha`. Keep `config/auto/`
until you are sure you do not want to try again; a new attempt starts with
"Trying again" below.

**After step 4.** Call `L` the node that holds the leader lock now
(`../synha status`, the `Lock` line), and `S` the other one. If no node holds
the lock (the guard started Patroni on L, but Patroni then failed), L is the
node you ran `bootstrap adopt` on. From step 2 below until L's manual agent has
started Synapse in step 4, the homeserver is down. Stop the boot helper on both
data nodes if you use it. Then, in this order:

1. On S, stop the agent and then Patroni. S's Postgres stops with it; it is a
   replica, nothing is lost, and nothing can promote it any more:

   ```sh
   compose stop synha
   compose stop postgres
   ```

2. On L, stop the agent, then Synapse, then Patroni. With no other Patroni
   running, Patroni shuts L's Postgres down cleanly and nothing takes over:

   ```sh
   compose stop synha
   compose stop synapse
   compose stop postgres
   ```

3. On all three nodes, stop etcd and remove it with its volume, all three
   together: a cluster with some etcd volumes removed and others kept cannot
   start again. Patroni is stopped on both data nodes by now, and it stays
   stopped: a Patroni that runs when an empty etcd comes up makes a new
   cluster from its own data by itself. On the witness the volume is
   `synha-witness_etcd-data`:

   ```sh
   compose stop etcd
   engine rm -f synha-etcd
   engine volume rm synha_etcd-data
   ```

4. On L, put Postgres's own configuration back, remove Patroni's cached
   settings, and start Postgres with the manual file. Patroni renamed the
   original `postgresql.conf` to `postgresql.base.conf`:

   ```sh
   compose -f ../compose.yaml run --rm --no-deps --entrypoint sh postgres \
     -c 'cd /var/lib/postgresql/data && mv postgresql.base.conf postgresql.conf && rm -f patroni.dynamic.json'
   compose -f ../compose.yaml up -d --force-recreate postgres
   until compose -f ../compose.yaml exec -T postgres pg_isready -h 127.0.0.1 -q; do sleep 1; done
   ```

   (`up -d` returns once the container has started; the `until` line waits
   for Postgres to accept connections.) The image removed
   `max_slot_wal_keep_size` from `postgresql.auto.conf`, so set it again, with your `replication.max_slot_wal_keep_size` (8GB in the
   example), and with the role in `postgres.superuser` if it is not `synapse`:

   ```sh
   compose -f ../compose.yaml exec postgres psql -U synapse -d postgres \
     -c "ALTER SYSTEM SET max_slot_wal_keep_size = '8GB'" -c "SELECT pg_reload_conf()"
   ```

   Set `mode: manual` in L's `config.yaml`, recreate the Synapse container
   from the manual file without starting it (the automatic-mode one has the
   lease watcher, which refuses to start without a lease), and start the
   agent with the manual file:

   ```sh
   compose -f ../compose.yaml up --no-start --force-recreate synapse
   compose -f ../compose.yaml up -d --force-recreate synha
   ../synha status
   ```

   `status` shows L as the leader at its epoch; if it shows L as a standby,
   run `../synha promote` on L. It shows the replication lag and asks you to
   confirm, and, because S's agent is stopped and cannot answer, asks you to
   confirm that the old leader is down: it is, S's Postgres stopped in step 1.
   Answer yes to both (non-interactively: `../synha promote --yes
   --confirm-old-leader-down`). The agent starts Synapse. If `status` then
   shows L as the leader with Synapse kept down because leadership could not
   be confirmed (the fence check `start`, with
   `fencing.on_unconfirmed_start: stay-down`), that is S's agent being
   stopped: run `../synha start --force` on L. S is certainly stopped.
   Patroni's `pg_hba.conf` stays; it has the replication and client lines
   manual mode needs.

5. On S, set `mode: manual` in `config.yaml`, recreate the Synapse container
   from the manual file without starting it, start the agent with the manual
   file, create the manual Postgres container without starting it, and
   rebuild S from L:

   ```sh
   compose -f ../compose.yaml up --no-start --force-recreate synapse
   compose -f ../compose.yaml up -d --force-recreate synha
   compose -f ../compose.yaml up --no-start --force-recreate postgres
   while ../synha status >/dev/null 2>&1; [ $? -eq 2 ]; do sleep 2; done
   ../synha rejoin
   ```

   (The agent answers a few seconds after its container starts. Until then
   `status` exits with 2; once it answers it exits with 1, because S has no
   running database yet. If the loop does not end within a minute, read
   `compose -f ../compose.yaml logs synha`.)

6. Once `rejoin` has reported S as a streaming standby, drop the replication
   slots that Patroni kept. Manual mode streams through one slot on L,
   `synha_` and S's node ID (`synha_vps` when S is `vps`). Patroni named its
   slots after a node ID alone, in lowercase with `_` for `-` and `.`: on L
   the slot for S (`vps`), and on S, if it has one, the slot for L (`home`;
   S keeps it from a time it was the primary). Nothing uses them any more, but
   each holds WAL on its node: with `max_slot_wal_keep_size` back at 8GB, up
   to 8 GB. On L:

   ```sh
   compose -f ../compose.yaml exec postgres psql -U synapse -d postgres \
     -c "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = 'vps'" \
     -c "SELECT slot_name, active FROM pg_replication_slots"
   ```

   The list at the end shows one slot, `synha_vps`, active. On S:

   ```sh
   compose -f ../compose.yaml exec postgres psql -U synapse -d postgres \
     -c "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = 'home'" \
     -c "SELECT slot_name, active FROM pg_replication_slots"
   ```

   The list at the end is empty: a manual standby has no slot. Each command
   drops nothing when the slot is not there, and Postgres refuses to drop a
   slot that is in use.

7. On the witness, stop the agent: `compose stop synha`.

Keep `config/auto/` until you are sure you do not want to try again.

**Trying again.** `config/auto/` is still there, so steps 1 to 3 need not run
again. But the agents sealed the etcd settings of S and the witness during the
attempt (see "What each file holds"), and with the etcd volumes gone a sealed
member refuses to start. So:

1. On the witness: `compose up -d synha`.
2. On S: set `mode: auto` in `config.yaml`, then `compose up --no-start
   --force-recreate synapse` (going back gave it the manual file's container)
   and `compose up -d --force-recreate synha`.
3. On all three nodes, with every etcd container removed, reset the etcd
   settings to a new etcd cluster (the cluster token is kept):

   ```sh
   ../synha auto member reset --yes      # ../../synha on the witness
   ```

4. On all three nodes: `compose up -d --force-recreate etcd`. Then
   `auto check` on all three until etcd has quorum 3 of 3 and nothing FAILs.
5. On S: `../synha auto accept-store`. S's agent remembers the etcd cluster
   of the first attempt and holds the new one as lost, with Postgres kept
   stopped, until you acknowledge it.
6. Go on with step 4, with one change on L if the first attempt had passed
   step 4 there (L's agent ran in automatic mode then, and its state volume
   remembers that etcd): start L's agent before its Postgres and acknowledge
   the new etcd in between. Instead of the last command of step 4's outage:

   ```sh
   compose up -d --force-recreate synha
   ../synha auto accept-store
   compose up -d --force-recreate postgres
   ```

## How one Synapse and one primary are kept

Patroni decides which data node is the primary. On top of that the agent
keeps two promises that do not depend on Patroni's timing.

**Synapse runs on one node at a time.** The leader's agent reads its leader
record in etcd every second. Each read that finds the record naming this node
lets Synapse run for `auto.serve_lease` (20s) more, counted from when the read
began. If no read confirms it again, the agent stops Synapse before the lease
ends, whatever else is going on. An explicit "no" stops Synapse at once:
Patroni says this node does not hold the lock, or etcd shows the lock or the
record somewhere else. A Patroni that does not answer for a few seconds does
not restart Synapse.

**Synapse stops on its lease even when nothing else can stop it.** The agent
writes the lease to the `synha-lease` volume, a tmpfs that Synapse mounts
read-only, after every decision: until when Synapse may run, on the boot clock
and on the wall clock, never later than the agent's own stop. Synapse's start
gate (`synapse-start.sh`) stays the container's main process and watches that
file every 0.25s: when the lease ends it sends Synapse SIGTERM, and
`synapse.stop_timeout` later SIGKILL, 2s before the lease runs out. So Synapse
stops in time when the container engine does not answer (a host whose disk
stalls), when the agent is stopped or restarting, and when the agent's guard
is held up (design D39). A file it cannot read changes nothing: the watcher
keeps the last lease it read. A container paused, or a host suspended, past
the lease's end has Synapse killed at once when it runs again. A forward step
of the host's wall clock past the lease's end (an NTP correction of more than
about 12s with the defaults) stops Synapse once, as it can the agent's own
check; the agent then starts Synapse again under its next confirmation, at the
same epoch. The container exits with status 78 then, and its log says
`synha-start: the serving lease ended`. When the agent stops Synapse itself
(a switchover, a demotion), it marks the lease withdrawn, the watcher sends
SIGTERM as well, and the log says `synha withdrew the serving lease`: exit
status 78 is then the normal end of a planned stop. If the watcher itself
dies, every process in the container dies with it: it is PID 1, which is why
the Synapse service has `init: false`. The agent's `/leader` endpoint answers
503 from the moment Synapse may not serve, without waiting for the engine, and
`../synha status` shows `engine.unresponsive` while the engine does not
answer.

When leadership moves, the new leader's agent writes the record in one etcd
transaction that also checks that Patroni's lock names it. If the old leader
had stopped Synapse and marked the record released, the new leader starts
Synapse at once. Otherwise it waits the lease plus 2s first, so that the old
leader's Synapse has certainly stopped. `../synha status` shows the wait and
its remaining time. An unplanned failover therefore takes about 22s longer
than Patroni alone; a planned switchover does not wait.

**Postgres is writable on one node at a time.** Patroni demotes a primary that
cannot renew its lock, but only while it runs. A frozen or hung Patroni would
leave Postgres writable after the other node has promoted. With
`auto.fence_postgres` (on by default) the agent watches the lock itself: when
etcd shows the lock held by the other node, or this node's lock is about to
expire unrenewed, and the local Postgres may still accept writes, the agent
kills the Postgres container and starts it again. Patroni comes back and
rejoins as a replica. The agent never does this on a node that has not held
the lock, or before any lock exists. `../synha status` shows each kill and its
reason on the `Fencing` line.

The kill comes 2s before the lock can expire, as the agent last read it from
etcd. That is at most `ttl` after Patroni's last renewal, or `ttl` plus etcd's
5s election timeout after a change of etcd's leader, which gives every lease a
full `ttl` again. So when etcd loses its quorum and Patroni does not demote,
Postgres stays writable for up to about 28s after the loss, or 33s when such a
change came shortly before it (design D58).

One case kills a healthy Postgres: the agent cannot reach any etcd member for
about the lock's whole remaining life (about 28s with the defaults) while
Patroni still can. Synapse has stopped on its lease by then, so the homeserver
is already down, and it happens once per such outage; Patroni then resumes as
the primary.

`auto.patroni.watchdog` (`off`, `automatic` or `required`) turns on Patroni's
own watchdog for hosts that pass `/dev/watchdog` into the postgres container.

### Slow links

A read of etcd crosses the link between the sites about twice (etcd's
leader confirms every read with the other members), so its time follows the
link's latency. A slow read is safe: the lease counts from when the read
began. A read that does not answer is not. The agent gives each read 3.5s
(with the default 20s lease and 5s stop timeout; design D35), asks the next
etcd member when one has not answered within a quarter of that, and keeps
waiting for the slow one meanwhile. One read may fail between two that
answer; Synapse stops about 13s after the start of the last read that
answered.

The supported limit is 200ms +/- 50ms of latency each way with 2% packet
loss, which the test suite checks for three minutes: nothing fails over and
Synapse does not stop. Patroni, not the agent, sets that limit: it must
finish its own requests to etcd within `retry_timeout` (10s, shared by the
three members), and demotes when it cannot. At 300ms +/- 100ms with 5% loss
the agent's reads still answer (up to about 3.5s, the lease renewed at least
every 4s of its 13s), but Patroni may give up its retries, demote and promote
again although it kept the lock: about 20s without Synapse, nothing lost
(measured on 2026-12-11 and 2026-12-12; the test suite checks only that
nothing unsafe happens there). Loss lowers every figure, since each lost
packet costs a retransmission of a round trip or more.
`../synha status` shows the agent's reads of the last minute on the
`Store reads` line (the longest, how many failed, the budget, and the longest
the lease went without a renewal against the 13s), and warns once a read
took half the budget or more, or failed after all of it.
`../synha auto check` times a read through each member (`etcd read time`)
and warns on the same threshold. Run it on the data nodes: the witness
serves no lease, so its own reads may take 5s. A longer `auto.serve_lease` gives reads more
time (up to 5s from a 25s lease), at the cost of a longer unplanned failover.

The 200ms/2% figure assumes that etcd and Patroni get the CPU they need. On a
host that is also busy (the test suite saw it at load 9 to 15), or on a link
beyond it (300ms/5%, also with an idle host), Patroni on the leader can fail
to finish its requests to etcd within `retry_timeout`, and then demotes and
promotes again although it never lost the lock: 16 to 21s without Synapse,
nothing lost, the same node leading. Its log (`compose logs postgres`) shows `demoting self because DCS is
not accessible and I was a leader`, followed some seconds later by `promoted
self to leader because I had the session lock`; etcd's log shows `apply
request took too long` and slow transactions at the same time. Give the
machines CPU headroom, or keep the slow link short. (A later version may move
to `loop_wait 5s` with `retry_timeout 12s`, which gives Patroni more time
without a longer failover.)

Not covered:

- An agent that is itself frozen or stopped cannot stop Synapse. Patroni still
  demotes Postgres, so that Synapse cannot write.
- About one isolation of the leader in ten, Patroni renews the lock just
  before the cut, after the agent's last look. The agent then kills Postgres
  a few seconds before Patroni would have stopped it. That is safe but less
  tidy; `auto.patroni.loop_wait: 5s` (with ttl 30s) avoids it.
- A freeze of the whole node for longer than the lock's ttl: when it thaws,
  its Postgres can accept commits for up to about two seconds before Patroni
  or the agent acts. Synchronous replication (`replication.synchronous`) or a
  hardware watchdog closes that window. Those commits are lost: the agent
  then keeps that node's Postgres stopped until the other node holds the lock
  again, deletes Patroni's leader key if the thawed node's Patroni got it back
  (design D36), and the node rejoins as a replica. See the runbook "A node
  frozen longer than the lock".

The agent also reads Patroni's dynamic configuration at the start of a term
and every five minutes. A `ttl`, `loop_wait`, `retry_timeout`,
`maximum_lag_on_failover` or `synchronous_mode` that differs from this node's
configuration, and pause mode, are problems in `status`. The leader writes its
own values back.

## Switchover, promote and rejoin

- `../synha switchover`, on the leader: stops Synapse, runs a final file sync,
  marks the record released and asks Patroni to switch over to the other data
  node. The other node starts Synapse without waiting. If anything fails
  before Patroni has moved the lock, Synapse starts here again. The one
  failure it tries again is a final sync in which ssh could not resolve the
  other node's name because of a temporary DNS failure (`Could not resolve
  hostname ...: Try again`): up to 3 tries, 2 seconds apart, none started
  more than 10 seconds after the first. The message after an abort is
  `switchover aborted at final sync, ...` followed by the sync's error.
- `../synha promote`, on a replica, when no member holds the lock although a
  replica exists (status shows `Promotion WITHHELD`, usually because the
  replica is further behind than `maximum_lag_on_failover`): asks Patroni to
  fail over to this node after you confirm the lag. It refuses without etcd
  quorum, and while another node holds the lock.
- `../synha rejoin`, on a replica that cannot catch up: asks Patroni to
  delete this node's database and copy it again from the leader, after you
  confirm.

`patronictl switchover` and `patronictl failover` are safe too, but the old
leader's agent learns of them only from Patroni, so the new leader usually
waits the lease before it starts Synapse. Prefer `../synha switchover`.

## Repair and maintenance

[`docs/auto-runbooks.md`](../../../docs/auto-runbooks.md) has step-by-step
procedures, each with what to check before and after:

- replace a dead data node, or the witness;
- an etcd member lost its data (`synha auto member replace`, then
  `synha auto member rejoin`);
- a replica cannot catch up (`synha rejoin`);
- etcd is out of space (alarms, compaction, defragmentation);
- disk full on the leader (the Postgres data volume; in automatic mode the
  leader hands over by itself when the other node has room);
- restore after losing etcd entirely;
- back up and restore the CA key;
- renew certificates (`synha auto renew`, `synha auto allow-enroll`);
- rolling upgrades of Postgres minor versions, Patroni, etcd and the agent;
- start over.

Commands that help on a running cluster:

| Command | Where | What it does |
| --- | --- | --- |
| `synha auto check` | any node | read-only health check of everything above |
| `synha auto render` | any node | writes the generated files again from `config.yaml`; never a new CA or password |
| `synha auto renew` | issuing node | issues this node's certificate again from the same CA |
| `synha auto allow-enroll NODE` | issuing node | a new one-time join token for NODE |
| `synha auto member replace NODE` | a healthy node | removes NODE's etcd member and adds it back empty |
| `synha auto member rejoin` | the repaired node | points etcd at a fresh data directory that joins the running cluster |
| `synha auto member reset` | every node | after all etcd volumes were removed: renders `etcd.env` for a new etcd cluster |
| `synha auto accept-store` | both data nodes | after etcd was restored or set up again: lets the agent use the new etcd (until then it keeps Synapse and Postgres stopped) |
| `synha auto ensure-roles` | a data node with a running primary | sets the rewind (and with `--replication` the replication) role to the passwords in `secrets.yaml` |
| `synha auto member remove NAME_OR_ID` | a healthy node | removes a stale etcd member that is not in `auto.members` |
| `synha auto bootstrap show` | any node | whether the cluster exists in etcd, and who is designated |

## Known limits

- A link between the sites with more latency or loss than 200ms +/- 50ms
  each way with 2% loss (the supported, tested case) may make Patroni give
  up its requests to etcd and demote the leader for 10 to 35s at a time,
  sometimes twice in a few minutes (seen at 300ms +/- 100ms with 5% loss),
  and more makes the agent's reads of etcd
  fail, so that the leader stops Synapse although nothing else failed (see
  "Slow links").

- Synapse's start gate (design D33) and its lease watcher (D39) need the
  host's `/proc/uptime` and boot ID inside the Synapse container. Docker and
  Podman give a container the host's; a runtime that virtualises them (lxcfs)
  makes the gate refuse every start, so Synapse does not start on such a host.
- The lease watcher must be the Synapse container's main process: an engine
  whose default runs an init process in every container (`init = true` in
  `containers.conf`, `"init": true` in Docker's `daemon.json`) must leave it
  off for Synapse. Docker Compose honours the service's `init: false`;
  podman-compose passes nothing for it, so with Podman's default on, the gate
  refuses every start and says why.
- With the container engine hung and Patroni stuck at the same time (it
  neither renews its lock nor demotes), nothing stops the old primary: the
  agent kills Postgres through the engine. Synapse is stopped by its lease
  watcher, so nothing of synha writes there, but whatever else is connected
  can. Patroni's watchdog (`auto.patroni.watchdog` with `/dev/watchdog`)
  covers it; see the runbook "The container engine does not answer".
- etcd has no role-based access control: any certificate the cluster CA
  issued, the witness's included, may read and write every key and change the
  membership. The witness holds no password and cannot enroll as a data node,
  but a compromised witness could still disrupt the cluster through etcd. Keep
  it as well protected as the data nodes. See `SECURITY.md`.
- Enrolment, etcd and the start guard use TLS. The agents' peer API, Postgres
  replication, Patroni's REST API and the file-sync control traffic do not;
  they rely on the encrypted private link.
- A re-issued certificate does not revoke the old one: synha keeps no
  revocation list. Every certificate expires with the CA, ten years after
  `auto init`; the CA itself cannot be renewed in place (see the runbooks).
- The start guard protects only a Patroni that starts. A Patroni that is
  already running when etcd comes back empty does not wait: the running
  Patroni processes race for the lock, and within seconds the winner makes a new
  cluster from its own data, a lagging replica included. So before etcd is
  emptied or replaced wholesale, stop the Patroni container on both data nodes
  (`compose stop postgres`), as the runbooks do, and start them only when the
  guard is to decide. `synha auto member reset` and `synha auto init --force`
  refuse while this node's Patroni container runs. The data nodes' agents
  also hold an etcd that is not the one they confirmed as lost, with Synapse
  and Postgres kept stopped, until `synha auto accept-store` acknowledges it.
