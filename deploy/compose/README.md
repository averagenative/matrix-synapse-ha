# Node stack

One synha node as a compose project: Synapse, Postgres, the synha agent and
the file-sync sshd sidecar. Use the same `compose.yaml` on both nodes; only
`.env` and `config/config.yaml` differ.

Everything below works with either engine. Write `compose` for `docker compose`
or `podman compose`. Run the commands in this directory.

## Prerequisites

- Docker, or Podman 4.4 or later (rootful or rootless). Nothing else is needed
  on the host.
- The engine's API socket, because the agent starts and stops Synapse and
  Postgres through it:
  - Rootless Podman: `systemctl --user enable --now podman.socket` and
    `loginctl enable-linger "$USER"`.
  - Rootful Podman: `sudo systemctl enable --now podman.socket`.
  - Docker: the socket exists once the daemon runs.
- An encrypted private link between the two nodes (WireGuard or Tailscale)
  and this node's address on it. Not a bare LAN: the agents' peer API is plain
  HTTP with a bearer token that also authorizes demotion and joins, and
  replication is plain Postgres. See `SECURITY.md` at the repository root.
- SELinux: leave it enforcing. The volume labels and the agent's
  `security_opt: label=disable` in `compose.yaml` are what make it work.

## Bring up a node

1. Build the two images (or pull them from your registry and set `SYNHA_IMAGE`
   and `SYNHA_SSHD_IMAGE` in `.env`). From the repository root:

   ```sh
   make image image-sshd
   ```

2. Create the configuration:

   ```sh
   cp .env.example .env
   mkdir config
   cp config.example.yaml config/config.yaml
   ```

   Edit `.env`: `PRIVATE_ADDR` (this node's private-link address),
   `POSTGRES_PASSWORD` and `ENGINE_SOCKET` (the comments list the path for each
   engine). Edit `config/config.yaml`: `node_id`, the server name in
   `sync.config_paths`, and `private_address` (the same value as
   `PRIVATE_ADDR`). From it the agent derives the addresses the peer uses:
   `listen.advertise` (port 7480), `postgres.advertise_address` (5432) and
   `sync.advertise_address` (2222). If you changed `API_PORT`,
   `POSTGRES_PORT` or `SSHD_PORT`, set the matching key explicitly; an
   explicit key always wins.

3. Generate Synapse's configuration into its data volume. Use your own server
   name:

   ```sh
   compose run --rm -e SYNAPSE_SERVER_NAME=example.org -e SYNAPSE_REPORT_STATS=no synapse generate
   ```

4. Point Synapse at the `postgres` service by replacing the generated SQLite
   `database:` block:

   ```sh
   compose run --rm --entrypoint sh synapse -c '
   sed -i "/^database:/,/^[^ ]/{/^database:/d;/^ /d}" /data/homeserver.yaml
   cat >> /data/homeserver.yaml <<EOF

   database:
     name: psycopg2
     args:
       user: synapse
       password: $POSTGRES_PASSWORD
       database: synapse
       host: postgres
       cp_min: 5
       cp_max: 10
   EOF'
   ```

5. Create Synapse's container without starting it, then start the rest. Never
   run a bare `compose up`: only the agent may start Synapse. The Synapse
   container runs synha's start gate, `synapse-start.sh` next to this file,
   so a start the agent did not make exits with status 77 before Synapse
   runs (see Notes), but name the services you want anyway.

   ```sh
   compose up --no-start synapse
   compose up -d postgres synha sync-sshd
   ```

   Postgres creates the `synapse` database as UTF8 with C collation on first
   start. `sync-sshd` waits until the agent installs the peer's sync key
   during `join` (on the first node, when the standby joins); it picks up the
   key, and any later change to it, within seconds, without a restart.

   On the second node (the one that joins as standby), skip steps 3 and 4
   and do not start Postgres: `synha join` fills the empty database volume
   with a copy of the leader's database, and file sync brings Synapse's
   configuration and signing key from the leader. Create both containers
   without starting them:

   ```sh
   compose up --no-start synapse postgres
   compose up -d synha sync-sshd
   ```

   If Postgres was started there anyway, it created an empty database, and
   `join` asks before replacing it (or pass `--overwrite`).

6. Check the agent, then initialise or join the cluster with the `synha`
   commands (see the project documentation for `synha init` and `synha join`):

   ```sh
   ./synha status
   ```

`./synha` runs `synha` inside the agent container with `podman exec` or
`docker exec`, so no host binary is needed. Set `SYNHA_ENGINE` to force an
engine.

## Why the ports look like this

Synapse's port is published on all interfaces: put your reverse proxy in front
of it. Postgres (5432), the agent API (7480), the leader endpoint (7481) and
the sync sshd (2222) are published on `PRIVATE_ADDR` only, never `0.0.0.0`.
They are not safe for the public internet, and compose refuses to start if
`PRIVATE_ADDR` is unset.

## Starting after a reboot

The agent and the sync sidecar publish ports on `PRIVATE_ADDR`. If that
address does not exist when the engine starts them at boot, the start fails,
and Docker does not try again: the containers stay stopped, and without the
agent nothing starts Synapse. This happens when the private link comes up
after the engine. Tailscale, for example, gets its address only after it has
reached the internet, and nothing orders it before Docker.

Pick one fix:

- As root, let the engine bind an address that does not exist yet:

  ```sh
  echo 'net.ipv4.ip_nonlocal_bind = 1' | sudo tee /etc/sysctl.d/90-synha.conf
  sudo sysctl --system
  ```

  The agent then starts at boot and waits for its peer as usual.
- Without root, run the `boot-helper` service. It has no ports, so it always
  starts, and it starts the agent and the sidecar when they failed on a
  networking error. It leaves alone a container that you stopped yourself.

  ```sh
  compose --profile boot-helper up -d boot-helper
  ```

After a reboot, check with `./synha status`.

## Notes

- Containers are named `synapse`, `synapse-postgres`, `synha-agent` and
  `synha-sshd`. The names `synapse` and `synapse-postgres` match
  `config.example.yaml`; change both together.
- SELinux labels: `:z` on volumes shared between containers, `:Z` on the
  agent's private config and state. The agent runs with
  `security_opt: label=disable` because a confined container cannot connect to
  the engine socket, and relabelling the socket would break the engine. No
  other service is unconfined.
- Rootless Podman cannot publish ports below 1024 and does not restart
  containers at boot unless you enable lingering and `podman-restart.service`
  (or run the stack from systemd).
- Synapse and Postgres have `restart: "no"` on purpose: the agent starts them
  according to the node's role.
- Synapse's start gate. The Synapse service's entrypoint is
  `synapse-start.sh` (mounted read-only from this directory), and the
  `synapse-start` volume is mounted read-only in Synapse and read-write in the
  agent, at `/synha-start` in both (`synapse.start_token_dir`). Right before
  the agent starts Synapse it writes a start token there; the script starts
  Synapse only while that token is valid. Any other start (a bare
  `compose up`, `engine start synapse`, an engine carrying out a start whose
  request had failed) prints `synha did not authorise this start of Synapse`
  and exits with status 77. `compose run --rm synapse generate` and
  `migrate_config` need no token: Synapse's image only writes configuration in
  those modes. In manual mode the gate is recommended, not required: `status`
  warns when the Synapse container does not have it, and a container without
  it keeps working. Automatic mode requires it, and its compose file also
  makes the gate Synapse's lease watcher (design D39: it stays the main
  process and stops Synapse when the serving lease ends). Manual mode has no
  serving lease, so this file does not set `SYNHA_SERVE_LEASE`, and the gate
  hands the container over to Synapse once it has started it.
- podman-compose labels every container with
  `PODMAN_SYSTEMD_UNIT=podman-compose@<project>.service`, the unit of its
  optional systemd integration. Do not register (`podman-compose systemd -a
  register`) or enable that unit for a synha node: it starts every container
  of the project at boot, Synapse included. synha cannot see from the engine
  whether it is enabled, so it does not refuse the label itself; it does
  refuse containers owned by any other systemd unit (Quadlet,
  `podman generate systemd`).
- `CONTAINER_PREFIX` and `SYNHA_CONFIG_DIR` in `.env` exist so that two nodes
  can run on one host, as the end-to-end tests do. Leave them unset on real
  nodes; if you set `CONTAINER_PREFIX`, change the container names in
  `config/config.yaml` to match.
