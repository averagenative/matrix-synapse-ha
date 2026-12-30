# postgres-patroni

Patroni 4.x with etcd v3 support, added on top of your existing official `postgres` image. The data
directory keeps the Postgres major version and C library it already has. The image works for
Alpine-based and Debian-based official images.

Patroni runs as the container's main process (PID 1) and starts, promotes, demotes and rejoins
Postgres itself. The official image's `docker-entrypoint.sh` (and its `initdb`) is not used.

## Get the image

The image is published to the GitHub Container Registry for Postgres 15 and 17, built on
`docker.io/library/postgres:<major>-alpine` for `linux/amd64` and `linux/arm64`:

```
ghcr.io/averagenative/matrix-synapse-ha/postgres-patroni:<major>-<version>   a release, for example 17-0.3.0
ghcr.io/averagenative/matrix-synapse-ha/postgres-patroni:<major>-<major.minor>   the newest patch of a release line, for example 17-0.3
ghcr.io/averagenative/matrix-synapse-ha/postgres-patroni:<major>                the newest release, for example 17
ghcr.io/averagenative/matrix-synapse-ha/postgres-patroni:<major>-main            the last push to main
ghcr.io/averagenative/matrix-synapse-ha/postgres-patroni:<major>-sha-<commit>    one commit
```

Use the major of your data directory. Pin `<major>-<version>` in `SYNHA_PATRONI_IMAGE` so a pull
never moves the image, and use the same synha release as the agent. There is no `latest`. Pre-releases
(for example `v0.3.0-rc.1`) publish `<major>-0.3.0-rc.1` only. For another major, or a Debian-based
or private Postgres image, build it yourself.

## Build

```sh
podman build \
  --build-arg BASE_IMAGE=docker.io/library/postgres:17-alpine \
  --build-arg PATRONI_VERSION=4.1.5 \
  -t synha-postgres-patroni deploy/images/postgres-patroni
```

`BASE_IMAGE` must be the same Postgres major version as the data directory you mount.

## Mounts

| Path in the container | What | Mode |
| --- | --- | --- |
| `/etc/patroni` | Directory with the rendered `patroni.yml` and, when etcd uses TLS, a `tls/` directory with the CA, certificate and key it names | read-only |
| `/var/lib/postgresql/data` (or whatever `postgresql.data_dir` says) | The Postgres data volume | read-write |

On start the entrypoint:

- refuses to run, with a clear message, when `/etc/patroni/patroni.yml` is missing;
- reads `postgresql.data_dir` from the file, creates it if needed, sets owner `postgres` and mode 0700 (only
  the top-level directory is changed, never its contents);
- copies `patroni.yml` to a private file owned by `postgres` (it contains passwords, so keep the original at
  mode 0600) and runs Patroni as `postgres` through `su-exec` (Alpine) or `setpriv` (Debian).
  The image does not contain `gosu`: the build removes the one in the base image. To run a command
  as `postgres` in the container, use `compose exec -u postgres`.

- copies every file in `/etc/patroni/tls/` to `/run/patroni/tls/`, owned by `postgres`, with mode 0600 for
  files that end in `.key` and 0644 for the rest. The mounted originals are owned by root, and Patroni runs as
  `postgres`, so `patroni.yml` names the copies (`synha auto init` renders it that way: `etcd3.cacert`, `cert`
  and `key` point to `/run/patroni/tls/ca.crt`, `node.crt` and `node.key`);
- refuses to run, with a message that names the file, when `patroni.yml` names a file under
  `/run/patroni/tls/` that `/etc/patroni/tls/` does not hold.

When the container runs with `--user` instead of as root, the entrypoint cannot change owners. It copies the
files as that user, which must be able to read the mounted originals.

## Running it

The engine must restart the container (`restart: unless-stopped`). Patroni, not the engine, decides whether
Postgres is a primary, so the container exits when Patroni exits and relies on the engine to bring it back.
Give it a stop grace period of at least 30 seconds so Patroni can shut Postgres down cleanly on `SIGTERM`.

The REST API listens where `restapi.listen` says (conventionally 8008). Patroni on the other node and the
`synha` agent both talk to it, so publish it only on the container network.

## Start guard

The entrypoint does not start Patroni directly. It runs the start guard (`synha-guard.py`) first. The guard
decides whether Patroni may start on this node, and then replaces itself with Patroni.

The guard reads two things from etcd, over TLS, in one linearizable read: Patroni's `initialize` key and the
designation at `/synha/<cluster>/bootstrap`. Then it applies these rules:

- etcd holds a cluster: Patroni starts if the data directory is empty (Patroni clones it from the leader) or
  belongs to that same database. A data directory of another database waits.
- etcd holds no cluster: Patroni starts only on the node that an operator designated, and only with the data
  the designation expects. Every other node waits.
- etcd cannot be read: the guard waits.

A node that waits does not exit, so the engine does not restart it in a loop. The container stays up and logs
lines that start with `synha-guard:`, which say why it waits. Read them with `compose logs postgres`.

Designate a node with `synha auto bootstrap new` (an empty data directory, for a new cluster),
`synha auto bootstrap adopt` (a running primary, for a migration from manual mode) or
`synha auto bootstrap restore --sysid ID` (after etcd lost its data). A designation expires, by default after
one hour.

Before the guard starts Patroni on an existing data directory, it removes `synchronous_standby_names` and
`max_slot_wal_keep_size` from `postgresql.auto.conf`. Patroni manages both, and a value in that file would
override it. A leftover `synchronous_standby_names` from manual mode names a standby that no longer exists, and
every commit would wait.

## libpq keepalives

The guard starts Patroni with `PGSERVICEFILE=/usr/local/lib/synha/pg_service.conf` and `PGSERVICE=synha`
(synha design D52). libpq then gives every connection that Patroni and its children make (`pg_rewind`,
`pg_basebackup`, the walreceiver, Patroni's own) TCP keepalives and a `tcp_user_timeout` of 120 seconds, unless
the connection sets them itself. A connection whose other side has answered nothing for 2 minutes ends, instead
of waiting until the kernel gives up (about 15 minutes, or hours). Patroni's configuration cannot carry these
settings: it drops them from the connection strings it builds. The guard leaves them out when the container's
environment sets `SYNHA_LIBPQ_KEEPALIVES=off`, `PGSERVICE` or `PGSERVICEFILE`, and logs what it did. Commands
run with `compose exec` do not get them. The build fails when a libpq in the image does not accept the file.
