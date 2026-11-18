# postgres-patroni

Patroni 4.x with etcd v3 support, added on top of your existing official `postgres` image. The data
directory keeps the Postgres major version and C library it already has. The image works for
Alpine-based and Debian-based official images.

Patroni runs as the container's main process (PID 1) and starts, promotes, demotes and rejoins
Postgres itself. The official image's `docker-entrypoint.sh` (and its `initdb`) is not used.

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
  mode 0600) and runs Patroni as `postgres` through `su-exec` or `gosu`.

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
