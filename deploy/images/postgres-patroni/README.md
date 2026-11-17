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
| `/etc/patroni` | Directory with the rendered `patroni.yml` and, when etcd uses TLS, the CA, certificate and key it names | read-only |
| `/var/lib/postgresql/data` (or whatever `postgresql.data_dir` says) | The Postgres data volume | read-write |

On start the entrypoint:

- refuses to run, with a clear message, when `/etc/patroni/patroni.yml` is missing;
- reads `postgresql.data_dir` from the file, creates it if needed, sets owner `postgres` and mode 0700 (only
  the top-level directory is changed, never its contents);
- copies `patroni.yml` to a private file owned by `postgres` (it contains passwords, so keep the original at
  mode 0600) and runs Patroni as `postgres` through `su-exec` or `gosu`.

Certificates and keys that `patroni.yml` points to are read by the `postgres` user (uid 70 on Alpine images,
999 on Debian images), so they must be readable by that uid.

## Running it

The engine must restart the container (`restart: unless-stopped`). Patroni, not the engine, decides whether
Postgres is a primary, so the container exits when Patroni exits and relies on the engine to bring it back.
Give it a stop grace period of at least 30 seconds so Patroni can shut Postgres down cleanly on `SIGTERM`.

The REST API listens where `restapi.listen` says (conventionally 8008). Patroni on the other node and the
`synha` agent both talk to it, so publish it only on the container network.
