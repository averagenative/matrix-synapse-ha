#!/bin/sh
# Entrypoint for the synha Patroni image.
#
# It deliberately does not call the official image's docker-entrypoint.sh: Patroni decides
# whether to initialise a new database, clone a replica or start an existing data directory.
set -eu

SRC_CONF=/etc/patroni/patroni.yml
RUN_CONF=/run/patroni/patroni.yml

die() {
    echo "synha-patroni: $*" >&2
    exit 1
}

[ -r "$SRC_CONF" ] || die "$SRC_CONF is missing or not readable; mount the directory that holds the rendered patroni.yml at /etc/patroni"

# The data directory comes from the config, so the two can never disagree.
DATA_DIR=$(/opt/patroni/bin/python -c '
import sys, yaml
with open(sys.argv[1]) as f:
    cfg = yaml.safe_load(f) or {}
print((cfg.get("postgresql") or {}).get("data_dir") or "")
' "$SRC_CONF") || die "cannot parse $SRC_CONF"
[ -n "$DATA_DIR" ] || DATA_DIR=${PGDATA:-}
[ -n "$DATA_DIR" ] || die "postgresql.data_dir is not set in $SRC_CONF"

if [ "$(id -u)" != 0 ]; then
    # Started with --user: nothing to chown, Patroni just runs as that user.
    [ -d "$DATA_DIR" ] || mkdir -p "$DATA_DIR" || die "cannot create $DATA_DIR"
    chmod 0700 "$DATA_DIR" || die "cannot chmod $DATA_DIR"
    mkdir -p /run/patroni 2>/dev/null || true
    install -m 0600 "$SRC_CONF" "$RUN_CONF" || die "cannot copy $SRC_CONF to $RUN_CONF"
    exec /opt/patroni/bin/patroni "$RUN_CONF"
fi

if command -v su-exec >/dev/null 2>&1; then
    DROP="su-exec postgres"
elif command -v gosu >/dev/null 2>&1; then
    DROP="gosu postgres"
else
    die "neither su-exec nor gosu found; this does not look like an official postgres image"
fi

mkdir -p "$DATA_DIR"
# Postgres refuses a data directory that is not owned by its user or has group/world access.
chown postgres:postgres "$DATA_DIR"
chmod 0700 "$DATA_DIR"
# Unix socket directory used by Patroni's local connections (use_unix_socket).
mkdir -p /var/run/postgresql
chown postgres:postgres /var/run/postgresql
chmod 2775 /var/run/postgresql

# The rendered config holds passwords and is normally root-owned 0600 on a read-only mount.
# Patroni runs as postgres, so hand it a private copy it owns.
mkdir -p /run/patroni
chown postgres:postgres /run/patroni
chmod 0700 /run/patroni
install -o postgres -g postgres -m 0600 "$SRC_CONF" "$RUN_CONF" || die "cannot copy $SRC_CONF to $RUN_CONF"

# exec: Patroni becomes the container's main process and receives SIGTERM from the engine.
# shellcheck disable=SC2086
exec $DROP /opt/patroni/bin/patroni "$RUN_CONF"
