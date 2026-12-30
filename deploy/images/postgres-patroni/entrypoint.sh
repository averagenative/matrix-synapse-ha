#!/bin/sh
# Entrypoint for the synha Patroni image.
#
# It deliberately does not call the official image's docker-entrypoint.sh: Patroni decides
# whether to initialise a new database, clone a replica or start an existing data directory.
#
# Patroni does not start directly: the start guard (synha-guard.py, installed as $GUARD) runs
# first, as the container's main process, and replaces itself with Patroni only when etcd holds
# this node's cluster, or when an operator designated this node with `synha auto bootstrap` to
# create or adopt it. Until then it waits and says why. See the comment at the top of the guard.
set -eu

SRC_CONF=/etc/patroni/patroni.yml
RUN_CONF=/run/patroni/patroni.yml
# TLS files for Patroni's etcd client: the mounted originals are root-owned, so they are copied to
# a directory the postgres user owns. patroni.yml names the copies.
SRC_TLS=/etc/patroni/tls
RUN_TLS=/run/patroni/tls
PY=/opt/patroni/bin/python
GUARD=/usr/local/lib/synha/guard.py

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

# The TLS files patroni.yml names under $RUN_TLS, one per line. Fail when the mounted directory
# does not hold them, instead of letting Patroni fail later with a certificate error.
NAMED_TLS=$(/opt/patroni/bin/python -c '
import sys, yaml
with open(sys.argv[1]) as f:
    cfg = yaml.safe_load(f) or {}
etcd = cfg.get("etcd3") or cfg.get("etcd") or {}
for k in ("cacert", "cert", "key"):
    v = etcd.get(k)
    if v and v.startswith(sys.argv[2] + "/"):
        print(v[len(sys.argv[2]) + 1:])
' "$SRC_CONF" "$RUN_TLS") || die "cannot parse $SRC_CONF"
for f in $NAMED_TLS; do
    [ -r "$SRC_TLS/$f" ] || die "$SRC_CONF names $RUN_TLS/$f, but $SRC_TLS/$f is missing or not readable; mount the directory that holds patroni.yml and its tls/ directory at /etc/patroni"
done

# copy_tls OWNER_ARGS...: copy $SRC_TLS/* to $RUN_TLS. Keys get mode 0600, certificates 0644.
copy_tls() {
    [ -d "$SRC_TLS" ] || return 0
    install -d -m 0755 "$@" "$RUN_TLS" || die "cannot create $RUN_TLS"
    for src in "$SRC_TLS"/*; do
        [ -f "$src" ] || continue
        name=$(basename "$src")
        case "$name" in
        *.key) mode=0600 ;;
        *) mode=0644 ;;
        esac
        install -m "$mode" "$@" "$src" "$RUN_TLS/$name" || die "cannot copy $src to $RUN_TLS/$name"
    done
}

if [ "$(id -u)" != 0 ]; then
    # Started with --user: nothing to chown, Patroni just runs as that user.
    [ -d "$DATA_DIR" ] || mkdir -p "$DATA_DIR" || die "cannot create $DATA_DIR"
    chmod 0700 "$DATA_DIR" || die "cannot chmod $DATA_DIR"
    mkdir -p /run/patroni 2>/dev/null || true
    install -m 0600 "$SRC_CONF" "$RUN_CONF" || die "cannot copy $SRC_CONF to $RUN_CONF"
    copy_tls
    exec "$PY" -I "$GUARD" "$RUN_CONF" "$DATA_DIR" /opt/patroni/bin/patroni "$RUN_CONF"
fi

# DROP is the command prefix that runs Patroni as postgres. It is used unquoted, so it splits into
# words; each tool execs the next, so Patroni keeps the guard's process. su-exec and gosu set HOME
# to the user's home directory, setpriv does not: without it libpq and Patroni would look in /root,
# which postgres cannot read.
if command -v su-exec >/dev/null 2>&1; then
    DROP="su-exec postgres"
elif command -v setpriv >/dev/null 2>&1; then
    PG_HOME=$(getent passwd postgres | cut -d: -f6)
    [ -n "$PG_HOME" ] || die "cannot find the home directory of the postgres user"
    DROP="setpriv --reuid=postgres --regid=postgres --init-groups env HOME=$PG_HOME"
elif command -v gosu >/dev/null 2>&1; then
    DROP="gosu postgres"
else
    die "none of su-exec, setpriv or gosu found; cannot run Patroni as postgres"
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
copy_tls -o postgres -g postgres

# exec: the guard becomes the container's main process, and then Patroni does (the guard execs
# it), so SIGTERM from the engine reaches whichever runs. The guard runs as root so it can read
# the data directory and keep the owner of postgresql.auto.conf when it edits it.
# shellcheck disable=SC2086
exec "$PY" -I "$GUARD" "$RUN_CONF" "$DATA_DIR" $DROP /opt/patroni/bin/patroni "$RUN_CONF"
