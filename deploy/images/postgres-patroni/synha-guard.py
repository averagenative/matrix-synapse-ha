"""Start guard of the synha Patroni image.

The entrypoint runs this script, as the container's main process, right
before Patroni. It decides whether Patroni may start on this node, and then
replaces itself with Patroni (the command given after the configuration path
and the data directory).

Why it exists. Patroni 4.1.5 refuses to start on a replica when etcd holds no
cluster yet only if Postgres is already running as a replica at that moment
(ha.py, "Please first start Patroni on the node running as primary"). In this
image Postgres never runs before Patroni does, so that check never fires: a
replica's data directory started under Patroni with an empty etcd writes its
own system identifier into etcd, starts Postgres without an upstream, finds no
better member and promotes. Started on the standby of a manual-mode cluster
whose leader still serves, that is two primaries. The same happens when etcd
loses its data and a replica restarts before the primary has registered again,
and an empty data directory would initialise a fresh, empty database.

The rule enforced here:

* When etcd holds the cluster's initialize key with a valid system
  identifier, Patroni starts, provided this data directory is empty (Patroni
  clones it from the leader) or belongs to that same database. A data
  directory of another database waits with an explanation instead of letting
  Patroni exit and the engine restart it in a loop.
* When etcd holds no usable initialize key, Patroni starts only on the one
  node an operator designated with `synha auto bootstrap`. The designation is
  a key in etcd (/synha/<cluster>/bootstrap) that names the node, the mode and,
  for an adoption, the system identifier of the primary's data. It expires.
  A designated node that adopts must hold a primary's data directory (no
  standby.signal, recovery.signal or recovery.conf) with that system
  identifier; a designated node that creates a new database must have an
  empty data directory. Every other node waits.
* After etcd lost all its data, no data directory is a primary's any more
  (Patroni demotes a primary that loses etcd). An operator then compares the
  nodes (the guard logs each data directory's system identifier and latest
  checkpoint) and designates one with `synha auto bootstrap restore`: mode
  restore lets that node start from a standby's data directory, with the
  system identifier in the designation.
* While an unexpired restore designation names another node, this node's
  Patroni does not start, even once the initialize key exists, until
  Patroni's leader key names the designated node. The designated node's
  Patroni takes the initialize key first and the leader lock only after its
  crash recovery and start; a Patroni started here in between finds the
  cluster unlocked and may take the lock with data the operator did not
  choose. The wait also ends when the designation expires (logged, then the
  rule above applies) or when `synha auto bootstrap restore` designates this
  node instead.
* When etcd cannot be read with a linearizable read (no quorum, no
  connection), the script waits: Patroni could not do anything safe either.

Because the designation lives in etcd, losing etcd's data loses it too, so
after such a loss no node can create or adopt a cluster until an operator
designates one again.

Before it starts Patroni on an existing data directory, the script also removes
from postgresql.auto.conf the parameters Patroni manages through its own
configuration but that ALTER SYSTEM would silently override (see
MANAGED_AUTO_CONF). Manual mode sets synchronous_standby_names that way, and
under Patroni a leftover value names a standby that no longer exists, so every
commit would wait forever.

It also removes a postmaster.pid left by a Postgres that was killed (the
fence kills the container), when nothing in this container uses the data
directory (remove_stale_pid). Patroni's crash recovery in single-user mode
does not check whether the PID in that file is a postmaster: when the PID
now belongs to another process of the new container, the recovery fails
with "lock file postmaster.pid already exists". Postgres's Unix socket lock
files (.s.PGSQL.<port>.lock in unix_socket_directories, /var/run/postgresql by
default) name the postmaster's PID too and survive a kill and a start of the
same container: the guard removes them and their sockets under the same rule
(remove_stale_sockets), also when the data directory is empty.

It turns on unique timeline numbers (design D45, synha_timeline.py, next to
this file): before Patroni starts it removes timeline placeholders on top of
the history chain, and it adds postgresql.pre_promote (the reservation hook)
and postgresql.bin_name.postgres (the postgres wrapper, synha-postgres.py) to
the runtime copy of patroni.yml, when this image has both and the container's
environment does not set SYNHA_TIMELINE_RESERVATION=off
(enable_timeline_hook). The setting comes with the image, not with the
rendered patroni.yml, so a node runs the hook exactly when its image has it.

It turns on libpq keepalives (design D52, pg_service.conf next to this file
in the image): it sets PGSERVICEFILE and PGSERVICE in the environment it
starts Patroni with, so that every libpq connection of Patroni and its
children (pg_rewind, pg_basebackup, the walreceiver, Patroni's own) ends when
its peer has acknowledged nothing for 2 minutes, instead of waiting for the
kernel (about 15 minutes, or for good) when the peer is gone without a reset.
Patroni drops such parameters from the connection strings it builds, so its
configuration cannot carry them. Not when the image lacks the file, when the
container's environment sets SYNHA_LIBPQ_KEEPALIVES=off, or when it sets
PGSERVICE or PGSERVICEFILE itself (libpq_keepalives).

Only the standard library and PyYAML (a Patroni dependency) are used. Run it
with the Patroni virtualenv's interpreter and -I.
"""

import base64
import json
import os
import re
import signal
import ssl
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

import yaml

# synha_timeline.py lies next to this file, in the image and in the source tree;
# -I keeps this file's directory off sys.path. No __pycache__ is written next
# to it (the image's files stay as built).
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.dont_write_bytecode = True
import synha_timeline  # noqa: E402

PREFIX = "synha-guard: "

# Where the image installs the timeline hook and the postgres wrapper, and the
# interpreter that runs them.
SYNHA_LIB = "/usr/local/lib/synha"
PATRONI_PYTHON = "/opt/patroni/bin/python"
POLL_SECONDS = 5
REPEAT_SECONDS = 60
REQUEST_TIMEOUT = 5

# Parameters removed from postgresql.auto.conf before Patroni starts. Patroni
# passes its command-line options (max_connections, wal_level, ...) on the
# postmaster command line, which wins over postgresql.auto.conf, and it
# removes recovery parameters itself. These two it writes to postgresql.conf,
# which postgresql.auto.conf overrides.
MANAGED_AUTO_CONF = ("synchronous_standby_names", "max_slot_wal_keep_size")

# Patroni's own parameter pattern for postgresql.auto.conf lines
# (patroni/postgresql/config.py, PARAMETER_RE).
PARAMETER_RE = re.compile(r"([a-z_]+)\s*=\s*")

STANDBY_FILES = ("standby.signal", "recovery.signal", "recovery.conf")


def log(msg):
    sys.stderr.write(PREFIX + msg + "\n")
    sys.stderr.flush()


def die(msg):
    log(msg)
    sys.exit(1)


class DCSError(Exception):
    pass


def sysid_valid(sysid):
    # Patroni's Ha.sysid_valid.
    s = str(sysid)
    return len(s) >= 10 and s.isdigit()


def b64(s):
    return base64.b64encode(s.encode()).decode()


class Etcd:
    """Reads keys from etcd's v3 JSON gateway, as Patroni's etcd3 client
    would reach it: same hosts, protocol and certificates."""

    def __init__(self, conf):
        etcd = conf.get("etcd3")
        if not isinstance(etcd, dict):
            die("the configuration has no etcd3 section; this guard only supports etcd v3")
        hosts = etcd.get("hosts") or etcd.get("host")
        if isinstance(hosts, str):
            hosts = [h.strip() for h in hosts.split(",") if h.strip()]
        if not hosts:
            die("etcd3.hosts is empty; this guard needs the etcd hosts listed in the configuration")
        self.protocol = etcd.get("protocol") or "http"
        self.hosts = hosts
        self.ctx = None
        if self.protocol == "https":
            ctx = ssl.create_default_context(cafile=etcd.get("cacert"))
            if etcd.get("cert"):
                ctx.load_cert_chain(etcd["cert"], etcd.get("key"))
            self.ctx = ctx

    def read(self, keys):
        """Returns {key: value or None} from one linearizable transaction."""
        body = json.dumps({"success": [{"request_range": {"key": b64(k)}} for k in keys]}).encode()
        errors = []
        for host in self.hosts:
            url = "%s://%s/v3/kv/txn" % (self.protocol, host)
            req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"})
            try:
                with urllib.request.urlopen(req, timeout=REQUEST_TIMEOUT, context=self.ctx) as resp:
                    data = json.loads(resp.read().decode() or "{}")
            except urllib.error.HTTPError as e:
                try:
                    detail = e.read().decode(errors="replace")[:200]
                finally:
                    e.close()
                errors.append("%s: HTTP %d %s" % (host, e.code, detail.strip()))
                continue
            except Exception as e:  # connection refused, TLS, timeout, bad JSON
                errors.append("%s: %s" % (host, e))
                continue
            try:
                return parse_txn(data, keys)
            except ReplyError as e:
                errors.append("%s: unexpected reply (%s): %.200r" % (host, e, data))
        raise DCSError("; ".join(errors) or "no etcd host answered")


class ReplyError(Exception):
    pass


def parse_txn(data, keys):
    """Reads the values of keys from a txn reply of request_range operations.
    Anything not shaped like that reply raises ReplyError, which the caller
    treats like an unreachable host: the guard waits, it never guesses."""
    if not isinstance(data, dict):
        raise ReplyError("not a JSON object")
    responses = data.get("responses") or []
    if not isinstance(responses, list) or len(responses) != len(keys):
        raise ReplyError("%d responses for %d keys" % (len(responses) if isinstance(responses, list) else -1, len(keys)))
    out = {}
    for k, r in zip(keys, responses):
        if not isinstance(r, dict):
            raise ReplyError("a response is not an object")
        rr = r.get("response_range", {})
        if not isinstance(rr, dict):
            raise ReplyError("response_range is not an object")
        kvs = rr.get("kvs", [])
        if not isinstance(kvs, list) or (kvs and not isinstance(kvs[0], dict)):
            raise ReplyError("kvs is not a list of objects")
        if not kvs:
            out[k] = None
            continue
        raw = kvs[0].get("value") or ""
        if not isinstance(raw, str):
            raise ReplyError("a value is not a string")
        try:
            out[k] = base64.b64decode(raw, validate=True).decode("utf-8")
        except (ValueError, UnicodeDecodeError) as e:
            raise ReplyError("a value is not base64 UTF-8: %s" % e)
    return out


def data_dir_empty(data_dir):
    # Patroni's data_directory_empty: no pg_control and nothing but hidden
    # files or lost+found.
    if os.path.isfile(os.path.join(data_dir, "global", "pg_control")):
        return False
    if not os.path.exists(data_dir):
        return True
    return all(n.startswith(".") or n == "lost+found" for n in os.listdir(data_dir))


def read_sysid(data_dir):
    # system_identifier is the first field of ControlFileData (uint64, host
    # byte order) in every supported Postgres version.
    try:
        with open(os.path.join(data_dir, "global", "pg_control"), "rb") as f:
            raw = f.read(8)
    except OSError:
        return None
    if len(raw) != 8:
        return None
    return str(struct.unpack("=Q", raw)[0])


def standby_marker(data_dir):
    for f in STANDBY_FILES:
        if os.path.exists(os.path.join(data_dir, f)):
            return f
    return None


def parse_designation(raw):
    if raw is None:
        return None
    try:
        d = json.loads(raw)
    except ValueError:
        return {"invalid": raw}
    return d if isinstance(d, dict) else {"invalid": raw}


HOW_TO_DESIGNATE = (
    "If this node holds the primary's data of a cluster that moves from manual mode, run "
    "`synha auto bootstrap adopt` on this node. For a new cluster, run `synha auto bootstrap new` "
    "on the node that should create the database. Every other node waits here until that node "
    "has registered the cluster in etcd."
)


class Decision(tuple):
    """(start, message), and the designation mode the start rests on."""

    def __new__(cls, start, message, mode=""):
        d = super().__new__(cls, (start, message))
        d.mode = mode
        return d


def restore_wait(desig, leader, name, init):
    """While an unexpired restore designation names another node, (message,
    None) until Patroni's leader key names that node. Once the designation
    has expired without that, (None, note): the note says so and the usual
    rule applies. (None, None) otherwise."""
    if not desig or "invalid" in desig or desig.get("mode") != "restore":
        return None, None
    node = desig.get("node")
    if node == name or leader == node:
        return None, None
    held = "nobody holds the leader lock" if not leader else "the leader key names %s" % leader
    expires = desig.get("expires_unix")
    if not isinstance(expires, (int, float)) or expires <= time.time():
        when = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(expires)) if isinstance(expires, (int, float)) else "(no expiry)"
        return None, ("The restore designation of %s expired at %s and %s, not %s: %s never took the lock, or lost it "
                      "again. Patroni starts here under the usual rule." % (node, when, held, node, node))
    until = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(expires))
    return ("etcd holds cluster %s, and %s is designated to restore it (until %s), but %s. This node waits so that "
            "its Patroni cannot take the lock first with data the operator did not choose. The wait ends when %s holds "
            "the leader lock, when the designation expires, or when `synha auto bootstrap restore` designates this node"
            % (init, node, until, held, node)), None


def decide(etcd, keys, name, data_dir):
    """Returns (start, message): a tuple, or a Decision that also carries the
    designation mode. keys are the initialize key, the designation key and
    Patroni's leader key."""
    init_key, desig_key, leader_key = keys
    empty = data_dir_empty(data_dir)
    marker = None if empty else standby_marker(data_dir)
    sysid = None if empty else read_sysid(data_dir)
    try:
        values = etcd.read([init_key, desig_key, leader_key])
    except DCSError as e:
        return False, "cannot read the cluster state from etcd (%s); Patroni starts once etcd answers with quorum" % e
    init = values.get(init_key)
    desig = parse_designation(values.get(desig_key))
    leader = values.get(leader_key)

    if init is not None and sysid_valid(init):
        if sysid is not None and sysid != init:
            return False, ("this data directory belongs to the database with system identifier %s, but the cluster "
                           "in etcd is %s. It is not part of this cluster. Find out why before you touch it; to make "
                           "this node a replica of the cluster, move the data directory aside so that it is empty "
                           "and start the container again." % (sysid, init))
        wait, note = restore_wait(desig, leader, name, init)
        if wait:
            return False, wait
        note = (note + " ") if note else ""
        if empty:
            return True, note + "etcd holds cluster %s and this data directory is empty: Patroni clones it from the leader" % init
        if sysid is None:
            # Not a valid data directory; Patroni reports it and asks for a
            # reinitialisation, which only the operator can decide.
            return True, note + "etcd holds cluster %s; this data directory has no readable pg_control" % init
        return True, note + "etcd holds cluster %s, which this data directory belongs to" % init

    if init is None:
        state = "etcd has no cluster yet (no %s key)" % init_key
    else:
        state = "etcd's %s key holds %r, not a system identifier (another node may be creating the cluster)" % (init_key, init)

    if desig is None:
        return False, "%s, and no node is designated to create or adopt one. %s" % (state, HOW_TO_DESIGNATE)
    if "invalid" in desig:
        return False, "%s, and the designation in %s is unreadable (%r)" % (state, desig_key, desig["invalid"])
    node, mode = desig.get("node"), desig.get("mode")
    expires = desig.get("expires_unix")
    if not isinstance(expires, (int, float)) or expires <= time.time():
        return False, "%s, and the designation of %s (%s) has expired. %s" % (state, node, mode, HOW_TO_DESIGNATE)
    if node != name:
        verb = {"new": "create", "restore": "restore"}.get(mode, "adopt")
        return False, ("%s. %s is designated to %s it; this node (%s) waits until %s has registered the cluster"
                       % (state, node, verb, name, node))
    if mode == "new":
        if not empty:
            return False, ("%s. This node is designated to create a new database, but its data directory is not "
                           "empty (system identifier %s). Refusing: that data would be replaced or adopted by "
                           "accident. Designate with `synha auto bootstrap adopt` if this is the primary's data."
                           % (state, sysid))
        return True, "%s. This node is designated to create a new database: Patroni runs initdb" % state
    if mode == "restore":
        want = str(desig.get("sysid") or "")
        if empty:
            return False, "%s. This node is designated to restore the cluster from its data, but its data directory is empty" % state
        if sysid is None:
            return False, "%s. This node is designated to restore the cluster, but pg_control is unreadable" % state
        if not sysid_valid(want) or want != sysid:
            return False, ("%s. The designation is for the database with system identifier %s, but this data "
                           "directory has %s. Designate again on this node." % (state, want or "(none)", sysid))
        return True, "%s. This node is designated to restore the cluster from its data (system identifier %s)" % (state, sysid)
    if mode == "adopt":
        want = str(desig.get("sysid") or "")
        if empty:
            return False, "%s. This node is designated to adopt existing data, but its data directory is empty" % state
        if marker:
            return False, ("%s. This node is designated to adopt its data, but the data directory is a standby's "
                           "(%s exists). Only a primary's data directory may create the cluster: designate the node "
                           "whose Postgres is the primary." % (state, marker))
        if sysid is None:
            return False, "%s. This node is designated to adopt its data, but pg_control is unreadable" % state
        if not sysid_valid(want) or want != sysid:
            return False, ("%s. The designation is for the database with system identifier %s, but this data "
                           "directory has %s. Designate again on this node." % (state, want or "(none)", sysid))
        return Decision(True, "%s. This node is designated to adopt its primary data (system identifier %s)" % (state, sysid),
                        "adopt")
    return False, "%s, and the designation has an unknown mode %r" % (state, mode)


def control_summary(data_dir):
    """Returns pg_controldata's view of the data directory in one line, and
    how far its WAL goes (wal_summary), or "" when pg_control cannot be read.
    It helps an operator choose the node to restore from after etcd lost its
    data (docs/auto-runbooks.md, "Restore after losing etcd entirely")."""
    try:
        out = subprocess.run(["pg_controldata", "-D", data_dir], capture_output=True, text=True,
                             timeout=10, env=dict(os.environ, LC_ALL="C")).stdout
    except (OSError, subprocess.SubprocessError):
        return ""
    want = {
        "Database system identifier": "system identifier",
        "Database cluster state": "state",
        "Latest checkpoint location": "latest checkpoint",
        "Latest checkpoint's TimeLineID": "timeline",
        "Minimum recovery ending location": "minimum recovery end",
    }
    parts, values = [], {}
    for line in out.splitlines():
        key, _, value = line.partition(":")
        key, value = key.strip(), value.strip()
        values[key] = value
        if key in want and value:
            parts.append("%s %s" % (want[key], value))
    if not parts:
        return ""
    try:
        redo = parse_lsn(values.get("Latest checkpoint's REDO location", ""))
        tli = int(values.get("Latest checkpoint's TimeLineID", ""))
    except ValueError:
        parts.append("WAL unreadable: pg_controldata shows no REDO location or timeline")
    else:
        parts.append(wal_summary(data_dir, redo, tli))
    return ", ".join(parts)


SEGMENT_RE = re.compile(r"^([0-9A-F]{8})[0-9A-F]{16}$")
# pg_waldump -q prints only its error, which names the last record it read in
# full: "error in WAL record at <its start>: <why the next one is not valid>".
WALDUMP_LAST_RE = re.compile(r"error in WAL record at ([0-9A-Fa-f]+/[0-9A-Fa-f]+)")
WALDUMP_RECORD_RE = re.compile(r"\blsn: ([0-9A-Fa-f]+/[0-9A-Fa-f]+),")


def parse_lsn(s):
    hi, sep, lo = s.strip().partition("/")
    if not sep:
        raise ValueError("not a WAL location: %r" % s)
    return int(hi, 16) << 32 | int(lo, 16)


def format_lsn(v):
    return "%X/%X" % (v >> 32, v & 0xFFFFFFFF)


def read_history(wal_dir, tli):
    """The timeline tli branched from and where, from its history file:
    (parent, location), or None when there is no such file."""
    try:
        with open(os.path.join(wal_dir, "%08X.history" % tli)) as f:
            lines = [l.split() for l in f if l.strip() and not l.startswith("#")]
    except OSError:
        return None
    if not lines or len(lines[-1]) < 2:
        return None
    try:
        return int(lines[-1][0]), parse_lsn(lines[-1][1])
    except ValueError:
        return None


def wal_summary(data_dir, redo, checkpoint_tli, timeout=300):
    """How far this data directory's WAL goes, read from the WAL itself:
    pg_waldump from the latest checkpoint's REDO location to the first record
    that is not valid, on the newest timeline that has WAL here. pg_control
    lags behind both: its timeline changes only at the first checkpoint after
    a promotion, and its locations at checkpoints and restartpoints.

    Returns "WAL timeline T[ (from timeline P at X/Y)], last WAL record X/Y",
    the start of the last valid record, or "WAL unreadable: why"."""
    wal_dir = os.path.join(data_dir, "pg_wal")
    try:
        names = os.listdir(wal_dir)
    except OSError as e:
        return "WAL unreadable: %s" % e
    tlis = {int(m.group(1), 16) for m in map(SEGMENT_RE.match, names) if m}
    if not tlis:
        return "WAL unreadable: no WAL segment in %s" % wal_dir
    tli = max(tlis | {checkpoint_tli})
    start, fork = redo, read_history(wal_dir, tli)
    if tli > checkpoint_tli:
        # The checkpoint is on an older timeline: the newest one begins at
        # its switch point, in its history file.
        if fork is None:
            return "WAL unreadable: timeline %d has WAL here but no readable history file" % tli
        start = max(redo, fork[1])
    timeline = "WAL timeline %d" % tli
    if fork is not None:
        timeline += " (from timeline %d at %s)" % (fork[0], format_lsn(fork[1]))
    cmd = ["pg_waldump", "-p", wal_dir, "-t", str(tli), "-s", format_lsn(start)]
    env = dict(os.environ, LC_ALL="C")
    try:
        r = subprocess.run(cmd[:1] + ["-q"] + cmd[1:], capture_output=True, text=True, timeout=timeout, env=env)
    except (OSError, subprocess.SubprocessError) as e:
        return "WAL unreadable: pg_waldump: %s" % e
    m = WALDUMP_LAST_RE.search(r.stderr)
    if m and parse_lsn(m.group(1)) != 0:
        return "%s, last WAL record %s" % (timeline, format_lsn(parse_lsn(m.group(1))))
    # Without that line (the WAL ends where a segment file ends, say, and the
    # next file is missing), the last record pg_waldump prints is the last
    # valid one.
    last, err = None, r.stderr.strip()
    try:
        with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env) as p:
            timer = threading.Timer(timeout, p.kill)
            timer.start()
            try:
                for line in p.stdout:
                    m = WALDUMP_RECORD_RE.search(line)
                    if m:
                        last = m.group(1)
                err = p.stderr.read().strip() or err
            finally:
                timer.cancel()
    except OSError as e:
        err = str(e)
    if last is not None and parse_lsn(last) != 0:
        return "%s, last WAL record %s" % (timeline, format_lsn(parse_lsn(last)))
    return "WAL unreadable: pg_waldump from %s on timeline %d: %s" % (
        format_lsn(start), tli, (err.splitlines() or ["no record"])[-1][:300])


# Patroni's cache of its dynamic configuration (config.py, __CACHE_FILENAME).
DYNAMIC_CACHE = "patroni.dynamic.json"


def set_aside_dynamic_cache(data_dir):
    """Moves Patroni's cached dynamic configuration out of the way before an
    adoption. At start Patroni loads patroni.dynamic.json from the data
    directory, and when etcd holds no configuration a loaded cache wins over
    bootstrap.dcs (__main__.py, load_dynamic_configuration) and is then
    written into etcd. A data directory that ran under Patroni before (a
    migration that was rolled back and is tried again, or a cluster that is
    started over with its data) would bring back the old settings instead of
    the ones `synha auto bootstrap adopt` just rendered. The file is renamed,
    not deleted. Restore mode keeps it on purpose: there the cache holds the
    lost cluster's settings, which are the right ones."""
    path = os.path.join(data_dir, DYNAMIC_CACHE)
    if not os.path.exists(path):
        return
    target = "%s.synha-set-aside-%d" % (path, int(time.time()))
    os.replace(path, target)
    dfd = os.open(data_dir, os.O_RDONLY)
    try:
        os.fsync(dfd)
    finally:
        os.close(dfd)
    log("moved %s aside to %s: adoption uses the configuration synha rendered, not one cached by an earlier "
        "Patroni" % (DYNAMIC_CACHE, os.path.basename(target)))


def strip_auto_conf(data_dir):
    """Removes MANAGED_AUTO_CONF lines from postgresql.auto.conf, keeping its
    owner and mode. Postgres is not running: this runs before Patroni."""
    path = os.path.join(data_dir, "postgresql.auto.conf")
    try:
        with open(path) as f:
            lines = f.readlines()
        st = os.stat(path)
    except FileNotFoundError:
        return
    keep, removed = [], []
    for raw in lines:
        m = PARAMETER_RE.match(raw.strip())
        if m and m.group(1).lower() in MANAGED_AUTO_CONF:
            removed.append(raw.strip())
        else:
            keep.append(raw)
    if not removed:
        return
    fd, tmp = tempfile.mkstemp(prefix=".postgresql.auto.conf.", dir=data_dir)
    try:
        with os.fdopen(fd, "w") as f:
            f.writelines(keep)
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp, st.st_mode & 0o7777)
        if os.geteuid() == 0:
            os.chown(tmp, st.st_uid, st.st_gid)
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    dfd = os.open(data_dir, os.O_RDONLY)
    try:
        os.fsync(dfd)
    finally:
        os.close(dfd)
    for r in removed:
        log("removed from postgresql.auto.conf, Patroni manages it: %s" % r)


def postgres_users(data_dir, proc="/proc", self_pid=None):
    """Processes of this PID namespace that may use data_dir: any Postgres
    program (by its name), any process whose command line names data_dir
    after -D or --pgdata, and any process whose working directory is in
    data_dir (Postgres changes into its data directory). Returns a list of
    "PID (description)". Conservative: a process whose details cannot be read
    is listed if its name is that of a Postgres program."""
    self_pid = os.getpid() if self_pid is None else self_pid
    real = os.path.realpath(data_dir)
    names = {"postgres", "postmaster", "pg_ctl", "pg_rewind", "pg_basebackup", "pg_resetwal", "initdb", "pg_upgrade"}
    found = []
    try:
        pids = [int(e) for e in os.listdir(proc) if e.isdigit()]
    except OSError as e:
        return ["(cannot list %s: %s)" % (proc, e)]
    for pid in sorted(pids):
        if pid == self_pid:
            continue
        base = os.path.join(proc, str(pid))
        try:
            with open(os.path.join(base, "comm")) as f:
                comm = f.read().strip()
        except OSError:
            continue  # gone
        try:
            with open(os.path.join(base, "cmdline"), "rb") as f:
                argv = [a.decode(errors="replace") for a in f.read().split(b"\0") if a]
        except OSError:
            argv = []
        try:
            cwd = os.path.realpath(os.readlink(os.path.join(base, "cwd")))
        except OSError:
            cwd = ""
        names_dir = any(
            (a in ("-D", "--pgdata") and i + 1 < len(argv) and os.path.realpath(argv[i + 1]) == real)
            or (a.startswith("--pgdata=") and os.path.realpath(a[len("--pgdata="):]) == real)
            or (a.startswith("-D") and len(a) > 2 and os.path.realpath(a[2:]) == real)
            for i, a in enumerate(argv))
        in_dir = cwd != "" and (cwd == real or cwd.startswith(real + os.sep))
        if comm in names or names_dir or in_dir:
            found.append("%d (%s)" % (pid, (" ".join(argv) or comm)[:120]))
    return found


def describe_pid(pid, proc="/proc"):
    """What PID is now, in a few words."""
    base = os.path.join(proc, str(pid))
    try:
        with open(os.path.join(base, "cmdline"), "rb") as f:
            argv = [a.decode(errors="replace") for a in f.read().split(b"\0") if a]
    except OSError:
        return "no process has that PID now"
    try:
        with open(os.path.join(base, "comm")) as f:
            comm = f.read().strip()
    except OSError:
        comm = "?"
    return "it is now %s: %s" % (comm, (" ".join(argv) or "(no command line)")[:120])


def remove_stale_pid(data_dir, proc="/proc", main_process=None):
    """Removes data_dir/postmaster.pid left by a Postgres that did not shut
    down, before Patroni starts. Only when this script is the container's
    main process (PID 1): then this PID namespace began with this container
    instance, nothing of an earlier instance (its postmaster included)
    survives, and the guard runs once per instance, before Patroni, which is
    the only thing here that starts Postgres. Even then, only when no process
    of this namespace may use the data directory (postgres_users): an
    operator's exec, say. Under an init process (`--init`) or run by hand, it
    leaves the file to Patroni. Logs the PID the file named and what that PID
    is now. Returns whether it removed the file."""
    path = os.path.join(data_dir, "postmaster.pid")
    try:
        with open(path) as f:
            lines = f.read().splitlines()
    except FileNotFoundError:
        return False
    except OSError as e:
        log("cannot read %s (%s); it is left to Patroni" % (path, e))
        return False
    pid = lines[0].strip() if lines else ""
    started = lines[2].strip() if len(lines) > 2 else ""
    if started.isdigit():
        started = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(int(started)))
    named = "PID %s, started %s" % (pid or "(none)", started or "(unknown)")
    now = describe_pid(int(pid), proc) if pid.isdigit() else "not a PID"
    main_process = (os.getpid() == 1) if main_process is None else main_process
    if not main_process:
        log("a postmaster.pid is left from a Postgres that did not shut down (%s; %s). This script is not the container's "
            "main process, so another Postgres of this container instance may live: the file is left to Patroni" % (named, now))
        return False
    users = postgres_users(data_dir, proc)
    if users:
        log("a postmaster.pid is left from a Postgres that did not shut down (%s; %s), but processes that may use the data "
            "directory run: %s. The file is left in place" % (named, now, "; ".join(users)))
        return False
    os.unlink(path)
    dfd = os.open(data_dir, os.O_RDONLY)
    try:
        os.fsync(dfd)
    finally:
        os.close(dfd)
    log("removed a stale postmaster.pid (%s; %s): this container instance runs no Postgres yet and no process uses the "
        "data directory. Left in place, a reused PID makes Patroni's crash recovery fail with \"lock file postmaster.pid "
        "already exists\"" % (named, now))
    return True


# DEFAULT_SOCKET_DIR is where the image's Postgres puts its Unix sockets when
# unix_socket_directories is not set (the official images' build default).
DEFAULT_SOCKET_DIR = "/var/run/postgresql"

# A Unix socket of Postgres, or its lock file: .s.PGSQL.<port>[.lock].
SOCKET_FILE = re.compile(r"^\.s\.PGSQL\.[0-9]+(\.lock)?$")


def socket_dirs(conf):
    """The directories of Postgres's Unix sockets: unix_socket_directories
    from Patroni's postgresql.parameters (a comma-separated list, entries
    possibly quoted; an abstract socket, "@...", has no file), else the
    image's default."""
    params = ((conf or {}).get("postgresql") or {}).get("parameters") or {}
    raw = params.get("unix_socket_directories")
    if raw is None:
        return [DEFAULT_SOCKET_DIR]
    dirs = []
    for d in str(raw).split(","):
        d = d.strip().strip('"').strip()
        if d and not d.startswith("@"):
            dirs.append(d)
    return dirs


def lock_file_owner(path, proc):
    """The PID a Postgres lock file names, when it started, and what that PID
    is now, in words; None when the file cannot be read."""
    try:
        with open(path) as f:
            lines = f.read().splitlines()
    except OSError:
        return None
    pid = lines[0].strip() if lines else ""
    started = lines[2].strip() if len(lines) > 2 else ""
    if started.isdigit():
        started = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(int(started)))
    now = describe_pid(int(pid), proc) if pid.isdigit() else "not a PID"
    return "PID %s, started %s; %s" % (pid or "(none)", started or "(unknown)", now)


def remove_stale_sockets(dirs, data_dir, proc="/proc", main_process=None):
    """Removes the Unix sockets of a Postgres that did not shut down, and
    their lock files (.s.PGSQL.<port>.lock), before Patroni starts: under the
    same rule as remove_stale_pid, since a lock file names its postmaster's
    PID like postmaster.pid, and survives a kill and a start of the same
    container like it (auto7: Postgres refused to start, "lock file
    .s.PGSQL.5432.lock already exists", because a process of the new container
    instance had that PID). Only as the container's main process, and only
    when no process of this namespace may use the data directory. Logs each
    lock file's PID and what that PID is now. Returns the paths it removed."""
    found = []
    for d in dirs:
        try:
            names = sorted(n for n in os.listdir(d) if SOCKET_FILE.match(n))
        except OSError:
            continue
        found += [os.path.join(d, n) for n in names]
    if not found:
        return []
    locks = {p: lock_file_owner(p, proc) for p in found if p.endswith(".lock")}
    what = "; ".join("%s (%s)" % (p, o or "unreadable") for p, o in locks.items()) or ", ".join(found)
    main_process = (os.getpid() == 1) if main_process is None else main_process
    if not main_process:
        log("Unix sockets or their lock files are left from a Postgres that did not shut down (%s). This script is not the "
            "container's main process, so another Postgres of this container instance may live: they are left in place" % what)
        return []
    users = postgres_users(data_dir, proc)
    if users:
        log("Unix sockets or their lock files are left from a Postgres that did not shut down (%s), but processes that may "
            "use the data directory run: %s. They are left in place" % (what, "; ".join(users)))
        return []
    removed = []
    for p in found:
        try:
            os.unlink(p)
            removed.append(p)
        except FileNotFoundError:
            pass
        except OSError as e:
            log("cannot remove %s (%s); Postgres may refuse to start" % (p, e))
    for d in sorted({os.path.dirname(p) for p in removed}):
        try:
            dfd = os.open(d, os.O_RDONLY)
            try:
                os.fsync(dfd)
            finally:
                os.close(dfd)
        except OSError:
            pass
    for p in removed:
        if p in locks:
            log("removed a stale socket lock file %s (%s): this container instance runs no Postgres yet and no process uses "
                "the data directory. Left in place, a reused PID makes Postgres refuse to start with \"lock file %s already "
                "exists\"" % (p, locks[p] or "unreadable", os.path.basename(p)))
        else:
            log("removed a stale Unix socket %s" % p)
    return removed


def remove_timeline_placeholders(data_dir):
    """Removes timeline placeholders on top of the history chain
    (synha_timeline.cleanup). Errors are logged; Patroni starts anyway, and
    the postgres wrapper tries again before every start."""
    try:
        removed = synha_timeline.cleanup(data_dir)
    except Exception as e:
        log("timeline placeholder cleanup failed (%s: %s)" % (type(e).__name__, e))
        return
    if removed:
        log("removed timeline placeholders on top of the history chain: " + ", ".join(str(n) for n in removed))


def timeline_hook_settings(conf_path, lib=SYNHA_LIB, python=PATRONI_PYTHON):
    """(pre_promote, bin_name.postgres) for this image, or None when it lacks
    the hook, the wrapper or the interpreter."""
    module = os.path.join(lib, "synha_timeline.py")
    wrapper = os.path.join(lib, "postgres")
    if not (os.path.isfile(module) and os.access(wrapper, os.X_OK) and os.access(python, os.X_OK)):
        return None
    import shlex
    hook = " ".join(shlex.quote(a) for a in (python, "-I", module, "pre-promote", conf_path))
    return hook, wrapper


def enable_timeline_hook(conf_path, conf, settings, environ):
    """Adds the timeline hook and the postgres wrapper to the runtime
    patroni.yml at conf_path (conf is its parsed content) and returns what to
    log, or None. Settings that name something else are left alone, and then
    neither is added: the hook without the wrapper leaves placeholders that
    nothing removes before a start."""
    if environ.get("SYNHA_TIMELINE_RESERVATION", "") == "off":
        return ("unique timeline numbers are off (SYNHA_TIMELINE_RESERVATION=off): this node's promotions "
                "reserve no number")
    if settings is None:
        return None
    hook, wrapper = settings
    pg = conf.get("postgresql")
    if not isinstance(pg, dict):
        return "patroni.yml has no postgresql section; unique timeline numbers stay off"
    bin_name = pg.get("bin_name")
    if bin_name is not None and not isinstance(bin_name, dict):
        return "postgresql.bin_name in patroni.yml is not a mapping; unique timeline numbers stay off"
    have_hook, have_wrapper = pg.get("pre_promote"), (bin_name or {}).get("postgres")
    if have_hook == hook and have_wrapper == wrapper:
        return None
    if have_hook not in (None, hook) or have_wrapper not in (None, wrapper):
        return ("patroni.yml sets postgresql.pre_promote (%r) or postgresql.bin_name.postgres (%r) to something "
                "else; unique timeline numbers stay off" % (have_hook, have_wrapper))
    pg["pre_promote"] = hook
    pg["bin_name"] = dict(bin_name or {}, postgres=wrapper)
    text = yaml.safe_dump(conf, default_flow_style=False, sort_keys=False)
    # In place: the file keeps its owner (postgres) and mode (0600).
    with open(conf_path, "w") as f:
        f.write(text)
    return "unique timeline numbers on: Patroni runs %s before a promotion and starts postgres through %s" % (
        hook, wrapper)


LIBPQ_SERVICE_FILE = "pg_service.conf"
LIBPQ_SERVICE = "synha"


def libpq_keepalives(environ, lib=SYNHA_LIB):
    """(variables to add to Patroni's environment, what to log or None) for
    the image's libpq service file (design D52). With PGSERVICEFILE and
    PGSERVICE set, libpq gives every connection the file's settings that the
    connection does not set itself; Patroni passes its environment on to
    pg_rewind, pg_basebackup and Postgres. Nothing is added when the image
    lacks the file, when SYNHA_LIBPQ_KEEPALIVES=off, or when the environment
    names a service or service file already: that one is the operator's, and
    libpq reads only one."""
    if environ.get("SYNHA_LIBPQ_KEEPALIVES", "") == "off":
        return {}, ("libpq keepalives are off (SYNHA_LIBPQ_KEEPALIVES=off): a pg_rewind, base backup or "
                    "walreceiver whose peer is gone without a reset waits until the kernel gives up")
    path = os.path.join(lib, LIBPQ_SERVICE_FILE)
    if not os.path.isfile(path):
        return {}, None
    if "PGSERVICE" in environ or "PGSERVICEFILE" in environ:
        return {}, ("the container's environment sets PGSERVICE or PGSERVICEFILE, so synha's libpq keepalives (%s) "
                    "stay off" % path)
    return {"PGSERVICEFILE": path, "PGSERVICE": LIBPQ_SERVICE}, (
        "libpq keepalives on: Patroni's connections, pg_rewind, base backups and the walreceiver take the "
        "keepalives and tcp_user_timeout of service %s in %s" % (LIBPQ_SERVICE, path))


def main(argv):
    if len(argv) < 4:
        die("usage: synha-guard.py PATRONI_YML DATA_DIR COMMAND [ARG...]")
    conf_path, data_dir, command = argv[1], argv[2], argv[3:]

    # As PID 1 a process ignores signals it has no handler for: without this,
    # stopping the container while it waits would take the whole stop timeout.
    # The handler may run in the middle of log()'s write to stderr, so it
    # writes to the descriptor itself (the buffered stream refuses a
    # reentrant write) and ends the process at once.
    def stop(signum, _frame):
        try:
            os.write(2, (PREFIX + "stopped by signal %d before Patroni started\n" % signum).encode())
        except OSError:
            pass
        os._exit(0)

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    try:
        with open(conf_path) as f:
            conf = yaml.safe_load(f) or {}
    except Exception as e:
        die("cannot read %s: %s" % (conf_path, e))
    scope, name = conf.get("scope"), conf.get("name")
    if not scope or not name:
        die("%s must set scope and name" % conf_path)
    namespace = conf.get("namespace") or "service"
    # Patroni's AbstractDCS._base_path.
    base = re.sub("/+", "/", "/".join(["", namespace, scope]))
    keys = (base + "/initialize", "/synha/" + scope + "/bootstrap", base + "/leader")
    etcd = Etcd(conf)

    last, last_at = None, 0.0
    summary = None
    while True:
        d = decide(etcd, keys, name, data_dir)
        start, msg = d
        if start:
            log("starting Patroni: " + msg)
            if getattr(d, "mode", "") == "adopt":
                set_aside_dynamic_cache(data_dir)
            break
        now = time.monotonic()
        if msg != last or now - last_at >= REPEAT_SECONDS:
            log("Patroni not started: " + msg)
            if not data_dir_empty(data_dir):
                # Read once: nothing writes the data directory while the
                # guard waits, and reading the WAL takes a while.
                if summary is None:
                    summary = control_summary(data_dir)
                if summary:
                    log("this data directory: " + summary)
            last, last_at = msg, now
        time.sleep(POLL_SECONDS)

    if not data_dir_empty(data_dir):
        strip_auto_conf(data_dir)
        remove_stale_pid(data_dir)
        remove_timeline_placeholders(data_dir)
    # Also with an empty data directory: the socket directory is the
    # container's own and outlives a data volume that was emptied.
    remove_stale_sockets(socket_dirs(conf), data_dir)
    msg = enable_timeline_hook(conf_path, conf, timeline_hook_settings(conf_path), os.environ)
    if msg:
        log(msg)
    # SYNHA_LIB is read here, not bound at definition, so tests can point it
    # elsewhere.
    env, msg = libpq_keepalives(os.environ, SYNHA_LIB)
    if msg:
        log(msg)
    os.environ.update(env)
    try:
        os.execvp(command[0], command)
    except OSError as e:
        die("cannot run %s: %s" % (command[0], e))


if __name__ == "__main__":
    main(sys.argv)
