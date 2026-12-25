"""Unique timeline numbers at promotion (synha design D45), and no promotion
below another node's newer timeline (D49).

Postgres gives a promoted standby the timeline one above the newest history
file of the consecutive chain above its own timeline (xlog.c, StartupXLOG:
newTLI = findNewestTimeLine(recoveryTargetTLI) + 1), and it looks only at the
files in its own pg_wal. Two nodes that never saw each other's promotion take
the same number; Patroni then starts the old leader as a replica of the new one
without pg_rewind, on diverged data.

This module is the logic three callers share, and the hook itself:

- pre-promote, run by Patroni as postgresql.pre_promote after it took the
  leader lock and before pg_ctl promote: reserves the number in etcd under
  /synha/<scope>/timeline, the highest number a promotion took, in one
  transaction that also checks that Patroni's leader key names this node. For
  every number below the reserved one that this node has no history file for,
  it writes a placeholder, so that Postgres skips them and takes the reserved
  number. It refuses the promotion while this node's record
  (/synha/<scope>/nodes/<name>, read in the same transaction) shows a timeline
  hold: the agent stopped this node after Patroni made it a replica on the very
  timeline it had led on, and only `synha rejoin` (or `synha promote --yes`)
  may end that; while a rejoin runs, the old database runs for a moment.
  It also refuses the promotion when the reserved number is above this node's
  own timeline and another node's promotion (or an agent's raise) reserved it
  (design D49): the other node may have accepted writes on that timeline that
  this node never received, and promoting this node would discard them. This
  node's timeline is the one its running Postgres replays on, read with
  IDENTIFY_SYSTEM over a local replication connection, as Patroni's own
  check_timeline does; when it cannot be read, the hook refuses. A one-shot
  acceptance in this node's record ("promote_accepted", written by
  `synha promote --yes`) lets one promotion over exactly that reservation
  through.
- cleanup, run by the start guard at container start and by the postgres
  wrapper that Patroni starts every postmaster through: removes placeholders
  on top of the consecutive chain. A standby that starts with one there takes
  it as its recovery target and waits for WAL forever.

A placeholder is a history file whose whole content is one comment line
(placeholder_content). Postgres parses it like a missing file, a timeline
without parents, so a running standby never follows it (xlogrecovery.c,
rescanLatestTimeLine: "new timeline N is not a child of database system
timeline R"). Below the top of the chain it stays for good: a replica that
starts streaming below the gap fetches the history file of every number up to
its primary's (walreceiver.c, WalRcvFetchTimeLineHistoryFiles), and the
primary's walsender fails when one is missing.

The functions without I/O (chain, next_timeline, plan_reservation,
plan_cleanup, is_placeholder, control_timeline, server_data_dir,
record_acceptance, acceptance_matches, local_replication_kwargs,
hook_budget) are the shared logic; timeline_test.py tests them table by
table.
"""

import os
import re
import sys

PREFIX = "synha-timeline: "

# The etcd key every promotion reserves its number under; its value is JSON
# {"timeline": N, "node": ..., "nonce": ..., "at": unix seconds}.
COUNTER_KEY = "/synha/%s/timeline"

# The agent's node record (agent.NodeRecord); "timeline_hold" set means the
# node is held for a timeline collision (design D45), and "promote_accepted"
# (auto.PromoteAcceptance: {"timeline": N, "node": ..., "counter_revision":
# ..., "at": ..., "until": unix seconds}) is the operator's one-shot
# acceptance of a promotion over that one reservation of N (design D49).
NODE_RECORD_KEY = "/synha/%s/nodes/%s"

HISTORY_RE = re.compile(r"^([0-9A-F]{8})\.history$")

# How the hook spends its time (design D51). Patroni 4.1.5 puts no bound on a
# pre_promote script and renews the leader lock while it runs (ha.py,
# handle_long_action_in_progress), so the budget is not drawn from the lock's
# life. It is ttl - loop_wait from patroni.yml's bootstrap.dcs (hook_budget),
# at most MAX_HOOK_BUDGET and at least MIN_HOOK_BUDGET: the hook ends while the
# lock Patroni took or renewed just before it, even if never renewed since,
# has a loop_wait left for Patroni to act on the hook's exit. A connection to
# one member gets CONNECT_TIMEOUT for TCP and TLS, a request on it
# REQUEST_TIMEOUT for its answer, and a read asks the next member as well when
# none has answered within HEDGE_DELAY.
MAX_HOOK_BUDGET = 20.0
MIN_HOOK_BUDGET = 8.0
CONNECT_TIMEOUT = 3.0
REQUEST_TIMEOUT = 5.0
HEDGE_DELAY = 1.0
ATTEMPTS = 5
# The IDENTIFY_SYSTEM read of this node's own Postgres (D49), a local
# connection.
LOCAL_TIMEOUT = 3.0


def log(msg, prefix=PREFIX):
    sys.stderr.write(prefix + msg + "\n")
    sys.stderr.flush()


# ---------------------------------------------------------------------------
# Shared logic, no I/O.


def placeholder_content(tli):
    """The exact bytes of the placeholder for timeline tli: one comment line.
    Cleanup removes a file only when its content is exactly this."""
    return ("# synha: timeline %d was taken by a promotion this node did not see. This placeholder "
            "makes Postgres skip the number (synha design D45). Do not edit or remove it.\n" % tli).encode("ascii")


def is_placeholder(tli, content):
    return content == placeholder_content(tli)


def parse_controldata(out):
    """pg_controldata's output (LC_ALL=C) as {label: value}."""
    fields = {}
    for line in out.splitlines():
        label, sep, value = line.partition(":")
        if sep:
            fields[label.strip()] = value.strip()
    return fields


def control_timeline(fields):
    """The timeline a standby starts its search for newer ones from
    (xlogrecovery.c, InitWalRecovery): the higher of the latest checkpoint's
    timeline and the minimum recovery point's. ValueError when pg_controldata
    showed no checkpoint timeline."""
    tli = int(fields["Latest checkpoint's TimeLineID"]) if "Latest checkpoint's TimeLineID" in fields else 0
    if tli < 1:
        raise ValueError("pg_controldata shows no latest checkpoint timeline")
    try:
        min_tli = int(fields.get("Min recovery ending loc's timeline", "0"))
    except ValueError:
        min_tli = 0
    return max(tli, min_tli)


def chain(base, present):
    """The numbers above base that have a history file, consecutively: what
    findNewestTimeLine(base) walks through."""
    out = []
    n = base + 1
    while n in present:
        out.append(n)
        n += 1
    return out


def next_timeline(base, present):
    """The timeline Postgres takes when it is promoted now:
    findNewestTimeLine(base) + 1."""
    return base + len(chain(base, present)) + 1


def plan_reservation(base, present, counter):
    """(t, add): the number to reserve and the numbers to write placeholders
    for, so that Postgres, with the files present plus the placeholders, takes
    t. t is above the counter (the highest number reserved before) and above
    every number this node knows on its chain; a file above a gap that the
    placeholders would join to the chain is skipped too."""
    first = next_timeline(base, present)
    t = max(first, counter + 1)
    while t in present:
        t += 1
    return t, [n for n in range(first, t) if n not in present]


def plan_cleanup(base, present, placeholders):
    """The placeholders to remove before Postgres starts, highest first: those
    on top of the chain above base, down to the first real file. A placeholder
    below a real file, or above a gap, is not looked at by a starting standby
    and stays."""
    c = chain(base, present)
    out = []
    while c and c[-1] in placeholders:
        out.append(c.pop())
    return out


# Arguments after which postgres does not start a server, or starts one that
# does not read history files (single-user and bootstrap mode run crash
# recovery at most).
NOT_A_SERVER = frozenset(("--single", "--boot", "--check", "--describe-config", "--version", "-V", "--help", "-?"))


def server_data_dir(args, environ):
    """The data directory when postgres is called with args (without argv[0])
    to start a server, else None. Patroni starts the postmaster as
    `postgres -D DATA_DIR --config-file=... --opt=...`; it also calls
    `postgres --single -D ...`, `postgres -D ... -C name ...`,
    `postgres --describe-config` and `postgres --version`."""
    data_dir = None
    i = 0
    while i < len(args):
        a = args[i]
        if a in NOT_A_SERVER or a.startswith("-C"):
            return None
        if a == "-D":
            if i + 1 >= len(args):
                return None
            data_dir = args[i + 1]
            i += 2
            continue
        if a.startswith("-D"):
            data_dir = a[2:]
        i += 1
    if data_dir is None:
        data_dir = environ.get("PGDATA") or None
    return data_dir


def _is_int(v):
    return isinstance(v, int) and not isinstance(v, bool)


def record_acceptance(raw):
    """The "promote_accepted" object of this node's record as read, None when
    the record is missing, unreadable or has none (design D49)."""
    import json
    if raw is None:
        return None
    try:
        rec = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(rec, dict):
        return None
    acc = rec.get("promote_accepted")
    return acc if isinstance(acc, dict) else None


def acceptance_matches(acc, counter, rec, rev, now):
    """Whether the acceptance acc lets this node promote over the reservation
    counter (its record rec, at mod revision rev) at unix time now: it names
    the same timeline, the same node ("" for an agent's raise) and the same
    revision of the key, and has not expired. Bound to the reservation, it is
    one-shot: the promotion it lets through reserves a higher number for this
    node, and a reservation made later is not the one the operator
    accepted."""
    if not isinstance(acc, dict) or not isinstance(rec, dict):
        return False
    t, until, r = acc.get("timeline"), acc.get("until"), acc.get("counter_revision")
    if not _is_int(t) or not _is_int(until) or not _is_int(r):
        return False
    if t != counter or r != rev or now >= until:
        return False
    return (acc.get("node") or "") == (rec.get("node") or "")


def describe_reservation(rec):
    """Who reserved the counter's number, for messages."""
    if rec.get("node"):
        return "%s's promotion reserved it" % rec["node"]
    if rec.get("seeded_by"):
        return "%s's agent raised it to the highest timeline that node knows" % rec["seeded_by"]
    return "it is reserved"


def hook_budget(conf):
    """The hook's budget in seconds (design D51): ttl - loop_wait from
    patroni.yml's bootstrap.dcs, with Patroni's defaults (30 and 10) for a
    value that is missing or not a number, at most MAX_HOOK_BUDGET and at
    least MIN_HOOK_BUDGET."""
    boot = conf.get("bootstrap")
    dcs = boot.get("dcs") if isinstance(boot, dict) else None
    if not isinstance(dcs, dict):
        dcs = {}

    def seconds(key, default):
        v = dcs.get(key)
        if isinstance(v, bool):
            return default
        try:
            v = float(v)
        except (TypeError, ValueError):
            return default
        return v if v > 0 else default

    return max(MIN_HOOK_BUDGET, min(MAX_HOOK_BUDGET, seconds("ttl", 30.0) - seconds("loop_wait", 10.0)))


def split_listen(listen):
    """(listen_addresses, port) from postgresql.listen, as Patroni's
    split_host_port(listen, 5432) reads it."""
    host, sep, port = str(listen).rpartition(":")
    if not sep:
        return str(listen), 5432
    if ":" in host:  # IPv6 addresses, possibly in brackets
        host = ",".join(h.strip().strip("[]") for h in host.split(","))
    return host, int(port)


def local_replication_kwargs(conf):
    """The connection keywords of Patroni's own replication connection to this
    node's Postgres (ConfigHandler.resolve_connection_addresses and
    Postgresql.get_replication_connection_cursor in Patroni 4.1.5): the TCP
    address from postgresql.listen (localhost when Postgres listens on every
    address or on the loopback), or with use_unix_socket_repl the socket
    directory; the credentials of postgresql.authentication.replication; and
    replication=1, a physical replication connection. KeyError or ValueError
    when the configuration lacks them."""
    pg = conf.get("postgresql") or {}
    addresses, port = split_listen(pg["listen"])
    las = addresses.split(",")
    tcp = las[0].strip()
    for la in las:
        if la.strip().lower() in ("*", "localhost", "0.0.0.0", "127.0.0.1"):
            tcp = "localhost"
            break
    kw = {"port": str(port)}
    if pg.get("use_unix_socket_repl"):
        dirs = (pg.get("parameters") or {}).get("unix_socket_directories")
        if dirs is not None:
            socket_dir = next((d.strip() for d in str(dirs).split(",") if d.strip().startswith("/")), "")
            kw["host"] = socket_dir or tcp
    else:
        kw["host"] = tcp
    auth = ((pg.get("authentication") or {}).get("replication")) or {}
    if not isinstance(auth, dict) or not auth.get("username"):
        raise ValueError("postgresql.authentication.replication has no username")
    for k, v in auth.items():
        if k in ("options", "connect_timeout") or v is None:
            continue
        kw["user" if k == "username" else k] = str(v)
    kw["replication"] = "1"
    return kw


# ---------------------------------------------------------------------------
# Files.


def history_path(wal_dir, tli):
    return os.path.join(wal_dir, "%08X.history" % tli)


def file_is_placeholder(path, tli):
    want = placeholder_content(tli)
    try:
        with open(path, "rb") as f:
            data = f.read(len(want) + 1)
    except OSError:
        return False
    return is_placeholder(tli, data)


def scan_wal(wal_dir):
    """{tli: whether the file is a placeholder} for every history file in
    wal_dir. Only placeholder-sized files are read."""
    out = {}
    with os.scandir(wal_dir) as it:
        for e in it:
            m = HISTORY_RE.match(e.name)
            if not m:
                continue
            tli = int(m.group(1), 16)
            out[tli] = file_is_placeholder(e.path, tli)
    return out


def fsync_dir(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_placeholder(wal_dir, tli):
    """Writes the placeholder for tli, durably, unless a history file for tli
    exists; never replaces a file. True when this call wrote it. The file
    appears under its name only complete (a hard link of a written and synced
    temporary file), so a crash never leaves a partial placeholder that
    cleanup would not recognise."""
    final = history_path(wal_dir, tli)
    # Postgres removes stale xlogtemp.* files when it starts.
    tmp = os.path.join(wal_dir, "xlogtemp.synha.%d" % os.getpid())
    try:
        os.unlink(tmp)
    except FileNotFoundError:
        pass
    data = placeholder_content(tli)
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        view = memoryview(data)
        while view:
            view = view[os.write(fd, view):]
        os.fsync(fd)
    finally:
        os.close(fd)
    try:
        os.link(tmp, final)
    except FileExistsError:
        return False
    finally:
        os.unlink(tmp)
    fsync_dir(wal_dir)
    return True


def remove_placeholder(wal_dir, tli):
    """Removes the history file of tli if, read again now, it is exactly the
    placeholder. True when removed."""
    path = history_path(wal_dir, tli)
    if not file_is_placeholder(path, tli):
        return False
    os.unlink(path)
    return True


def read_control_timeline(data_dir, controldata="pg_controldata", timeout=10):
    import subprocess
    res = subprocess.run([controldata, "-D", data_dir], capture_output=True, text=True, timeout=timeout,
                         env=dict(os.environ, LC_ALL="C"), check=False)
    if res.returncode != 0:
        raise RuntimeError("%s -D %s exited with %d: %s" % (controldata, data_dir, res.returncode,
                                                           res.stderr.strip()[:200]))
    return control_timeline(parse_controldata(res.stdout))


def read_replay_timeline(conf, timeout=LOCAL_TIMEOUT):
    """This node's timeline as its running Postgres gives it to a physical
    replication connection: the second column of IDENTIFY_SYSTEM, which on a
    standby is the timeline it replays (design D49). Patroni's own
    check_timeline reads it the same way (Postgresql.get_replica_timeline).
    The control file is not used: its timeline is the last checkpoint's,
    which lags a timeline switch. Raises on any failure."""
    kw = local_replication_kwargs(conf)
    kw["connect_timeout"] = str(max(2, int(timeout)))
    try:
        import psycopg
    except ImportError:
        psycopg = None
    if psycopg is not None:
        # A physical replication connection takes only the simple query
        # protocol, outside a transaction: autocommit, no parameters.
        with psycopg.connect(autocommit=True, **kw) as conn:
            row = conn.execute("IDENTIFY_SYSTEM").fetchone()
    else:
        import psycopg2
        conn = psycopg2.connect(**kw)
        try:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute("IDENTIFY_SYSTEM")
                row = cur.fetchone()
        finally:
            conn.close()
    if not row or len(row) < 2:
        raise ValueError("IDENTIFY_SYSTEM returned %r" % (row,))
    tli = int(row[1])
    if tli < 1:
        raise ValueError("IDENTIFY_SYSTEM returned timeline %d" % tli)
    return tli


def cleanup(data_dir, controldata="pg_controldata"):
    """Removes the placeholders on top of the chain in data_dir/pg_wal and
    returns their numbers. Without any placeholder it reads nothing else and
    does not run pg_controldata."""
    wal = os.path.join(data_dir, "pg_wal")
    try:
        files = scan_wal(wal)
    except FileNotFoundError:
        return []
    placeholders = {t for t, p in files.items() if p}
    if not placeholders:
        return []
    base = read_control_timeline(data_dir, controldata)
    removed = []
    for t in plan_cleanup(base, set(files), placeholders):
        if not remove_placeholder(wal, t):
            break
        removed.append(t)
    if removed:
        fsync_dir(wal)
    return removed


# ---------------------------------------------------------------------------
# The pre_promote hook.


class Refused(Exception):
    """The hook refuses the promotion; the message says why."""


class Terminated(BaseException):
    """SIGTERM: Patroni lost the lock while the hook ran, or shuts down. A
    BaseException, so that no `except Exception` on the way swallows it."""


class Unanswered(Refused):
    """No member of etcd gave a reply that counts (each refused, timed out, was
    cut off or answered with an HTTP error), or the budget ran out first. For
    a write, whether it was applied is not known."""


class Gateway:
    """etcd's v3 JSON gateway, reached like Patroni's etcd3 client: same hosts,
    protocol and certificates (design D51 for how it spends the hook's time).

    Connections stay open between requests (HTTP/1.1 keep-alive), so the
    write after a read reuses the read's TCP and TLS connection. A request
    asks first the member that last answered, then the others in the
    configured order (synha renders this node's own member first), and last
    those the hook could not connect to in this run, or that stayed silent
    while a member asked after them answered. A read asks the next member as
    well when none has answered within HEDGE_DELAY, or at once when one
    fails, and takes the first reply; every member's read is linearizable. A
    write goes to one member at a time, and to the next only when it could
    not connect to the one before: once sent, it may land, and the hook reads
    the counter again (its nonce) instead. Each request runs in a thread of
    its own, so the caller's deadline holds whatever a member does."""

    def __init__(self, etcd):
        import ssl
        import threading
        hosts = etcd.get("hosts") or etcd.get("host")
        if isinstance(hosts, str):
            hosts = [h.strip() for h in hosts.split(",") if h.strip()]
        if not hosts:
            raise Refused("the configuration lists no etcd hosts (etcd3.hosts)")
        self.hosts = list(hosts)
        self.protocol = etcd.get("protocol") or "http"
        self.ctx = None
        if self.protocol == "https":
            ctx = ssl.create_default_context(cafile=etcd.get("cacert"))
            if etcd.get("cert"):
                ctx.load_cert_chain(etcd["cert"], etcd.get("key"))
            self.ctx = ctx
        self.cur = 0          # the member that last answered
        self.failed = set()   # members asked last (see above)
        self._idle = {}       # member -> a kept connection
        self._lock = threading.Lock()
        self._closed = False

    def order(self):
        """The members in the order a request asks them."""
        first = [self.cur] + [i for i in range(len(self.hosts)) if i != self.cur]
        return [i for i in first if i not in self.failed] + [i for i in first if i in self.failed]

    def close(self):
        with self._lock:
            self._closed = True
            idle, self._idle = list(self._idle.values()), {}
        for conn in idle:
            conn.close()

    def _take(self, i):
        with self._lock:
            return self._idle.pop(i, None)

    def _keep(self, i, conn):
        with self._lock:
            if not self._closed and i not in self._idle:
                self._idle[i] = conn
                return
        conn.close()

    def _attempt(self, i, data, deadline):
        """POSTs data to member i: (reply, error, sent); sent is False only
        when the request certainly did not reach the member (no
        connection)."""
        import http.client
        import json
        import socket
        import time
        left = deadline - time.monotonic()
        if left <= 0:
            return None, "no time left", False
        conn = self._take(i)
        if conn is None:
            ct = min(CONNECT_TIMEOUT, left)
            try:
                if self.protocol == "https":
                    conn = http.client.HTTPSConnection(self.hosts[i], timeout=ct, context=self.ctx)
                else:
                    conn = http.client.HTTPConnection(self.hosts[i], timeout=ct)
                conn.connect()
            except Exception as e:  # refused, unreachable, TLS
                if conn is not None:
                    conn.close()
                return None, "could not connect within %.1f s: %s" % (ct, str(e) or type(e).__name__), False
        rt = min(REQUEST_TIMEOUT, max(deadline - time.monotonic(), 0.01))
        try:
            conn.sock.settimeout(rt)
            conn.request("POST", "/v3/kv/txn", body=data, headers={"Content-Type": "application/json"})
            resp = conn.getresponse()
            raw = resp.read()
        except socket.timeout:
            conn.close()
            return None, "no answer within %.1f s" % rt, True
        except Exception as e:  # cut off
            conn.close()
            return None, "%s: %s" % (type(e).__name__, e), True
        if resp.will_close:
            conn.close()
        else:
            self._keep(i, conn)
        if resp.status != 200:
            return None, "HTTP %d %s" % (resp.status, raw.decode(errors="replace")[:200].strip()), True
        try:
            reply = json.loads(raw.decode() or "{}")
        except ValueError as e:
            return None, "unreadable reply: %s" % e, True
        if not isinstance(reply, dict):
            return None, "reply is not a JSON object", True
        return reply, None, True

    def _start(self, i, data, deadline, results):
        import threading

        def run():
            results.put((i,) + self._attempt(i, data, deadline))
        threading.Thread(target=run, daemon=True).start()

    def read(self, body, deadline):
        """The reply of the first member that answers a read-only txn;
        Unanswered when none does before the deadline."""
        import json
        import queue
        import time
        data = json.dumps(body).encode()
        order = self.order()
        results = queue.Queue()
        asked, pending, errors = [], set(), []
        if deadline - time.monotonic() <= 0:
            raise Unanswered("no time left")

        def ask():
            i = order[len(asked)]
            asked.append(i)
            pending.add(i)
            self._start(i, data, deadline, results)
            return time.monotonic() + HEDGE_DELAY

        hedge_at = ask()
        while pending:
            now = time.monotonic()
            if now >= deadline:
                break
            more = len(asked) < len(order)
            wait = min(deadline - now, max(0.0, hedge_at - now)) if more else deadline - now
            try:
                i, reply, err, sent = results.get(timeout=wait)
            except queue.Empty:
                if more and time.monotonic() >= hedge_at:
                    hedge_at = ask()
                continue
            pending.discard(i)
            if err is None:
                self.cur = i
                self.failed.discard(i)
                for j in asked[:asked.index(i)]:
                    if j in pending:  # asked before the one that answered, and silent
                        self.failed.add(j)
                return reply
            errors.append("%s: %s" % (self.hosts[i], err))
            if not sent:
                self.failed.add(i)
            if len(asked) < len(order):
                hedge_at = ask()
        errors += ["%s: no answer before the hook's deadline" % self.hosts[j] for j in asked if j in pending]
        raise Unanswered("; ".join(errors) or "no time left")

    def write(self, body, deadline):
        """The reply of one member to a txn that writes. Unanswered when there
        is none; once the request may have been sent, whether it was applied
        is not known, and no other member is asked."""
        import json
        import queue
        import time
        data = json.dumps(body).encode()
        errors = []
        for i in self.order():
            left = deadline - time.monotonic()
            if left <= 0:
                errors.append("%s: no time left" % self.hosts[i])
                break
            results = queue.Queue()
            self._start(i, data, deadline, results)
            try:
                _, reply, err, sent = results.get(timeout=left)
            except queue.Empty:
                errors.append("%s: no answer before the hook's deadline" % self.hosts[i])
                raise Unanswered("; ".join(errors) + " (the write may have been applied)")
            if err is None:
                self.cur = i
                self.failed.discard(i)
                return reply
            errors.append("%s: %s" % (self.hosts[i], err))
            if sent:
                raise Unanswered("; ".join(errors) + " (the write may have been applied)")
            self.failed.add(i)
        raise Unanswered("; ".join(errors) or "no time left")


def b64(s):
    import base64
    return base64.b64encode(s.encode()).decode()


def unb64(s):
    import base64
    return base64.b64decode(s, validate=True).decode("utf-8")


def range_result(reply, index):
    """(value, mod_revision) of the index-th range response of a txn reply;
    (None, 0) for a missing key."""
    responses = reply.get("responses") or []
    if not isinstance(responses, list) or len(responses) <= index or not isinstance(responses[index], dict):
        raise Refused("etcd's reply has no range response %d" % index)
    rr = responses[index].get("response_range") or {}
    kvs = (rr.get("kvs") or []) if isinstance(rr, dict) else []
    if not kvs:
        return None, 0
    kv = kvs[0]
    try:
        return unb64(kv.get("value") or ""), int(kv.get("mod_revision") or 0)
    except (ValueError, UnicodeDecodeError, AttributeError) as e:
        raise Refused("etcd's reply holds an unreadable key: %s" % e)


def parse_counter(raw):
    """(timeline, record) from the counter's value; (0, None) when it is
    missing or unreadable."""
    import json
    if raw is None:
        return 0, None
    try:
        rec = json.loads(raw)
        t = rec["timeline"]
        if isinstance(t, bool) or not isinstance(t, int) or t < 1:
            raise ValueError("timeline %r" % (t,))
        return t, rec
    except (ValueError, KeyError, TypeError):
        return 0, None


def record_hold(raw):
    """(hold, unreadable) from this node's record as read: hold is the value
    of its "timeline_hold" when that is set (any value but null, false or an
    empty one), else None; unreadable is True for a value that is not a JSON
    object, which is not taken as a hold."""
    import json
    if raw is None:
        return None, False
    try:
        rec = json.loads(raw)
    except ValueError:
        return None, True
    if not isinstance(rec, dict):
        return None, True
    hold = rec.get("timeline_hold")
    return (hold if hold else None), False


def describe_hold(hold):
    if isinstance(hold, dict):
        return "it led on timeline %s, and Patroni then made it a replica of %s on the same number" % (
            hold.get("timeline", "?"), hold.get("leader", "?"))
    return "%.80r" % (hold,)


def newer_reservation(counter, rec, rev, node_raw, name, now, replay):
    """Refused when the reservation counter, which this node did not make, is
    above this node's own timeline (design D49): the node that reserved it may
    have accepted writes on it that this node never received, and this
    promotion would discard them. replay() is this node's timeline (the one
    its Postgres replays on); it is called only when the reservation is
    another node's and the operator did not accept it."""
    if counter < 1 or rec is None or rec.get("node") == name:
        return None
    acc = record_acceptance(node_raw)
    if acceptance_matches(acc, counter, rec, rev, int(now())):
        return ("the reservation of timeline %d (%s) is above this node's timeline, and `synha promote --yes` "
                "accepted promoting over it (until %d): its writes on that timeline are lost" % (
                    counter, describe_reservation(rec), acc["until"]))
    try:
        mine = replay()
    except Refused:
        raise
    except Exception as e:
        raise Refused("this node's timeline could not be read from its running Postgres (IDENTIFY_SYSTEM over a "
                      "local replication connection: %s: %s), and the reservation of timeline %d (%s) may be above "
                      "it (D49); `synha promote --yes` on this node accepts promoting over it" % (
                          type(e).__name__, e, counter, describe_reservation(rec)))
    if counter > mine:
        # What to do differs by node (D53): the node on the newer timeline
        # leads, by itself or after its agent's failover; this node follows
        # it, and only a lost node there makes `synha promote --yes` here the
        # answer. `synha rejoin` here needs a leader to copy from.
        raise Refused("the reservation of timeline %d is above this node's timeline %d, and %s (D49): writes "
                      "accepted there would be lost. The node on that timeline leads when it runs: if it runs as a "
                      "replica and Patroni defers to this node, its agent asks Patroni for a failover to it after "
                      "a wait (D53), or run `synha promote --yes` on it; Patroni then rewinds this node to follow it. "
                      "Only if that node is lost: `synha promote --yes` on this node accepts losing those writes"
                      % (counter, mine, describe_reservation(rec)))
    return None


def pre_promote(conf, controldata="pg_controldata", now=None, out=log, replay_timeline=None):
    """Reserves this node's promotion timeline and writes the placeholders;
    returns the reserved number. Raises Refused (or Terminated) after removing
    any placeholder it wrote. replay_timeline(seconds_left) returns this
    node's own timeline (read_replay_timeline by default); it is called at
    most once, and only when another node's reservation is to be checked.
    Its etcd requests and that read end within hook_budget(conf) seconds of
    its start (design D51): a request that gets no answer is logged and the
    counter read again, and the hook refuses once the budget or ATTEMPTS is
    used up."""
    import json
    import time
    now = now or time.time
    started = time.monotonic()
    budget = hook_budget(conf)
    deadline = started + budget
    scope, name = conf.get("scope"), conf.get("name")
    if not scope or not name:
        raise Refused("the configuration must set scope and name")
    data_dir = (conf.get("postgresql") or {}).get("data_dir")
    if not data_dir:
        raise Refused("the configuration does not set postgresql.data_dir")
    etcd = conf.get("etcd3")
    if not isinstance(etcd, dict):
        raise Refused("the configuration has no etcd3 section")
    namespace = conf.get("namespace") or "service"
    # Patroni's AbstractDCS._base_path.
    leader_key = re.sub("/+", "/", "/".join(["", namespace, scope])) + "/leader"
    counter_key = COUNTER_KEY % scope
    node_key = NODE_RECORD_KEY % (scope, name)
    wal = os.path.join(data_dir, "pg_wal")
    gw = Gateway(etcd)
    base = read_control_timeline(data_dir, controldata)
    nonce = os.urandom(8).hex()
    floor = 0
    written = []
    replay_timeline = replay_timeline or (lambda left: read_replay_timeline(conf, left))
    mine = []  # this node's timeline, read once

    def replay():
        if not mine:
            left = deadline - time.monotonic()
            if left <= 0:
                raise Refused("no time left to read this node's timeline")
            mine.append(replay_timeline(min(LOCAL_TIMEOUT, left)))
        return mine[0]

    # The transport failure that ended the last attempt, if one did.
    unanswered = None
    attempts = 0
    try:
        while attempts < ATTEMPTS and time.monotonic() < deadline:
            attempts += 1
            unanswered = None
            try:
                reply = gw.read({"success": [{"request_range": {"key": b64(counter_key)}},
                                             {"request_range": {"key": b64(leader_key)}},
                                             {"request_range": {"key": b64(node_key)}}]}, deadline)
            except Unanswered as e:
                unanswered = e
                out("etcd did not answer the read of the reservation (attempt %d, %.1f s of the %g s budget): %s" % (
                    attempts, time.monotonic() - started, budget, e))
                continue
            raw, rev = range_result(reply, 0)
            leader, _ = range_result(reply, 1)
            if leader != name:
                raise Refused("Patroni's leader key %s names %s, not this node" % (leader_key, leader))
            node_raw, node_rev = range_result(reply, 2)
            hold, unreadable = record_hold(node_raw)
            if hold is not None:
                raise Refused("this node's record %s shows a timeline hold (D45): %s; `synha rejoin` or `synha promote "
                              "--yes` on this node ends it" % (node_key, describe_hold(hold)))
            if unreadable:
                out("this node's record %s holds an unreadable value %.80r; it is not taken as a timeline hold" % (
                    node_key, node_raw))
            # The write compares the record's revision too, so that a hold
            # the agent publishes meanwhile is seen on the next attempt.
            node_cmp = ({"key": b64(node_key), "target": "MOD", "result": "EQUAL", "mod_revision": str(node_rev)}
                        if node_rev else
                        {"key": b64(node_key), "target": "CREATE", "result": "EQUAL", "create_revision": "0"})
            counter, rec = parse_counter(raw)
            if raw is not None and rec is None:
                out("the reservation key %s holds an unreadable value %.80r; it is overwritten" % (counter_key, raw))
            files = scan_wal(wal)
            if rec is not None and rec.get("nonce") == nonce and counter > floor:
                # An earlier attempt's write landed although its reply did not.
                t = counter
            else:
                # Another node's reservation above this node's timeline
                # (D49) refuses; the write's compare on the key's revision
                # makes a reservation made meanwhile seen on the next attempt.
                accepted = newer_reservation(counter, rec, rev, node_raw, name, now, replay)
                if accepted:
                    out(accepted)
                t, _ = plan_reservation(base, set(files), max(counter, floor))
                cmp_ = ({"key": b64(counter_key), "target": "MOD", "result": "EQUAL", "mod_revision": str(rev)}
                        if rev else
                        {"key": b64(counter_key), "target": "CREATE", "result": "EQUAL", "create_revision": "0"})
                value = json.dumps({"timeline": t, "node": name, "nonce": nonce, "at": int(now())},
                                   separators=(",", ":"))
                try:
                    reply = gw.write({
                        "compare": [cmp_, {"key": b64(leader_key), "target": "VALUE", "result": "EQUAL",
                                           "value": b64(name)}, node_cmp],
                        "success": [{"request_put": {"key": b64(counter_key), "value": b64(value)}}],
                    }, deadline)
                except Unanswered as e:
                    # Read again: the write may have landed, and the nonce
                    # tells.
                    unanswered = e
                    out("etcd did not answer the reservation of timeline %d (attempt %d, %.1f s of the %g s budget): "
                        "%s; reading the counter again" % (t, attempts, time.monotonic() - started, budget, e))
                    continue
                if reply.get("succeeded") is not True:
                    continue
            first = next_timeline(base, set(files))
            for n in range(first, t):
                if n in files:
                    continue
                # Listed before the write, so that a SIGTERM in the middle of
                # it still removes the file.
                written.append(n)
                if not write_placeholder(wal, n):
                    written.pop()
            got = next_timeline(base, set(scan_wal(wal)))
            if got == t:
                out("reserved timeline %d for %s (reserved before: %d, this node's next number: %d)%s; took %.1f s" % (
                    t, name, counter, first,
                    "; placeholders for " + ", ".join(str(n) for n in written) if written else "",
                    time.monotonic() - started))
                return t
            # A history file for t appeared meanwhile: Postgres would take a
            # higher number, so reserve above it.
            out("a history file for timeline %d appeared while reserving it; reserving a higher number" % t)
            floor = t
        used = "%d attempt%s in %.1f s of the hook's %g s budget (D51)" % (
            attempts, "" if attempts == 1 else "s", time.monotonic() - started, budget)
        if unanswered is not None:
            raise Refused("etcd did not answer: %s; %s" % (unanswered, used))
        if attempts < ATTEMPTS:
            raise Refused("no time left to reserve a timeline: %s" % used)
        raise Refused("could not reserve a timeline: %s" % used)
    except BaseException:
        for n in reversed(written):
            try:
                remove_placeholder(wal, n)
            except OSError:
                pass
        if written:
            try:
                fsync_dir(wal)
            except OSError:
                pass
        raise
    finally:
        gw.close()


def main_pre_promote(conf_path):
    import signal

    def term(signum, _frame):
        raise Terminated()

    signal.signal(signal.SIGTERM, term)
    try:
        import yaml
        with open(conf_path) as f:
            conf = yaml.safe_load(f) or {}
        pre_promote(conf)
        return 0
    except Terminated:
        log("stopped by SIGTERM before the reservation was complete; no promotion")
        return 1
    except Refused as e:
        log("promotion refused: %s" % e)
        return 1
    except Exception as e:  # pg_controldata, the files, the configuration
        log("promotion refused: %s: %s" % (type(e).__name__, e))
        return 1


def main(argv):
    if len(argv) == 3 and argv[1] == "pre-promote":
        return main_pre_promote(argv[2])
    if len(argv) == 3 and argv[1] == "cleanup":
        removed = cleanup(argv[2])
        if removed:
            log("removed timeline placeholders on top of the history chain: " + ", ".join(str(n) for n in removed))
        return 0
    log("usage: synha_timeline.py pre-promote PATRONI_YML | cleanup DATA_DIR")
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
