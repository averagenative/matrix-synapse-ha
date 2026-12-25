"""Unit tests of synha_timeline.py (unique timeline numbers, design D45, and
the refusal of a promotion below another node's reservation, D49) and
of the postgres wrapper synha-postgres.py. Run with: python3 -I
timeline_test.py (the hook tests need PyYAML). The Go test
internal/patroni/guard_script_test.go runs it as part of `go test`.

The shared logic is tested table by table. The hook runs against a fake etcd
gateway that implements the compare/put transactions it uses; the wrapper runs
as a real process in front of a fake postgres that reports its arguments,
environment, process ID and ignored signals."""

import sys
sys.dont_write_bytecode = True

import base64
import json
import os
import shutil
import signal
import subprocess
import tempfile
import threading
import time
import unittest
import socket
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import synha_timeline as tl  # noqa: E402

SCOPE, NAME = "synha", "node-b"
LEADER_KEY = "/service/synha/leader"
COUNTER_KEY = "/synha/synha/timeline"
NODE_KEY = "/synha/synha/nodes/node-b"


# --- the shared logic --------------------------------------------------------


class LogicTest(unittest.TestCase):
    def test_chain_and_next_timeline(self):
        cases = [
            # base, present, chain, next
            (1, set(), [], 2),
            (1, {2}, [2], 3),
            (1, {2, 3, 4}, [2, 3, 4], 5),
            (1, {3}, [], 2),             # a gap: findNewestTimeLine stops at 2
            (1, {2, 4, 5}, [2], 3),
            (3, {2, 3, 4}, [4], 5),      # files below the base do not count
            (5, set(), [], 6),
        ]
        for base, present, want_chain, want_next in cases:
            with self.subTest(base=base, present=present):
                self.assertEqual(tl.chain(base, present), want_chain)
                self.assertEqual(tl.next_timeline(base, present), want_next)

    def test_plan_reservation(self):
        cases = [
            # base, present, counter, t, placeholders
            (1, set(), 0, 2, []),                  # first promotion, nothing reserved
            (1, set(), 1, 2, []),
            (1, {2}, 2, 3, []),                    # this node knows the last promotion
            (1, set(), 2, 3, [2]),                 # tlc1: node-a took 2 unseen; node-b skips it
            (1, set(), 5, 6, [2, 3, 4, 5]),
            (1, {3}, 3, 4, [2]),                   # a file above the gap joins the chain
            (1, {2}, 0, 3, []),                    # counter behind what this node knows
            (1, {4}, 2, 3, [2]),                   # an island above the target stays out of the chain
            (1, {3}, 1, 2, []),                    # the island is not reached: 2 is free
            (1, {2, 3}, 2, 4, []),                 # the chain is already past the counter
            (1, {4, 5}, 3, 6, [2, 3]),             # counter+1 has a file (taken unreserved): skip it
            (2, {2, 3}, 4, 5, [4]),
        ]
        for base, present, counter, want_t, want_add in cases:
            with self.subTest(base=base, present=present, counter=counter):
                t, add = tl.plan_reservation(base, present, counter)
                self.assertEqual((t, add), (want_t, want_add))
                # Postgres, with the placeholders written, takes t, and t is
                # above everything reserved and known on the chain.
                self.assertEqual(tl.next_timeline(base, present | set(add)), t)
                self.assertGreater(t, counter)
                self.assertNotIn(t, present)

    def test_plan_cleanup(self):
        cases = [
            # base, present, placeholders, remove
            (1, set(), set(), []),
            (1, {2}, {2}, [2]),                    # a promotion that did not happen
            (1, {2, 3}, {2, 3}, [3, 2]),
            (1, {2, 3}, {2}, []),                  # a real file on top: the placeholder below stays
            (1, {2, 3, 4}, {2, 4}, [4]),
            (1, {2, 3}, set(), []),
            (1, {3}, {3}, []),                     # above a gap: a starting standby never reaches it
            (3, {2, 4}, {2, 4}, [4]),              # below the base: not on the chain
            (1, {2, 3, 5}, {3, 5}, [3]),
        ]
        for base, present, placeholders, want in cases:
            with self.subTest(base=base, present=present, placeholders=placeholders):
                got = tl.plan_cleanup(base, present, placeholders)
                self.assertEqual(got, want)
                left = present - set(got)
                top = tl.chain(base, left)
                self.assertTrue(not top or top[-1] not in placeholders)

    def test_is_placeholder_is_byte_exact(self):
        good = tl.placeholder_content(7)
        self.assertTrue(good.startswith(b"# synha: timeline 7 "))
        self.assertTrue(good.endswith(b"\n"))
        self.assertEqual(good.count(b"\n"), 1)
        cases = [
            (good, True),
            (tl.placeholder_content(8), False),          # another number's
            (good + b"\n", False),
            (good[:-1], False),
            (good.replace(b"\n", b"\r\n"), False),
            (b" " + good, False),
            (good + b"1\t0/3000000\tno recovery target specified\n", False),
            (b"# a comment only\n", False),
            (b"", False),
            (b"1\t0/33FF920\tno recovery target specified\n", False),
        ]
        for content, want in cases:
            with self.subTest(content=content):
                self.assertEqual(tl.is_placeholder(7, content), want)

    def test_control_timeline(self):
        def out(lines):
            return tl.parse_controldata("".join("%s:%s%s\n" % (k, " " * (38 - len(k) - 1), v) for k, v in lines))

        cases = [
            ([("Latest checkpoint's TimeLineID", "1"), ("Min recovery ending loc's timeline", "0")], 1),
            ([("Latest checkpoint's TimeLineID", "1"), ("Min recovery ending loc's timeline", "3")], 3),
            ([("Latest checkpoint's TimeLineID", "4"), ("Min recovery ending loc's timeline", "2")], 4),
            ([("Latest checkpoint's TimeLineID", "2")], 2),
        ]
        for lines, want in cases:
            with self.subTest(lines=lines):
                self.assertEqual(tl.control_timeline(out(lines)), want)
        for bad in ([], [("Latest checkpoint's TimeLineID", "0")], [("Latest checkpoint's TimeLineID", "x")]):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                tl.control_timeline(out(bad))

    def test_record_hold(self):
        hold = {"timeline": 2, "leader": "node-a", "epoch": 5, "since": "2026-12-20T12:00:00Z"}
        for raw, want in [
            (None, (None, False)),
            ('{"node":"node-b","led":{"timeline":2}}', (None, False)),
            ('{"node":"node-b","timeline_hold":null}', (None, False)),
            ('{"node":"node-b","timeline_hold":{}}', (None, False)),
            ('{"node":"node-b","timeline_hold":false}', (None, False)),
            (json.dumps({"node": "node-b", "timeline_hold": hold}), (hold, False)),
            ('{"timeline_hold":true}', (True, False)),
            ("garbage", (None, True)),
            ("[1,2]", (None, True)),
            ('"text"', (None, True)),
        ]:
            self.assertEqual(tl.record_hold(raw), want, raw)

    def test_record_acceptance(self):
        acc = {"timeline": 6, "node": "node-a", "counter_revision": 40, "at": 1, "until": 2}
        for raw, want in [
            (None, None),
            ("garbage", None),
            ("[1]", None),
            ('{"node":"node-b"}', None),
            ('{"node":"node-b","promote_accepted":null}', None),
            ('{"node":"node-b","promote_accepted":6}', None),
            (json.dumps({"node": "node-b", "promote_accepted": acc}), acc),
        ]:
            self.assertEqual(tl.record_acceptance(raw), want, raw)

    def test_acceptance_matches(self):
        now = 1797000000
        acc = {"timeline": 6, "node": "node-a", "counter_revision": 40, "at": now - 60, "until": now + 600}
        rec = {"timeline": 6, "node": "node-a", "nonce": "x"}
        raise_ = {"timeline": 6, "seeded_by": "node-a"}
        for name, a, counter, r, rev, want in [
            ("match", acc, 6, rec, 40, True),
            ("other timeline", acc, 7, dict(rec, timeline=7), 40, False),
            ("other node", acc, 6, dict(rec, node="node-c"), 40, False),
            ("other revision", acc, 6, rec, 41, False),
            ("expired", dict(acc, until=now), 6, rec, 40, False),
            ("no until", {k: v for k, v in acc.items() if k != "until"}, 6, rec, 40, False),
            ("no revision", {k: v for k, v in acc.items() if k != "counter_revision"}, 6, rec, 40, False),
            ("timeline as text", dict(acc, timeline="6"), 6, rec, 40, False),
            ("timeline as bool", dict(acc, timeline=True), 1, dict(rec, timeline=1), 40, False),
            ("a raise", {k: v for k, v in acc.items() if k != "node"}, 6, raise_, 40, True),
            ("a raise, node named", acc, 6, raise_, 40, False),
            ("no acceptance", None, 6, rec, 40, False),
        ]:
            with self.subTest(name):
                self.assertEqual(tl.acceptance_matches(a, counter, r, rev, now), want)

    def test_local_replication_kwargs(self):
        auth = {"username": "replicator", "password": "pw"}

        def conf(listen, **pg):
            return {"postgresql": dict({"listen": listen, "authentication": {"replication": dict(auth)}}, **pg)}
        base = {"port": "5432", "user": "replicator", "password": "pw", "replication": "1"}
        for name, c, want in [
            # synha renders listen 0.0.0.0:5432 and use_unix_socket (not _repl).
            ("synha", conf("0.0.0.0:5432", use_unix_socket=True,
                           parameters={"unix_socket_directories": "/var/run/postgresql"}), dict(base, host="localhost")),
            ("every address", conf("*:5432"), dict(base, host="localhost")),
            ("loopback", conf("127.0.0.1:5432"), dict(base, host="localhost")),
            ("loopback second", conf("10.0.0.5,127.0.0.1:5432"), dict(base, host="localhost")),
            ("one address", conf("10.0.0.5:5433"), dict(base, host="10.0.0.5", port="5433")),
            ("IPv6", conf("[fd00::5]:5432"), dict(base, host="fd00::5")),
            ("no port", conf("10.0.0.5"), dict(base, host="10.0.0.5")),
            ("unix socket", conf("0.0.0.0:5432", use_unix_socket_repl=True,
                                 parameters={"unix_socket_directories": "@abstract, /run/postgresql"}),
             dict(base, host="/run/postgresql")),
            ("unix socket, no absolute directory", conf("0.0.0.0:5432", use_unix_socket_repl=True,
                                                        parameters={"unix_socket_directories": "@abstract"}),
             dict(base, host="localhost")),
            ("unix socket, libpq's default", conf("0.0.0.0:5432", use_unix_socket_repl=True), base),
        ]:
            with self.subTest(name):
                self.assertEqual(tl.local_replication_kwargs(c), want)
        c = conf("0.0.0.0:5432")
        c["postgresql"]["authentication"]["replication"].update(
            sslmode="verify-full", options="-c x=1", connect_timeout=99, sslkey=None)
        self.assertEqual(tl.local_replication_kwargs(c), dict(base, host="localhost", sslmode="verify-full"))
        with self.assertRaises(KeyError):
            tl.local_replication_kwargs({"postgresql": {"authentication": {"replication": auth}}})
        with self.assertRaises(ValueError):
            tl.local_replication_kwargs({"postgresql": {"listen": "0.0.0.0:5432"}})

    def test_server_data_dir(self):
        d = "/var/lib/postgresql/data"
        cases = [
            # How Patroni 4.1.5 calls postgres (postmaster.py, rewind.py, __init__.py, config.py).
            (["-D", d, "--config-file=%s/postgresql.conf" % d, "--listen_addresses=0.0.0.0", "--port=5432"], {}, d),
            (["-D" + d, "--config-file=x"], {}, d),
            (["--config-file=x"], {"PGDATA": d}, d),
            (["--config-file=x"], {}, None),
            (["--single", "-D", d, "-c", "archive_mode=on", "postgres"], {}, None),
            (["-D", d, "-C", "data_directory", "--config-file=x"], {}, None),
            (["-D", d, "-Cdata_directory"], {}, None),
            (["--describe-config"], {"PGDATA": d}, None),
            (["--version"], {"PGDATA": d}, None),
            (["-V"], {}, None),
            (["--boot", "-D", d], {}, None),
            (["--check", "-D", d], {}, None),
            (["-D"], {}, None),
            (["-c", "config_file=x", "-D", d], {}, d),   # -c (a setting) is not -C
        ]
        for args, env, want in cases:
            with self.subTest(args=args):
                self.assertEqual(tl.server_data_dir(args, env), want)

    def test_hook_budget(self):
        def conf(**dcs):
            return {"bootstrap": {"dcs": dcs}}
        cases = [
            ("no bootstrap section", {}, 20),
            ("synha's defaults", conf(ttl=30, loop_wait=10, retry_timeout=10), 20),
            ("a longer ttl is capped", conf(ttl=60, loop_wait=10), 20),
            ("ttl - loop_wait", conf(ttl=25, loop_wait=10), 15),
            ("at least the budget before D51", conf(ttl=20, loop_wait=14, retry_timeout=3), 8),
            ("numbers as strings", conf(ttl="26", loop_wait="10"), 16),
            ("only ttl", conf(ttl=24), 14),
            ("not a number", conf(ttl="soon", loop_wait=None), 20),
            ("a boolean is not a number", conf(ttl=25, loop_wait=True), 15),
            ("not positive", conf(ttl=0, loop_wait=-5), 20),
            ("dcs is not a map", {"bootstrap": {"dcs": "x"}}, 20),
            ("bootstrap is not a map", {"bootstrap": ["x"]}, 20),
        ]
        for name, c, want in cases:
            with self.subTest(name):
                self.assertEqual(tl.hook_budget(c), want)

    def test_budget_arithmetic(self):
        # D51: with this node's own member first (no time to connect), the
        # budget holds a read, a write that gets no answer, the read that
        # looks for its nonce and a second write; a read over a new
        # connection fits the smallest budget; the next member is asked
        # well before one gives up.
        self.assertLessEqual(4 * tl.REQUEST_TIMEOUT, tl.MAX_HOOK_BUDGET)
        self.assertLessEqual(tl.CONNECT_TIMEOUT + tl.REQUEST_TIMEOUT, tl.MIN_HOOK_BUDGET)
        self.assertLess(2 * tl.HEDGE_DELAY, tl.REQUEST_TIMEOUT)

    def test_gateway_order(self):
        gw = tl.Gateway({"hosts": "a:1, b:2,c:3"})
        self.assertEqual(gw.hosts, ["a:1", "b:2", "c:3"])
        self.assertEqual(gw.order(), [0, 1, 2])
        gw.cur = 2
        self.assertEqual(gw.order(), [2, 0, 1])   # then the configured order
        gw.failed = {0}
        self.assertEqual(gw.order(), [2, 1, 0])
        gw.cur, gw.failed = 1, {1}
        self.assertEqual(gw.order(), [0, 2, 1])
        with self.assertRaisesRegex(tl.Refused, "lists no etcd hosts"):
            tl.Gateway({"hosts": []})


# --- files -------------------------------------------------------------------


def controldata_script(bin_dir, tli, min_tli=0, fail=False):
    os.makedirs(bin_dir, exist_ok=True)
    path = os.path.join(bin_dir, "pg_controldata")
    log = os.path.join(bin_dir, "pg_controldata.calls")
    body = "echo \"$@\" >> %s\n" % log
    if fail:
        body += "echo 'pg_controldata: fatal: could not open file' >&2\nexit 1\n"
    else:
        body += ("cat <<'EOF'\n"
                 "pg_control version number:            1700\n"
                 "Latest checkpoint's TimeLineID:       %d\n"
                 "Latest checkpoint's PrevTimeLineID:   %d\n"
                 "Minimum recovery ending location:     0/0\n"
                 "Min recovery ending loc's timeline:   %d\n"
                 "EOF\n") % (tli, tli, min_tli)
    with open(path, "w") as f:
        f.write("#!/bin/sh\n" + body)
    os.chmod(path, 0o755)
    return path, log


def calls(log):
    try:
        with open(log) as f:
            return f.read().splitlines()
    except FileNotFoundError:
        return []


class FilesTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.data = os.path.join(self.tmp.name, "data")
        self.wal = os.path.join(self.data, "pg_wal")
        os.makedirs(self.wal)

    def put(self, tli, content):
        with open(tl.history_path(self.wal, tli), "wb") as f:
            f.write(content)

    def real(self, tli, parent=None):
        self.put(tli, b"%d\t0/33FF920\tno recovery target specified\n" % (parent or tli - 1))

    def read(self, tli):
        with open(tl.history_path(self.wal, tli), "rb") as f:
            return f.read()

    def test_write_placeholder(self):
        self.assertTrue(tl.write_placeholder(self.wal, 2))
        self.assertEqual(self.read(2), tl.placeholder_content(2))
        self.assertEqual(sorted(os.listdir(self.wal)), ["00000002.history"])
        self.assertEqual(os.stat(tl.history_path(self.wal, 2)).st_mode & 0o777, 0o600)

    def test_write_placeholder_never_replaces_a_file(self):
        self.real(3)
        before = self.read(3)
        self.assertFalse(tl.write_placeholder(self.wal, 3))
        self.assertEqual(self.read(3), before)
        self.assertFalse(tl.write_placeholder(self.wal, 3))
        self.assertEqual(sorted(os.listdir(self.wal)), ["00000003.history"])  # no temporary file left

    def test_scan_wal(self):
        self.real(2)
        tl.write_placeholder(self.wal, 3)
        self.put(4, tl.placeholder_content(4) + b"# more\n")
        open(os.path.join(self.wal, "000000020000000000000003"), "w").close()
        open(os.path.join(self.wal, "00000005.history.partial"), "w").close()
        open(os.path.join(self.wal, "0000000a.history"), "w").close()   # Postgres names are upper case
        self.assertEqual(tl.scan_wal(self.wal), {2: False, 3: True, 4: False})

    def test_cleanup_removes_only_placeholders_on_top(self):
        bin_dir = os.path.join(self.tmp.name, "bin")
        cd, log = controldata_script(bin_dir, tli=1)
        self.real(2)
        tl.write_placeholder(self.wal, 3)
        tl.write_placeholder(self.wal, 4)
        tl.write_placeholder(self.wal, 6)   # above a gap
        self.assertEqual(tl.cleanup(self.data, cd), [4, 3])
        self.assertEqual(tl.scan_wal(self.wal), {2: False, 6: True})
        self.assertEqual(calls(log), ["-D " + self.data])

    def test_cleanup_keeps_placeholders_below_a_real_file(self):
        cd, _ = controldata_script(os.path.join(self.tmp.name, "bin"), tli=1)
        tl.write_placeholder(self.wal, 2)
        self.real(3, parent=1)
        self.assertEqual(tl.cleanup(self.data, cd), [])
        self.assertEqual(tl.scan_wal(self.wal), {2: True, 3: False})

    def test_cleanup_never_removes_a_file_that_is_not_exactly_a_placeholder(self):
        cd, _ = controldata_script(os.path.join(self.tmp.name, "bin"), tli=1)
        tl.write_placeholder(self.wal, 2)
        for content in (tl.placeholder_content(3) + b"\n", b"# a comment only\n", tl.placeholder_content(4), b""):
            with self.subTest(content=content):
                self.put(3, content)
                self.assertEqual(tl.cleanup(self.data, cd), [])
                self.assertEqual(self.read(3), content)
                self.assertTrue(os.path.exists(tl.history_path(self.wal, 2)))

    def test_cleanup_starts_from_the_control_timeline(self):
        cd, _ = controldata_script(os.path.join(self.tmp.name, "bin"), tli=1, min_tli=3)
        self.real(2)
        self.real(3)
        tl.write_placeholder(self.wal, 4)
        self.assertEqual(tl.cleanup(self.data, cd), [4])

    def test_cleanup_without_placeholders_runs_nothing(self):
        cd, log = controldata_script(os.path.join(self.tmp.name, "bin"), tli=1, fail=True)
        self.real(2)
        self.assertEqual(tl.cleanup(self.data, cd), [])
        self.assertEqual(calls(log), [])

    def test_cleanup_without_pg_wal(self):
        self.assertEqual(tl.cleanup(os.path.join(self.tmp.name, "empty"), "/nonexistent"), [])

    def test_cleanup_fails_when_pg_controldata_fails(self):
        cd, _ = controldata_script(os.path.join(self.tmp.name, "bin"), tli=1, fail=True)
        tl.write_placeholder(self.wal, 2)
        with self.assertRaises(RuntimeError):
            tl.cleanup(self.data, cd)
        self.assertTrue(os.path.exists(tl.history_path(self.wal, 2)))


# --- the hook ----------------------------------------------------------------


class FakeEtcd:
    """The part of etcd's v3 JSON gateway the hook uses: txn with VALUE, MOD
    and CREATE compares, request_range and request_put, over HTTP/1.1 with
    keep-alive as etcd's gateway. before_txn(body) runs before each
    transaction; drop_reply makes the next put apply and then fail with 503,
    as a reply lost on the way. FakeEtcd(share=other) is another member of
    the same store: the keys, the revision, before_txn, drop_reply and txns
    are other's, and each member has its own fail, fail_next (the next n
    requests get 503), delay (before a request is looked at), put_delay
    (between applying a put and its reply), connections and requests."""

    def __init__(self, share=None):
        self.store = share.store if share else self
        if share is None:
            self.kv = {}          # key -> (value, create_revision, mod_revision)
            self.rev = 10
            self.drop_reply = False
            self.before_txn = None
            self.txns = []
            self.lock = threading.Lock()
        self.fail = False
        self.fail_next = 0
        self.delay = 0
        self.put_delay = 0
        self.connections = 0
        self.requests = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def setup(self):
                BaseHTTPRequestHandler.setup(self)
                outer.connections += 1

            def log_message(self, *args):
                pass

            def reply(self, code, body=b""):
                self.send_response(code)
                if code == 200:
                    self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                outer.requests.append(body)
                if outer.delay:
                    time.sleep(outer.delay)
                try:
                    if outer.fail or outer.fail_next or self.path != "/v3/kv/txn":
                        outer.fail_next = max(0, outer.fail_next - 1)
                        self.reply(503, b'{"error":"etcdserver: no leader"}')
                        return
                    st = outer.store
                    with st.lock:
                        if st.before_txn:
                            st.before_txn(body)
                        st.txns.append(body)
                        reply, dropped = st.apply(body)
                    if dropped:
                        self.reply(503)
                        return
                    if "compare" in body and outer.put_delay:
                        time.sleep(outer.put_delay)
                    self.reply(200, json.dumps(reply).encode())
                except (BrokenPipeError, ConnectionResetError):
                    pass   # the client was killed while waiting, or gave up

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def put(self, key, value):
        self.rev += 1
        old = self.kv.get(key)
        self.kv[key] = (value, old[1] if old else self.rev, self.rev)

    def value(self, key):
        return self.kv[key][0] if key in self.kv else None

    def apply(self, body):
        ok = True
        for c in body.get("compare", []):
            key = base64.b64decode(c["key"]).decode()
            cur = self.kv.get(key)
            if c["target"] == "VALUE":
                ok = ok and cur is not None and cur[0] == base64.b64decode(c["value"]).decode()
            elif c["target"] == "MOD":
                ok = ok and cur is not None and cur[2] == int(c["mod_revision"])
            elif c["target"] == "CREATE":
                ok = ok and (cur[1] if cur else 0) == int(c["create_revision"])
            else:
                raise AssertionError("unexpected compare %r" % c)
        responses, put = [], False
        for op in body.get("success" if ok else "failure", []):
            if "request_range" in op:
                key = base64.b64decode(op["request_range"]["key"]).decode()
                rr = {}
                if key in self.kv:
                    v, cr, mr = self.kv[key]
                    rr = {"kvs": [{"key": op["request_range"]["key"], "value": base64.b64encode(v.encode()).decode(),
                                   "create_revision": str(cr), "mod_revision": str(mr)}], "count": "1"}
                responses.append({"response_range": rr})
            elif "request_put" in op:
                self.put(base64.b64decode(op["request_put"]["key"]).decode(),
                         base64.b64decode(op["request_put"]["value"]).decode())
                responses.append({"response_put": {}})
                put = True
        reply = {"header": {"revision": str(self.rev)}, "responses": responses}
        if ok:
            reply["succeeded"] = True    # like the gateway, false is left out
        dropped = put and self.drop_reply
        if dropped:
            self.drop_reply = False
        return reply, dropped

    @property
    def host(self):
        return "127.0.0.1:%d" % self.server.server_address[1]

    def close(self):
        self.server.shutdown()
        self.server.server_close()


class SilentMember:
    """A member that takes connections and requests and never answers, like
    an etcd whose process hangs after the TLS handshake."""

    def __init__(self):
        self.sock = socket.socket()
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(16)
        self.sock.settimeout(0.1)
        self.conns = []
        self.stop = False
        self.thread = threading.Thread(target=self.serve, daemon=True)
        self.thread.start()

    def serve(self):
        while not self.stop:
            try:
                conn, _ = self.sock.accept()
            except (socket.timeout, OSError):
                continue
            self.conns.append(conn)

    @property
    def connections(self):
        return len(self.conns)

    @property
    def host(self):
        return "127.0.0.1:%d" % self.sock.getsockname()[1]

    def close(self):
        self.stop = True
        self.thread.join()
        self.sock.close()
        for c in self.conns:
            c.close()


def refusing_host():
    """An address on which nothing listens: a connection is refused at once."""
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    host = "127.0.0.1:%d" % s.getsockname()[1]
    s.close()
    return host


def make_certs(d):
    """A CA, a server certificate for 127.0.0.1 and a client certificate in
    d, ECDSA P-256 as synha issues them, made with the openssl command."""
    def run(*args):
        subprocess.run(["openssl"] + list(args), cwd=d, check=True, capture_output=True, timeout=60)
    with open(os.path.join(d, "req.cnf"), "w") as f:
        f.write("[req]\ndistinguished_name=dn\nprompt=no\nx509_extensions=ca\n[dn]\nCN=synha-test-ca\n"
                "[ca]\nbasicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign\n"
                "subjectKeyIdentifier=hash\n")
    key = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes"]
    run("req", "-x509", "-config", "req.cnf", *key, "-keyout", "ca.key", "-out", "ca.crt", "-days", "1")
    for name, ext in (("server", "subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth\n"),
                      ("client", "extendedKeyUsage=clientAuth\n")):
        with open(os.path.join(d, name + ".ext"), "w") as f:
            f.write("basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\n"
                    "authorityKeyIdentifier=keyid\nsubjectKeyIdentifier=hash\n" + ext)
        run("req", "-new", "-config", "req.cnf", "-subj", "/CN=" + name, *key, "-keyout", name + ".key",
            "-out", name + ".csr")
        run("x509", "-req", "-in", name + ".csr", "-CA", "ca.crt", "-CAkey", "ca.key", "-CAcreateserial",
            "-out", name + ".crt", "-days", "1", "-extfile", name + ".ext")


class HookTest(unittest.TestCase):
    def setUp(self):
        self.etcd = FakeEtcd()
        self.addCleanup(self.etcd.close)
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.data = os.path.join(self.tmp.name, "data")
        self.wal = os.path.join(self.data, "pg_wal")
        os.makedirs(self.wal)
        self.cd, _ = controldata_script(os.path.join(self.tmp.name, "bin"), tli=1)
        self.conf = {"scope": SCOPE, "name": NAME, "etcd3": {"hosts": [self.etcd.host]},
                     "postgresql": {"data_dir": self.data}}
        self.etcd.put(LEADER_KEY, NAME)
        self.logs = []
        # This node's timeline as its running Postgres reports it (D49); an
        # exception instance is raised instead.
        self.replay = 1
        self.replay_reads = []

    def counter(self, t, node="node-a", nonce="x"):
        self.etcd.put(COUNTER_KEY, json.dumps({"timeline": t, "node": node, "nonce": nonce, "at": 1}))

    def read_replay(self, left):
        self.replay_reads.append(left)
        if isinstance(self.replay, BaseException):
            raise self.replay
        return self.replay

    def run_hook(self):
        return tl.pre_promote(self.conf, controldata=self.cd, now=lambda: 1797000000, out=self.logs.append,
                              replay_timeline=self.read_replay)

    def on_timeline(self, tli):
        """This node's control file and running Postgres are on tli, which it
        reached with real history files."""
        self.cd, _ = controldata_script(os.path.join(self.tmp.name, "bin-%d" % tli), tli=tli)
        for n in range(2, tli + 1):
            with open(tl.history_path(self.wal, n), "w") as f:
                f.write("%d\t0/%X000000\tno recovery target specified\n" % (n - 1, n))
        self.replay = tli

    def puts(self):
        return [b for b in self.etcd.txns if "compare" in b]

    def reserved(self):
        return json.loads(self.etcd.value(COUNTER_KEY))

    def test_first_reservation(self):
        self.assertEqual(self.run_hook(), 2)
        rec = self.reserved()
        self.assertEqual((rec["timeline"], rec["node"], rec["at"]), (2, NAME, 1797000000))
        self.assertEqual(tl.scan_wal(self.wal), {})
        self.assertIn("reserved timeline 2 for node-b", self.logs[-1])

    def test_skips_a_number_this_node_reserved_before(self):
        # An earlier promotion of node-b reserved 2 and did not happen.
        self.counter(2, node=NAME)
        self.assertEqual(self.run_hook(), 3)
        self.assertEqual(self.reserved()["timeline"], 3)
        self.assertEqual(tl.scan_wal(self.wal), {2: True})
        self.assertEqual(tl.next_timeline(1, set(tl.scan_wal(self.wal))), 3)
        self.assertIn("placeholders for 2", self.logs[-1])
        self.assertEqual(self.replay_reads, [])   # its own reservation is not checked

    def test_skips_a_number_another_node_took_when_accepted(self):
        # tlc1: node-a re-promoted itself on 2 while node-b never saw it; the
        # operator accepted losing node-a's writes (`synha promote --yes`).
        self.counter(2)
        self.accept(2, "node-a")
        self.assertEqual(self.run_hook(), 3)
        self.assertEqual(self.reserved()["timeline"], 3)
        self.assertEqual(tl.scan_wal(self.wal), {2: True})
        self.assertIn("placeholders for 2", self.logs[-1])

    def test_counter_behind_local_files(self):
        with open(tl.history_path(self.wal, 2), "w") as f:
            f.write("1\t0/3000000\tno recovery target specified\n")
        self.counter(1)
        self.assertEqual(self.run_hook(), 3)
        self.assertEqual(tl.scan_wal(self.wal), {2: False})

    # --- another node's newer reservation (D49) ---

    def accept(self, t, node, until=1797000600, rev=None, extra=None):
        """Writes this node's record with an acceptance of the counter's
        current revision (or rev)."""
        acc = {"timeline": t, "counter_revision": rev if rev is not None else self.etcd.kv[COUNTER_KEY][2],
               "at": 1796999900, "until": until}
        if node:
            acc["node"] = node
        rec = {"node": NAME, "mode": "auto", "promote_accepted": acc}
        rec.update(extra or {})
        self.etcd.put(NODE_KEY, json.dumps(rec))

    def test_refuses_another_nodes_newer_reservation(self):
        # Run 5 of the G2 lab: node-a promoted 6 and served; node-b, the old
        # leader on 5, was never rewound onto 6.
        self.on_timeline(5)
        self.counter(6)
        before = self.etcd.kv[COUNTER_KEY]
        with self.assertRaisesRegex(tl.Refused, "the reservation of timeline 6 is above this node's timeline 5, and "
                                    "node-a's promotion reserved it \\(D49\\).*its agent asks Patroni for a failover to "
                                    "it after a wait \\(D53\\), or run `synha promote --yes` on it.*Only if that node is "
                                    "lost: `synha promote --yes` on this node accepts losing those writes") as cm:
            self.run_hook()
        # No `synha rejoin` here: with no leader there is nothing to copy from.
        self.assertNotIn("rejoin", str(cm.exception))
        self.assertEqual(self.etcd.kv[COUNTER_KEY], before)
        self.assertEqual(self.puts(), [])
        self.assertEqual(tl.scan_wal(self.wal), {n: False for n in range(2, 6)})
        self.assertEqual(len(self.replay_reads), 1)
        self.assertLessEqual(self.replay_reads[0], tl.LOCAL_TIMEOUT)

    def test_refuses_across_a_gap(self):
        # The gap case: node-a reserved 7 over a placeholder for 6, so the
        # last line of its 00000007.history names 5 and Patroni's
        # check_timeline sees nothing behind node-b on 5.
        self.on_timeline(5)
        self.counter(7)
        with self.assertRaisesRegex(tl.Refused, "timeline 7 is above this node's timeline 5"):
            self.run_hook()
        self.assertEqual(self.puts(), [])

    def test_allows_another_nodes_reservation_of_its_own_timeline(self):
        # The normal failover: node-b streamed from node-a on 5.
        self.on_timeline(5)
        self.counter(5)
        self.assertEqual(self.run_hook(), 6)
        self.assertEqual(tl.scan_wal(self.wal), {n: False for n in range(2, 6)})

    def test_allows_when_the_control_file_lags(self):
        # The last checkpoint is on 5; Postgres already replays on 6.
        self.on_timeline(6)
        self.cd, _ = controldata_script(os.path.join(self.tmp.name, "bin-lag"), tli=5)
        self.counter(6)
        self.assertEqual(self.run_hook(), 7)
        self.assertEqual(tl.scan_wal(self.wal), {n: False for n in range(2, 7)})

    def test_refuses_a_raise_above_this_nodes_timeline(self):
        self.on_timeline(5)
        self.etcd.put(COUNTER_KEY, json.dumps({"timeline": 6, "seeded_by": "node-a", "at": 1}))
        with self.assertRaisesRegex(tl.Refused, "timeline 6 is above this node's timeline 5, and node-a's agent raised"):
            self.run_hook()
        self.assertEqual(self.puts(), [])

    def test_refuses_when_this_nodes_timeline_cannot_be_read(self):
        self.on_timeline(5)
        self.counter(6)
        self.replay = OSError("connection refused")
        with self.assertRaisesRegex(tl.Refused, "could not be read from its running Postgres \\(IDENTIFY_SYSTEM over a "
                                    "local replication connection: OSError: connection refused\\), and the reservation "
                                    "of timeline 6 \\(node-a's promotion reserved it\\)"):
            self.run_hook()
        self.assertEqual(self.puts(), [])
        self.assertEqual(tl.scan_wal(self.wal), {n: False for n in range(2, 6)})

    def test_a_newer_reservation_made_between_read_and_write_refuses(self):
        self.on_timeline(5)
        self.counter(5)

        def promote(body):
            if "compare" in body and self.etcd.before_txn:
                self.etcd.before_txn = None
                self.counter(6, nonce="y")
        self.etcd.before_txn = promote
        with self.assertRaisesRegex(tl.Refused, "timeline 6 is above this node's timeline 5"):
            self.run_hook()
        self.assertEqual(self.reserved()["nonce"], "y")
        self.assertEqual(len(self.replay_reads), 1)   # read once

    def test_acceptance_lets_one_promotion_through(self):
        self.on_timeline(5)
        self.counter(7)
        self.accept(7, "node-a")
        self.replay = OSError("not asked")
        self.assertEqual(self.run_hook(), 8)
        self.assertEqual(self.reserved()["node"], NAME)
        self.assertEqual(tl.scan_wal(self.wal), {2: False, 3: False, 4: False, 5: False, 6: True, 7: True})
        self.assertTrue(any("`synha promote --yes` accepted promoting over it" in l for l in self.logs), self.logs)
        self.assertEqual(self.replay_reads, [])
        # One-shot: the acceptance stays in the record, but a later
        # reservation of node-a's is not the one it names.
        for n in (6, 7):
            tl.remove_placeholder(self.wal, n)
        self.replay = 5
        self.counter(9)
        with self.assertRaisesRegex(tl.Refused, "timeline 9 is above this node's timeline 5"):
            self.run_hook()

    def test_acceptance_of_another_reservation_refuses(self):
        cases = {
            "another timeline": dict(t=6, node="node-a"),
            "another node": dict(t=7, node="node-c"),
            "a raise": dict(t=7, node=None),
            "another revision": dict(t=7, node="node-a", rev=3),
            "expired": dict(t=7, node="node-a", until=1797000000),
        }
        for name, kw in cases.items():
            with self.subTest(name):
                self.on_timeline(5)
                self.counter(7)
                self.accept(**kw)
                self.replay_reads = []
                with self.assertRaisesRegex(tl.Refused, "timeline 7 is above this node's timeline 5"):
                    self.run_hook()
                self.assertEqual(len(self.replay_reads), 1)

    def test_acceptance_of_a_raise(self):
        self.on_timeline(5)
        self.etcd.put(COUNTER_KEY, json.dumps({"timeline": 6, "seeded_by": "node-a", "at": 1}))
        self.accept(6, None)
        self.assertEqual(self.run_hook(), 7)

    def test_acceptance_keeps_the_hold_check(self):
        self.on_timeline(5)
        self.counter(7)
        self.accept(7, "node-a", extra={"timeline_hold": {"timeline": 5, "leader": "node-a", "epoch": 3}})
        with self.assertRaisesRegex(tl.Refused, "shows a timeline hold"):
            self.run_hook()

    def test_refuses_when_the_leader_key_names_another_node(self):
        self.etcd.put(LEADER_KEY, "node-a")
        self.counter(2)
        with self.assertRaisesRegex(tl.Refused, "names node-a, not this node"):
            self.run_hook()
        self.assertEqual(self.reserved()["timeline"], 2)
        self.assertEqual(os.listdir(self.wal), [])

    def test_refuses_without_leader_key(self):
        del self.etcd.kv[LEADER_KEY]
        with self.assertRaisesRegex(tl.Refused, "names None"):
            self.run_hook()
        self.assertIsNone(self.etcd.value(COUNTER_KEY))

    def test_leader_key_lost_between_read_and_write(self):
        def lose(body):
            if "compare" in body:
                self.etcd.put(LEADER_KEY, "node-a")
        self.etcd.before_txn = lose
        with self.assertRaises(tl.Refused):
            self.run_hook()
        self.assertIsNone(self.etcd.value(COUNTER_KEY))
        self.assertEqual(os.listdir(self.wal), [])

    def test_race_retries_above_the_winner(self):
        # node-c's reservation of 2 is not above node-b's own timeline (an
        # agent's raise to the number node-b streams on, say).
        self.replay = 2
        self.counter(1)
        raced = []

        def race(body):
            if "compare" in body and not raced:
                raced.append(1)
                self.counter(2, node="node-c")
        self.etcd.before_txn = race
        self.assertEqual(self.run_hook(), 3)
        self.assertEqual(self.reserved()["node"], NAME)
        self.assertEqual(tl.scan_wal(self.wal), {2: True})

    def test_lost_reply_is_recognised_by_the_nonce(self):
        self.counter(2, node=NAME)
        self.etcd.drop_reply = True
        self.assertEqual(self.run_hook(), 3)
        self.assertEqual(self.reserved()["timeline"], 3)   # not 4: the landed write was this hook's
        puts = [b for b in self.etcd.txns if "compare" in b]
        self.assertEqual(len(puts), 1)
        self.assertEqual(tl.scan_wal(self.wal), {2: True})

    def test_etcd_down_refuses_without_files(self):
        self.counter(2)
        self.etcd.fail = True
        with self.assertRaisesRegex(tl.Refused, "etcd did not answer: 127.0.0.1:[0-9]+: HTTP 503 .*no leader.*; "
                                    "5 attempts in [0-9.]+ s of the hook's 20 s budget \\(D51\\)"):
            self.run_hook()
        self.assertEqual(os.listdir(self.wal), [])
        self.assertEqual(len(self.logs), 5, self.logs)   # each attempt's failure

    # --- the time the hook needs (D51) ---

    def patch(self, **kw):
        for k, v in kw.items():
            self.addCleanup(setattr, tl, k, getattr(tl, k))
            setattr(tl, k, v)

    def members(self, *hosts):
        self.conf["etcd3"]["hosts"] = list(hosts)

    def test_the_write_reuses_the_reads_connection(self):
        self.assertEqual(self.run_hook(), 2)
        self.assertEqual(len(self.etcd.txns), 2)
        self.assertEqual(self.etcd.connections, 1)

    def test_a_member_that_refuses_is_passed_over_at_once(self):
        # This node's own member is down: the next one is asked at once,
        # not after HEDGE_DELAY, and the write goes to it.
        self.patch(HEDGE_DELAY=30.0)
        self.members(refusing_host(), self.etcd.host)
        t0 = time.monotonic()
        self.assertEqual(self.run_hook(), 2)
        self.assertLess(time.monotonic() - t0, 10)
        self.assertEqual(len(self.puts()), 1)
        self.assertEqual(self.etcd.connections, 1)

    def test_a_silent_member_is_hedged_and_not_asked_to_write(self):
        # This node's own member hangs: after HEDGE_DELAY the next one is
        # asked too, its reply is taken, and the write goes to it, not to
        # the silent one, whose attempt is still waiting.
        self.patch(HEDGE_DELAY=0.2, REQUEST_TIMEOUT=30.0)
        silent = SilentMember()
        self.addCleanup(silent.close)
        self.members(silent.host, self.etcd.host)
        t0 = time.monotonic()
        self.assertEqual(self.run_hook(), 2)
        self.assertLess(time.monotonic() - t0, 10)
        self.assertEqual(silent.connections, 1)
        self.assertEqual(len(self.etcd.requests), 2)
        self.assertEqual(self.etcd.connections, 1)

    def test_a_write_without_an_answer_is_read_back_not_sent_elsewhere(self):
        # The write lands on this node's member, and its reply comes after
        # the request timeout. The hook does not send it to another member;
        # it reads the counter again and finds its nonce.
        self.patch(REQUEST_TIMEOUT=0.5)
        other = FakeEtcd(share=self.etcd)
        self.addCleanup(other.close)
        self.members(self.etcd.host, other.host)
        self.counter(2, node=NAME)
        self.etcd.put_delay = 1.5
        self.assertEqual(self.run_hook(), 3)
        self.assertEqual(len(self.puts()), 1)
        self.assertEqual(self.reserved()["timeline"], 3)
        self.assertEqual([b for b in other.requests if "compare" in b], [])
        self.assertTrue(any("etcd did not answer the reservation of timeline 3 (attempt 1" in l and
                            "no answer within 0.5 s (the write may have been applied); reading the counter again" in l
                            for l in self.logs), self.logs)
        self.assertEqual(tl.scan_wal(self.wal), {2: True})

    def test_a_read_without_an_answer_is_tried_again(self):
        # Before D51 a read that no member answered refused at once.
        self.etcd.fail_next = 1
        self.assertEqual(self.run_hook(), 2)
        self.assertTrue(any("etcd did not answer the read of the reservation (attempt 1" in l for l in self.logs),
                        self.logs)

    def test_the_budget_bounds_the_hook(self):
        # A member that never answers, with a request timeout longer than
        # the budget: the hook refuses at its deadline, with what it got.
        self.patch(MIN_HOOK_BUDGET=1.0, MAX_HOOK_BUDGET=1.0, REQUEST_TIMEOUT=30.0)
        silent = SilentMember()
        self.addCleanup(silent.close)
        self.members(silent.host)
        t0 = time.monotonic()
        with self.assertRaisesRegex(tl.Refused, "etcd did not answer: 127.0.0.1:[0-9]+: no answer before the hook's "
                                    "deadline; 1 attempt in [0-9.]+ s of the hook's 1 s budget \\(D51\\)"):
            self.run_hook()
        self.assertLess(time.monotonic() - t0, 5)
        self.assertEqual(os.listdir(self.wal), [])

    def test_the_budget_comes_from_the_configuration(self):
        self.conf["bootstrap"] = {"dcs": {"ttl": 25, "loop_wait": 10, "retry_timeout": 7}}
        self.etcd.fail = True
        with self.assertRaisesRegex(tl.Refused, "of the hook's 15 s budget"):
            self.run_hook()

    def gateway(self, *hosts):
        gw = tl.Gateway({"hosts": list(hosts)})
        self.addCleanup(gw.close)
        return gw

    def read_body(self):
        return {"success": [{"request_range": {"key": tl.b64(LEADER_KEY)}}]}

    def test_gateway_asks_last_the_members_that_failed(self):
        self.patch(HEDGE_DELAY=0.2, REQUEST_TIMEOUT=30.0)
        silent = SilentMember()
        self.addCleanup(silent.close)
        refusing = refusing_host()
        gw = self.gateway(refusing, silent.host, self.etcd.host)
        reply = gw.read(self.read_body(), time.monotonic() + 10)
        self.assertEqual(tl.range_result(reply, 0)[0], NAME)
        # Refused at once, then silent while the third answered.
        self.assertEqual((gw.cur, gw.failed, gw.order()), (2, {0, 1}, [2, 0, 1]))
        # The next request goes to the one that answered, on its connection.
        gw.read(self.read_body(), time.monotonic() + 10)
        self.assertEqual((silent.connections, self.etcd.connections), (1, 1))

    def test_gateway_write_moves_on_only_when_not_sent(self):
        other = FakeEtcd(share=self.etcd)
        self.addCleanup(other.close)
        body = {"success": [{"request_put": {"key": tl.b64("/k"), "value": tl.b64("v")}}]}
        gw = self.gateway(refusing_host(), self.etcd.host, other.host)
        self.assertIn("succeeded", gw.write(body, time.monotonic() + 10))
        self.assertEqual((gw.cur, gw.failed), (1, {0}))
        # A member that answers with an error may have applied the write:
        # no other member is asked.
        self.etcd.fail = True
        with self.assertRaisesRegex(tl.Unanswered, "HTTP 503 .*\\(the write may have been applied\\)"):
            gw.write(body, time.monotonic() + 10)
        self.assertEqual(other.requests, [])
        # A read is asked of the next member at once.
        reply = gw.read(self.read_body(), time.monotonic() + 10)
        self.assertEqual((tl.range_result(reply, 0)[0], gw.cur), (NAME, 2))
        # No member at all: Unanswered with each member's error.
        gw = self.gateway(refusing_host(), refusing_host())
        with self.assertRaisesRegex(tl.Unanswered, "^127.0.0.1:[0-9]+: could not connect within 3.0 s: .*; "
                                    "127.0.0.1:[0-9]+: could not connect within 3.0 s: "):
            gw.write(body, time.monotonic() + 10)
        with self.assertRaisesRegex(tl.Unanswered, "^no time left$"):
            gw.read(body, time.monotonic())

    @unittest.skipUnless(shutil.which("openssl"), "no openssl")
    def test_over_tls_with_a_client_certificate(self):
        # As synha renders etcd3: https, the cluster CA, a client
        # certificate; the write reuses the read's TLS connection.
        import ssl
        d = os.path.join(self.tmp.name, "tls")
        os.makedirs(d)
        make_certs(d)
        sctx = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH, cafile=os.path.join(d, "ca.crt"))
        sctx.load_cert_chain(os.path.join(d, "server.crt"), os.path.join(d, "server.key"))
        sctx.verify_mode = ssl.CERT_REQUIRED
        self.etcd.server.socket = sctx.wrap_socket(self.etcd.server.socket, server_side=True)
        self.conf["etcd3"].update(protocol="https", cacert=os.path.join(d, "ca.crt"),
                                  cert=os.path.join(d, "client.crt"), key=os.path.join(d, "client.key"))
        self.assertEqual(self.run_hook(), 2)
        self.assertEqual(self.etcd.connections, 1)
        # Without the client certificate the member refuses the handshake.
        self.conf["etcd3"].pop("cert")
        self.conf["etcd3"].pop("key")
        self.etcd.put(LEADER_KEY, NAME)
        with self.assertRaisesRegex(tl.Refused, "etcd did not answer: 127.0.0.1:[0-9]+: "):
            self.run_hook()

    def hold_record(self, hold=True):
        rec = {"node": NAME, "mode": "auto", "led": {"timeline": 2, "epoch": 4}}
        if hold:
            rec["timeline_hold"] = {"timeline": 2, "leader": "node-a", "epoch": 5}
        self.etcd.put(NODE_KEY, json.dumps(rec))

    def test_refuses_while_this_nodes_record_shows_a_hold(self):
        self.counter(2)
        self.hold_record()
        with self.assertRaisesRegex(tl.Refused, "shows a timeline hold \\(D45\\): it led on timeline 2, and Patroni then "
                                    "made it a replica of node-a"):
            self.run_hook()
        self.assertEqual(self.reserved()["timeline"], 2)
        self.assertEqual(os.listdir(self.wal), [])

    def test_another_nodes_hold_does_not_block(self):
        self.etcd.put("/synha/synha/nodes/node-a", json.dumps({"node": "node-a", "timeline_hold": {"timeline": 2}}))
        self.assertEqual(self.run_hook(), 2)

    def test_a_record_without_a_hold_does_not_block(self):
        self.hold_record(hold=False)
        self.assertEqual(self.run_hook(), 2)
        # The write compared the record's revision.
        cmps = [c for c in self.etcd.txns[-1]["compare"] if base64.b64decode(c["key"]).decode() == NODE_KEY]
        self.assertEqual([(c["target"], c["mod_revision"]) for c in cmps], [("MOD", str(self.etcd.kv[NODE_KEY][2]))])

    def test_a_missing_record_does_not_block(self):
        self.assertEqual(self.run_hook(), 2)
        cmps = [c for c in self.etcd.txns[-1]["compare"] if base64.b64decode(c["key"]).decode() == NODE_KEY]
        self.assertEqual([(c["target"], c["create_revision"]) for c in cmps], [("CREATE", "0")])

    def test_an_unreadable_record_does_not_block(self):
        self.etcd.put(NODE_KEY, "garbage")
        self.assertEqual(self.run_hook(), 2)
        self.assertTrue(any("is not taken as a timeline hold" in l for l in self.logs))

    def test_a_hold_published_between_read_and_write_refuses(self):
        self.hold_record(hold=False)

        def publish(body):
            if "compare" in body and self.etcd.before_txn:
                self.etcd.before_txn = None
                self.hold_record()
        self.etcd.before_txn = publish
        with self.assertRaisesRegex(tl.Refused, "shows a timeline hold"):
            self.run_hook()
        self.assertIsNone(self.etcd.value(COUNTER_KEY))
        self.assertEqual(os.listdir(self.wal), [])

    def test_unreadable_counter_is_overwritten(self):
        self.etcd.put(COUNTER_KEY, "garbage")
        self.assertEqual(self.run_hook(), 2)
        self.assertEqual(self.reserved()["timeline"], 2)
        self.assertTrue(any("unreadable value" in l for l in self.logs))

    def test_terminated_while_writing_removes_the_placeholders(self):
        self.counter(4, node=NAME)
        orig = tl.write_placeholder
        n = []

        def write_then_term(wal, tli):
            ok = orig(wal, tli)
            n.append(tli)
            if len(n) == 2:
                raise tl.Terminated()
            return ok
        tl.write_placeholder = write_then_term
        try:
            with self.assertRaises(tl.Terminated):
                self.run_hook()
        finally:
            tl.write_placeholder = orig
        self.assertEqual(n, [2, 3])
        self.assertEqual(os.listdir(self.wal), [])
        self.assertEqual(self.reserved()["timeline"], 5)   # burnt: the next promotion skips it

    def test_a_history_file_appearing_meanwhile_moves_the_reservation_up(self):
        self.counter(2, node=NAME)
        orig = tl.write_placeholder
        done = []

        def write_and_fetch(wal, tli):
            ok = orig(wal, tli)
            if not done:
                done.append(1)
                with open(tl.history_path(wal, 3), "w") as f:   # as a walreceiver fetch would
                    f.write("1\t0/3000000\tno recovery target specified\n")
            return ok
        tl.write_placeholder = write_and_fetch
        try:
            self.assertEqual(self.run_hook(), 4)
        finally:
            tl.write_placeholder = orig
        self.assertEqual(self.reserved()["timeline"], 4)
        self.assertEqual(tl.next_timeline(1, set(tl.scan_wal(self.wal))), 4)

    def test_refuses_when_pg_controldata_fails(self):
        self.cd, _ = controldata_script(os.path.join(self.tmp.name, "bin2"), tli=1, fail=True)
        with self.assertRaises(RuntimeError):
            self.run_hook()
        self.assertIsNone(self.etcd.value(COUNTER_KEY))

    def test_main_exit_codes_and_sigterm(self):
        """The hook as Patroni runs it: a process whose exit code decides the
        promotion; SIGTERM (Patroni lost the lock) ends it with 1."""
        try:
            import yaml  # noqa: F401
        except ImportError:
            self.skipTest("no PyYAML")
        conf_path = os.path.join(self.tmp.name, "patroni.yml")
        with open(conf_path, "w") as f:
            json.dump(self.conf, f)   # JSON is YAML
        env = dict(os.environ, PATH=os.path.dirname(self.cd) + os.pathsep + os.environ.get("PATH", ""))
        cmd = [sys.executable, "-I", os.path.join(HERE, "synha_timeline.py"), "pre-promote", conf_path]
        r = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=30)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("reserved timeline 2", r.stderr)

        self.etcd.put(LEADER_KEY, "node-a")
        r = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=30)
        self.assertEqual(r.returncode, 1)
        self.assertIn("promotion refused: Patroni's leader key", r.stderr)

        # Another node's newer reservation: the process reads this node's
        # timeline from Postgres, which this configuration does not name
        # (no postgresql.listen), and refuses (D49).
        self.etcd.put(LEADER_KEY, NAME)
        self.counter(9)
        r = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=30)
        self.assertEqual(r.returncode, 1)
        self.assertIn("promotion refused: this node's timeline could not be read from its running Postgres", r.stderr)

        self.counter(9, node=NAME)
        self.etcd.delay = 2
        p = subprocess.Popen(cmd, env=env, stderr=subprocess.PIPE, text=True)
        time.sleep(0.8)
        p.send_signal(signal.SIGTERM)
        _, err = p.communicate(timeout=30)
        self.assertEqual(p.returncode, 1, err)
        self.assertIn("stopped by SIGTERM", err)


# --- the wrapper ---------------------------------------------------------------

# A shell script, so that neither Python nor anything else in it changes the
# ignored signals it inherits; /proc/$$/environ is the environment it was
# started with. (argv[0] does not survive a #! interpreter: the in-process
# test checks it.)
FAKE_POSTGRES = r"""#!/bin/sh
printf 'pid=%s\n' "$$"
grep '^SigIgn:' /proc/$$/status | sed 's/^SigIgn:[[:space:]]*/sigign=/'
printf 'args='; for a in "$@"; do printf '%s\037' "$a"; done; printf '\n'
printf 'env='; tr '\000' '\036' < /proc/$$/environ; printf '\n'
case " $* " in *" --read-stdin "*) printf 'stdin='; cat | tr '\n' '\035'; printf '\n';; esac
"""


def parse_fake(out):
    rep = {}
    for line in out.decode().split("\n"):   # not splitlines: it also splits at \x1c to \x1e
        if not line:
            continue
        k, _, v = line.partition("=")
        rep[k] = v
    rep["args"] = rep["args"].split("\037")[:-1]
    rep["env"] = rep["env"].replace("\036", "\0")
    rep["stdin"] = rep.get("stdin", "").replace("\035", "\n")
    rep["pid"] = int(rep["pid"])
    return rep


class WrapperTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        lib = os.path.join(self.tmp.name, "lib")
        bin_dir = os.path.join(self.tmp.name, "pgbin")
        os.makedirs(lib)
        self.wrapper = os.path.join(lib, "postgres")
        shutil.copy(os.path.join(HERE, "synha-postgres.py"), self.wrapper)
        shutil.copy(os.path.join(HERE, "synha_timeline.py"), lib)
        self.real = os.path.join(bin_dir, "postgres")
        os.makedirs(bin_dir)
        with open(self.real, "w") as f:
            f.write(FAKE_POSTGRES)
        os.chmod(self.real, 0o755)
        with open(os.path.join(lib, "postgres.path"), "w") as f:
            f.write(self.real + "\n")
        self.cd_log = controldata_script(bin_dir, tli=1)[1]
        self.data = os.path.join(self.tmp.name, "data")
        self.wal = os.path.join(self.data, "pg_wal")
        os.makedirs(self.wal)
        self.env = {"PATH": "/usr/bin:/bin", "LANG": "C", "PGDATA": self.data, "ODD": "a=b\tc"}

    def run_wrapper(self, *args, stdin=None):
        p = subprocess.Popen([sys.executable, "-I", self.wrapper] + list(args), env=self.env,
                             stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        out, err = p.communicate(stdin, timeout=30)
        self.assertEqual(p.returncode, 0, err)
        rep = parse_fake(out)
        rep["popen_pid"] = p.pid
        return rep, err.decode()

    def direct(self, *args):
        p = subprocess.run([self.real] + list(args), env=self.env, capture_output=True, timeout=30)
        return parse_fake(p.stdout)

    def expected_env(self):
        return "".join("%s=%s\0" % kv for kv in self.env.items())

    def test_version_is_passed_through_unchanged(self):
        rep, err = self.run_wrapper("--version")
        self.assertEqual(rep["args"], ["--version"])
        self.assertEqual(rep["pid"], rep["popen_pid"])            # exec, no child
        self.assertEqual(rep["env"], self.expected_env())          # LANG=C: no LC_CTYPE added
        self.assertEqual(rep["sigign"], self.direct("--version")["sigign"])
        self.assertEqual(err, "")
        self.assertEqual(calls(self.cd_log), [])

    def test_exec_arguments_in_process(self):
        """argv[0] is the real binary: Postgres finds its share and library
        directories from it."""
        import importlib.machinery
        import importlib.util
        loader = importlib.machinery.SourceFileLoader("synha_postgres", self.wrapper)
        w = importlib.util.module_from_spec(importlib.util.spec_from_loader("synha_postgres", loader))
        loader.exec_module(w)
        got = []
        orig = (w.os.execv, w.os.execve, sys.argv)
        self.addCleanup(sys.path.__setitem__, slice(None), list(sys.path))
        w.os.execv = lambda path, argv: got.append((path, argv, None))
        w.os.execve = lambda path, argv, env: got.append((path, argv, env))
        sys.argv = [self.wrapper, "-D", self.data, "--port=5432"]
        try:
            w.main()
        finally:
            w.os.execv, w.os.execve, sys.argv = orig
        self.assertEqual(len(got), 1)
        path, argv, env = got[0]
        self.assertEqual(path, self.real)
        self.assertEqual(argv, [self.real, "-D", self.data, "--port=5432"])
        self.assertEqual(env, None if env is None else w.original_environ())

    def test_stdin_and_stdout_pass_through(self):
        rep, _ = self.run_wrapper("--describe-config", "--read-stdin", stdin=b"from patroni\n")
        self.assertEqual(rep["stdin"], "from patroni\n")

    def test_start_removes_a_trailing_placeholder(self):
        tl.write_placeholder(self.wal, 2)
        args = ["-D", self.data, "--config-file=%s/postgresql.conf" % self.data, "--port=5432"]
        rep, err = self.run_wrapper(*args)
        self.assertEqual(rep["args"], args)
        self.assertEqual(rep["pid"], rep["popen_pid"])
        self.assertEqual(rep["env"], self.expected_env())
        self.assertEqual(tl.scan_wal(self.wal), {})
        self.assertIn("removed timeline placeholders on top of the history chain before the start: 2", err)

    def test_other_calls_leave_placeholders(self):
        tl.write_placeholder(self.wal, 2)
        for args in (["--single", "-D", self.data, "postgres"], ["-D", self.data, "-C", "data_directory"]):
            with self.subTest(args=args):
                rep, err = self.run_wrapper(*args)
                self.assertEqual(rep["args"], args)
                self.assertEqual(tl.scan_wal(self.wal), {2: True})
        self.assertEqual(calls(self.cd_log), [])

    def test_fails_open(self):
        tl.write_placeholder(self.wal, 2)
        controldata_script(os.path.dirname(self.real), tli=1, fail=True)
        rep, err = self.run_wrapper("-D", self.data)
        self.assertEqual(rep["args"], ["-D", self.data])
        self.assertEqual(rep["pid"], rep["popen_pid"])
        self.assertIn("timeline placeholder cleanup failed (RuntimeError", err)
        self.assertIn("starting postgres anyway", err)
        self.assertEqual(tl.scan_wal(self.wal), {2: True})

    def test_fails_open_without_the_module(self):
        os.unlink(os.path.join(os.path.dirname(self.wrapper), "synha_timeline.py"))
        rep, err = self.run_wrapper("-D", self.data)
        self.assertEqual(rep["args"], ["-D", self.data])
        self.assertIn("cleanup failed (ModuleNotFoundError", err)

    def test_no_data_directory_yet(self):
        rep, err = self.run_wrapper("-D", os.path.join(self.tmp.name, "missing"))
        self.assertEqual(rep["args"], ["-D", os.path.join(self.tmp.name, "missing")])
        self.assertEqual(err, "")


if __name__ == "__main__":
    unittest.main()
