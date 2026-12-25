"""Unit tests of synha-guard.py against a fake etcd gateway and fake data
directories. Run with: python3 -I guard_test.py (needs PyYAML). The Go test
internal/patroni/guard_script_test.go runs it as part of `go test`."""

import sys
sys.dont_write_bytecode = True

import base64
import importlib.util
import json
import os
import signal
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
GUARD_PATH = os.path.join(HERE, "synha-guard.py")

spec = importlib.util.spec_from_file_location("synha_guard", GUARD_PATH)
guard = importlib.util.module_from_spec(spec)
spec.loader.exec_module(guard)
timeline = guard.synha_timeline
import yaml  # noqa: E402  (the guard needs it too)

SCOPE, NAME = "synha", "vps"
INIT_KEY = "/service/synha/initialize"
DESIG_KEY = "/synha/synha/bootstrap"
LEADER_KEY = "/service/synha/leader"
SYSID = "7301234567890123456"


class FakeEtcd:
    def __init__(self):
        self.kv = {}
        self.fail = False
        # raw, when set, is sent as the body of a 200 reply instead of a
        # well-formed txn response.
        self.raw = None
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                if outer.fail or self.path != "/v3/kv/txn":
                    self.send_response(503)
                    self.end_headers()
                    self.wfile.write(b'{"error":"etcdserver: no leader"}')
                    return
                if outer.raw is not None:
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(outer.raw)
                    return
                responses = []
                for op in body["success"]:
                    key = base64.b64decode(op["request_range"]["key"]).decode()
                    rr = {}
                    if key in outer.kv:
                        rr = {"kvs": [{"key": op["request_range"]["key"],
                                       "value": base64.b64encode(outer.kv[key].encode()).decode()}], "count": "1"}
                    responses.append({"response_range": rr})
                out = json.dumps({"header": {}, "succeeded": True, "responses": responses}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(out)

        self.server = HTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    @property
    def host(self):
        return "127.0.0.1:%d" % self.server.server_address[1]

    def close(self):
        self.server.shutdown()
        self.server.server_close()


def designate(mode, node=NAME, sysid=SYSID, expires_in=3600):
    return json.dumps({"node": node, "mode": mode, "sysid": sysid if mode in ("adopt", "restore") else "",
                       "expires_unix": int(time.time() + expires_in)})


class GuardTest(unittest.TestCase):
    def setUp(self):
        self.etcd = FakeEtcd()
        self.tmp = tempfile.TemporaryDirectory()
        self.data = os.path.join(self.tmp.name, "data")
        os.mkdir(self.data, 0o700)
        conf = {"scope": SCOPE, "name": NAME, "etcd3": {"hosts": [self.etcd.host]}}
        self.conf_path = os.path.join(self.tmp.name, "patroni.yml")
        with open(self.conf_path, "w") as f:
            json.dump(conf, f)  # JSON is YAML
        self.client = guard.Etcd(conf)
        self.keys = (INIT_KEY, DESIG_KEY, LEADER_KEY)

    def tearDown(self):
        self.etcd.close()
        self.tmp.cleanup()

    def make_data(self, sysid=SYSID, standby=False):
        os.makedirs(os.path.join(self.data, "global"), exist_ok=True)
        with open(os.path.join(self.data, "global", "pg_control"), "wb") as f:
            f.write(struct.pack("=Q", int(sysid)) + b"\0" * 64)
        with open(os.path.join(self.data, "PG_VERSION"), "w") as f:
            f.write("17\n")
        if standby:
            open(os.path.join(self.data, "standby.signal"), "w").close()

    def decide(self):
        return guard.decide(self.client, self.keys, NAME, self.data)

    def assertWaits(self, *fragments):
        start, msg = self.decide()
        self.assertFalse(start, msg)
        for f in fragments:
            self.assertIn(f, msg)
        return msg

    def assertStarts(self, *fragments):
        start, msg = self.decide()
        self.assertTrue(start, msg)
        for f in fragments:
            self.assertIn(f, msg)
        return msg

    # --- C1: the standby of a manual cluster with an empty etcd -------------

    def test_replica_with_empty_etcd_waits(self):
        self.make_data(standby=True)
        self.assertWaits("no node is designated", "synha auto bootstrap adopt")

    def test_primary_data_without_designation_waits(self):
        self.make_data()
        self.assertWaits("no node is designated")

    def test_empty_dir_without_designation_waits(self):
        self.assertWaits("no node is designated")

    def test_designation_for_another_node_waits(self):
        self.make_data(standby=True)
        self.etcd.kv[DESIG_KEY] = designate("adopt", node="home")
        self.assertWaits("home is designated to adopt")

    def test_designated_standby_refuses_to_adopt(self):
        self.make_data(standby=True)
        self.etcd.kv[DESIG_KEY] = designate("adopt")
        self.assertWaits("standby", "standby.signal")

    def test_designated_recovery_signal_refuses(self):
        self.make_data()
        open(os.path.join(self.data, "recovery.signal"), "w").close()
        self.etcd.kv[DESIG_KEY] = designate("adopt")
        self.assertWaits("recovery.signal")

    def test_designated_primary_adopts(self):
        self.make_data()
        self.etcd.kv[DESIG_KEY] = designate("adopt")
        self.assertStarts("adopt", SYSID)

    def test_adopt_sysid_mismatch_waits(self):
        self.make_data(sysid="7300000000000000001")
        self.etcd.kv[DESIG_KEY] = designate("adopt")
        self.assertWaits("system identifier " + SYSID, "7300000000000000001")

    def test_adopt_without_sysid_waits(self):
        self.make_data()
        self.etcd.kv[DESIG_KEY] = designate("adopt", sysid="")
        self.assertWaits("(none)")

    def test_expired_designation_waits(self):
        self.make_data()
        self.etcd.kv[DESIG_KEY] = designate("adopt", expires_in=-1)
        self.assertWaits("expired")

    def test_unreadable_designation_waits(self):
        self.make_data()
        self.etcd.kv[DESIG_KEY] = "not json"
        self.assertWaits("unreadable")

    def test_restore_from_standby_data_starts(self):
        self.make_data(standby=True)
        self.etcd.kv[DESIG_KEY] = designate("restore")
        self.assertStarts("restore", SYSID)

    def test_restore_sysid_mismatch_waits(self):
        self.make_data(sysid="7300000000000000001", standby=True)
        self.etcd.kv[DESIG_KEY] = designate("restore")
        self.assertWaits("7300000000000000001")

    def test_restore_on_empty_dir_waits(self):
        self.etcd.kv[DESIG_KEY] = designate("restore")
        self.assertWaits("empty")

    def test_restore_for_another_node_waits(self):
        self.make_data(standby=True)
        self.etcd.kv[DESIG_KEY] = designate("restore", node="home")
        self.assertWaits("home is designated to restore")

    def test_new_on_empty_dir_starts(self):
        self.etcd.kv[DESIG_KEY] = designate("new")
        self.assertStarts("initdb")

    def test_new_on_existing_data_waits(self):
        self.make_data()
        self.etcd.kv[DESIG_KEY] = designate("new")
        self.assertWaits("not empty")

    def test_hidden_files_count_as_empty(self):
        open(os.path.join(self.data, ".keep"), "w").close()
        os.mkdir(os.path.join(self.data, "lost+found"))
        self.etcd.kv[DESIG_KEY] = designate("new")
        self.assertStarts("initdb")

    # --- the cluster exists in etcd ----------------------------------------

    def test_existing_cluster_and_empty_dir_starts(self):
        self.etcd.kv[INIT_KEY] = SYSID
        self.assertStarts("clones")

    def test_existing_cluster_and_matching_replica_starts(self):
        self.make_data(standby=True)
        self.etcd.kv[INIT_KEY] = SYSID
        self.assertStarts("belongs to")

    def test_existing_cluster_and_other_database_waits(self):
        self.make_data(sysid="7300000000000000001")
        self.etcd.kv[INIT_KEY] = SYSID
        self.assertWaits("not part of this cluster")

    def test_designation_ignored_once_cluster_exists(self):
        self.make_data(sysid="7300000000000000001")
        self.etcd.kv[INIT_KEY] = SYSID
        self.etcd.kv[DESIG_KEY] = designate("adopt", sysid="7300000000000000001")
        self.assertWaits("not part of this cluster")

    def test_initialize_in_progress_waits_without_designation(self):
        self.make_data(standby=True)
        self.etcd.kv[INIT_KEY] = ""
        self.assertWaits("not a system identifier")

    # --- a restore designated another node (the deg15 race) -------------------

    def test_restore_of_another_node_waits_for_its_lock(self):
        # The designated node's Patroni took the initialize key, but its crash
        # recovery has not finished: nobody holds the lock yet.
        self.make_data(standby=True)
        self.etcd.kv[INIT_KEY] = SYSID
        self.etcd.kv[DESIG_KEY] = designate("restore", node="other")
        self.assertWaits("other is designated to restore it", "nobody holds the leader lock",
                         "cannot take the lock first", "the designation expires")

    def test_restore_of_another_node_waits_while_a_third_holds_the_lock(self):
        self.make_data(standby=True)
        self.etcd.kv[INIT_KEY] = SYSID
        self.etcd.kv[DESIG_KEY] = designate("restore", node="other")
        self.etcd.kv[LEADER_KEY] = "third"
        self.assertWaits("the leader key names third")

    def test_restore_of_another_node_starts_once_it_leads(self):
        self.make_data(standby=True)
        self.etcd.kv[INIT_KEY] = SYSID
        self.etcd.kv[DESIG_KEY] = designate("restore", node="other")
        self.etcd.kv[LEADER_KEY] = "other"
        msg = self.assertStarts("which this data directory belongs to")
        self.assertNotIn("expired", msg)

    def test_restore_wait_applies_to_an_empty_data_dir(self):
        # Harmless there (Patroni would wait for a leader to clone from), and
        # one rule is simpler to reason about.
        self.etcd.kv[INIT_KEY] = SYSID
        self.etcd.kv[DESIG_KEY] = designate("restore", node="other")
        self.assertWaits("other is designated to restore it")
        self.etcd.kv[LEADER_KEY] = "other"
        self.assertStarts("Patroni clones it from the leader")

    def test_expired_restore_of_another_node_starts_and_says_so(self):
        self.make_data(standby=True)
        self.etcd.kv[INIT_KEY] = SYSID
        self.etcd.kv[DESIG_KEY] = designate("restore", node="other", expires_in=-60)
        self.assertStarts("restore designation of other expired", "nobody holds the leader lock",
                          "never took the lock", "usual rule", "which this data directory belongs to")

    def test_restore_designating_this_node_again_ends_the_wait(self):
        # `synha auto bootstrap restore` run here replaces the other node's
        # designation: the usual rule applies (the cluster exists).
        self.make_data(standby=True)
        self.etcd.kv[INIT_KEY] = SYSID
        self.etcd.kv[DESIG_KEY] = designate("restore", node=NAME)
        self.assertStarts("which this data directory belongs to")

    def test_cluster_without_any_designation_starts_without_a_leader(self):
        # A normal start (a restart long after a restore, whose designation
        # the agents removed, or any restart of a running cluster during a
        # failover) never waits for the leader key.
        self.make_data(standby=True)
        self.etcd.kv[INIT_KEY] = SYSID
        self.assertStarts("which this data directory belongs to")

    def test_other_designations_do_not_wait_for_a_leader(self):
        # Only restore: adopt and new are spent once the cluster exists (the
        # migration starts the other node's Patroni after the leader serves).
        for mode in ("adopt", "new"):
            self.make_data(standby=True)
            self.etcd.kv[INIT_KEY] = SYSID
            self.etcd.kv[DESIG_KEY] = designate(mode, node="other")
            self.assertStarts("which this data directory belongs to")

    def test_restore_wait_with_unreadable_store_waits_for_the_store(self):
        self.make_data(standby=True)
        self.etcd.kv[INIT_KEY] = SYSID
        self.etcd.kv[DESIG_KEY] = designate("restore", node="other")
        self.etcd.fail = True
        self.assertWaits("cannot read the cluster state")

    def test_other_database_wins_over_the_restore_wait(self):
        self.make_data(sysid="7300000000000000001")
        self.etcd.kv[INIT_KEY] = SYSID
        self.etcd.kv[DESIG_KEY] = designate("restore", node="other")
        self.assertWaits("not part of this cluster")

    def test_guard_waits_then_starts_when_the_designated_node_leads(self):
        self.make_data(standby=True)
        self.etcd.kv[INIT_KEY] = SYSID
        self.etcd.kv[DESIG_KEY] = designate("restore", node="other")
        guard.POLL_SECONDS = 0.1
        timer = threading.Timer(0.5, lambda: self.etcd.kv.__setitem__(LEADER_KEY, "other"))
        timer.start()
        try:
            ran = []
            orig_exec = guard.os.execvp
            guard.os.execvp = lambda f, args: ran.append(args)
            try:
                t0 = time.time()
                guard.main(["guard", self.conf_path, self.data, "patroni", "x"])
                waited = time.time() - t0
            finally:
                guard.os.execvp = orig_exec
                guard.POLL_SECONDS = 5
        finally:
            timer.cancel()
        self.assertEqual(ran, [["patroni", "x"]])
        self.assertGreaterEqual(waited, 0.4)

    # --- a stale postmaster.pid -----------------------------------------------

    def fake_proc(self, procs):
        """A fake /proc: {pid: (comm, argv, cwd or None)}."""
        root = os.path.join(self.tmp.name, "proc")
        os.makedirs(root, exist_ok=True)
        for pid, (comm, argv, cwd) in procs.items():
            d = os.path.join(root, str(pid))
            os.makedirs(d)
            with open(os.path.join(d, "comm"), "w") as f:
                f.write(comm + "\n")
            with open(os.path.join(d, "cmdline"), "wb") as f:
                f.write(b"".join(a.encode() + b"\0" for a in argv))
            if cwd is not None:
                os.symlink(cwd, os.path.join(d, "cwd"))
        os.makedirs(os.path.join(root, "self"), exist_ok=True)
        return root

    def write_pid(self, pid=59, started=1797088828):
        with open(os.path.join(self.data, "postmaster.pid"), "w") as f:
            f.write("%d\n%s\n%d\n5432\n/var/run/postgresql\n*\n  0  0\nready   \n" % (pid, self.data, started))

    def remove_pid(self, procs, main_process=True):
        self.make_data()
        self.write_pid()
        proc = self.fake_proc(procs)
        err = []
        orig = guard.log
        guard.log = err.append
        try:
            removed = guard.remove_stale_pid(self.data, proc=proc, main_process=main_process)
        finally:
            guard.log = orig
        return removed, os.path.exists(os.path.join(self.data, "postmaster.pid")), "\n".join(err)

    def test_stale_pid_removed_when_the_pid_is_reused(self):
        # deg15: PID 59 belonged to a process of the new container instance.
        removed, still, log = self.remove_pid({
            1: ("patroni", ["/opt/patroni/bin/python3", "/opt/patroni/bin/patroni"], "/"),
            52: ("sh", ["sh", "-c", "probe", "sh", self.data], "/"),
            59: ("python3", ["/opt/patroni/bin/python3", "-c", "from multiprocessing.resource_tracker import main"], "/"),
        })
        self.assertTrue(removed, log)
        self.assertFalse(still)
        self.assertIn("PID 59, started 2026-12-12T15:20:28Z", log)
        self.assertIn("it is now python3: /opt/patroni/bin/python3 -c from multiprocessing", log)

    def test_stale_pid_removed_when_the_pid_is_free(self):
        removed, still, log = self.remove_pid({1: ("python3", ["python3", "guard"], "/")})
        self.assertTrue(removed, log)
        self.assertIn("no process has that PID now", log)

    def test_pid_kept_when_a_postgres_runs(self):
        for procs in (
            {77: ("postgres", ["postgres", "--single", "-F"], None)},  # cwd unreadable: the name decides
            {77: ("postmaster", ["postmaster"], None)},
            {77: ("ld-musl", ["/usr/local/bin/postgres", "-D", None], None)},
            {77: ("sh", ["pg_ctl", "--pgdata=X"], None)},
            {77: ("perl", ["perl"], "IN_DATA")},
        ):
            with self.subTest(procs=procs):
                self.tearDown()
                self.setUp()
                procs = {pid: (comm, [self.data if a is None else a.replace("X", self.data) for a in argv],
                               self.data if cwd == "IN_DATA" else cwd)
                         for pid, (comm, argv, cwd) in procs.items()}
                removed, still, log = self.remove_pid(procs)
                self.assertFalse(removed, log)
                self.assertTrue(still)
                self.assertIn("processes that may use the data directory run: 77", log)

    def test_pid_kept_unless_main_process(self):
        removed, still, log = self.remove_pid({}, main_process=False)
        self.assertFalse(removed)
        self.assertTrue(still)
        self.assertIn("not the container's main process", log)

    def test_no_pid_file_is_nothing_to_do(self):
        self.make_data()
        self.assertFalse(guard.remove_stale_pid(self.data, proc=self.fake_proc({}), main_process=True))

    def test_execs_without_removing_pid_when_not_pid1(self):
        # As a child process (here, and under `--init`) the guard never
        # removes the file.
        self.make_data()
        self.write_pid()
        self.etcd.kv[INIT_KEY] = SYSID
        r = self.run_guard(sys.executable, "-c", "print('patroni ran')")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertTrue(os.path.exists(os.path.join(self.data, "postmaster.pid")))
        self.assertIn("not the container's main process", r.stderr)

    # --- stale Unix sockets and their lock files -------------------------------

    def make_sockets(self, pid=68, started=1797120627, port=5432):
        d = os.path.join(self.tmp.name, "run-postgresql")
        os.makedirs(d, exist_ok=True)
        with open(os.path.join(d, ".s.PGSQL.%d.lock" % port), "w") as f:
            f.write("%d\n%s\n%d\n%d\n/var/run/postgresql\n*\n  0  0\nready   \n" % (pid, self.data, started, port))
        with open(os.path.join(d, ".s.PGSQL.%d" % port), "w"):
            pass  # stands for the socket
        with open(os.path.join(d, "other-file"), "w"):
            pass
        return d

    def remove_sockets(self, procs, main_process=True, dirs=None):
        self.make_data()
        d = self.make_sockets()
        proc = self.fake_proc(procs)
        err = []
        orig = guard.log
        guard.log = err.append
        try:
            removed = guard.remove_stale_sockets(dirs or [d], self.data, proc=proc, main_process=main_process)
        finally:
            guard.log = orig
        return removed, sorted(os.listdir(d)), "\n".join(err)

    def test_stale_socket_lock_removed_when_the_pid_is_free(self):
        removed, left, log = self.remove_sockets({1: ("python3", ["python3", "guard"], "/")})
        self.assertEqual(len(removed), 2, log)
        self.assertEqual(left, ["other-file"])
        self.assertIn("removed a stale socket lock file", log)
        self.assertIn("PID 68, started 2026-12-13T00:10:27Z; no process has that PID now", log)
        self.assertIn("removed a stale Unix socket", log)

    def test_stale_socket_lock_removed_when_the_pid_is_reused(self):
        # auto7: PID 68 belonged to a process of the new container instance
        # that is not a Postgres.
        removed, left, log = self.remove_sockets({
            1: ("patroni", ["/opt/patroni/bin/python3", "/opt/patroni/bin/patroni"], "/"),
            68: ("sh", ["sh", "-c", "probe", "sh", "/var/lib/postgresql/data"], "/"),
        })
        self.assertEqual(len(removed), 2, log)
        self.assertEqual(left, ["other-file"])
        self.assertIn("PID 68, started 2026-12-13T00:10:27Z; it is now sh: sh -c probe", log)

    def test_socket_lock_kept_when_a_postgres_runs(self):
        removed, left, log = self.remove_sockets({77: ("postgres", ["postgres", "-D", "X"], None)})
        self.assertEqual(removed, [])
        self.assertEqual(left, [".s.PGSQL.5432", ".s.PGSQL.5432.lock", "other-file"])
        self.assertIn("processes that may use the data directory run: 77", log)

    def test_socket_lock_kept_unless_main_process(self):
        removed, left, log = self.remove_sockets({}, main_process=False)
        self.assertEqual(removed, [])
        self.assertEqual(left, [".s.PGSQL.5432", ".s.PGSQL.5432.lock", "other-file"])
        self.assertIn("not the container's main process", log)

    def test_no_socket_files_is_nothing_to_do(self):
        self.make_data()
        d = os.path.join(self.tmp.name, "empty-run")
        os.makedirs(d)
        err = []
        orig = guard.log
        guard.log = err.append
        try:
            self.assertEqual(guard.remove_stale_sockets([d, os.path.join(self.tmp.name, "missing")], self.data,
                                                       proc=self.fake_proc({}), main_process=True), [])
        finally:
            guard.log = orig
        self.assertEqual(err, [])

    def test_socket_dirs(self):
        self.assertEqual(guard.socket_dirs({}), ["/var/run/postgresql"])
        self.assertEqual(guard.socket_dirs({"postgresql": {"parameters": {"port": 5432}}}), ["/var/run/postgresql"])
        self.assertEqual(guard.socket_dirs({"postgresql": {"parameters": {
            "unix_socket_directories": '/tmp, "/run/pg", @abstract,'}}}), ["/tmp", "/run/pg"])

    def test_main_removes_stale_sockets_of_the_configured_directory(self):
        # The guard reads unix_socket_directories from Patroni's file; as a
        # child process (here) it leaves the files and says why.
        self.make_data()
        d = self.make_sockets()
        with open(self.conf_path) as f:
            conf = json.load(f)
        conf.setdefault("postgresql", {}).setdefault("parameters", {})["unix_socket_directories"] = d
        with open(self.conf_path, "w") as f:
            json.dump(conf, f)  # JSON is YAML
        self.etcd.kv[INIT_KEY] = SYSID
        r = self.run_guard(sys.executable, "-c", "print('patroni ran')")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn(".s.PGSQL.5432.lock", sorted(os.listdir(d)))
        self.assertIn("Unix sockets or their lock files are left", r.stderr)
        self.assertIn(d + "/.s.PGSQL.5432.lock (PID 68", r.stderr)

    # --- etcd cannot be read --------------------------------------------------

    def test_etcd_without_quorum_waits(self):
        self.make_data()
        self.etcd.kv[DESIG_KEY] = designate("adopt")
        self.etcd.fail = True
        self.assertWaits("cannot read the cluster state", "503")

    def test_etcd_unreachable_waits(self):
        self.make_data()
        client = guard.Etcd({"etcd3": {"hosts": ["127.0.0.1:1"]}})
        start, msg = guard.decide(client, self.keys, NAME, self.data)
        self.assertFalse(start)
        self.assertIn("cannot read the cluster state", msg)

    # --- malformed replies: wait, never crash or guess ----------------------

    def test_malformed_replies_wait(self):
        self.make_data()
        self.etcd.kv[DESIG_KEY] = designate("adopt")
        not_b64 = json.dumps({"responses": [{"response_range": {"kvs": [{"value": "!!!"}]}},
                                            {"response_range": {}}]}).encode()
        not_utf8 = json.dumps({"responses": [{"response_range": {"kvs": [{"value": base64.b64encode(b"\xff\xfe").decode()}]}},
                                             {"response_range": {}}]}).encode()
        for raw in (b"null", b"[]", b'"x"', b"{}", b'{"responses": "x"}', b'{"responses": [1, 2]}',
                    b'{"responses": [{"response_range": []}, {}]}', b'{"responses": [{"response_range": {"kvs": [1]}}, {}]}',
                    b'{"responses": [{"response_range": {"kvs": [{"value": 5}]}}, {}]}', not_b64, not_utf8, b"not json"):
            self.etcd.raw = raw
            start, msg = self.decide()
            self.assertFalse(start, raw)
            self.assertIn("cannot read the cluster state", msg, raw)

    # --- Patroni's cached dynamic configuration ---------------------------------

    def run_main(self):
        ran = []
        orig = guard.os.execvp
        guard.os.execvp = lambda f, args: ran.append(args)
        try:
            guard.main(["guard", self.conf_path, self.data, "patroni", "x"])
        finally:
            guard.os.execvp = orig
        self.assertEqual(ran, [["patroni", "x"]])

    def test_adopt_sets_dynamic_cache_aside(self):
        self.make_data()
        cache = os.path.join(self.data, "patroni.dynamic.json")
        with open(cache, "w") as f:
            f.write('{"ttl": 99}')
        self.etcd.kv[DESIG_KEY] = designate("adopt")
        self.run_main()
        self.assertFalse(os.path.exists(cache))
        aside = [n for n in os.listdir(self.data) if n.startswith("patroni.dynamic.json.synha-set-aside-")]
        self.assertEqual(len(aside), 1, os.listdir(self.data))

    def test_restore_and_running_cluster_keep_dynamic_cache(self):
        for setup in ("restore", "initialized"):
            with self.subTest(setup=setup):
                self.etcd.kv.clear()
                self.make_data(standby=True)
                cache = os.path.join(self.data, "patroni.dynamic.json")
                with open(cache, "w") as f:
                    f.write('{"ttl": 30}')
                if setup == "restore":
                    self.etcd.kv[DESIG_KEY] = designate("restore")
                else:
                    self.etcd.kv[INIT_KEY] = SYSID
                self.run_main()
                self.assertTrue(os.path.exists(cache), setup)

    # --- postgresql.auto.conf ------------------------------------------------

    def test_strip_auto_conf(self):
        self.make_data()
        path = os.path.join(self.data, "postgresql.auto.conf")
        with open(path, "w") as f:
            f.write("# Do not edit this file manually!\n"
                    "# It will be overwritten by the ALTER SYSTEM command.\n"
                    "wal_level = 'replica'\n"
                    "synchronous_standby_names = '\"synha_vps\"'\n"
                    "shared_buffers = '1GB'\n"
                    "max_slot_wal_keep_size = '8GB'\n")
        os.chmod(path, 0o600)
        guard.strip_auto_conf(self.data)
        with open(path) as f:
            got = f.read()
        self.assertNotIn("synchronous_standby_names", got)
        self.assertNotIn("max_slot_wal_keep_size", got)
        self.assertIn("shared_buffers = '1GB'", got)
        self.assertIn("wal_level = 'replica'", got)
        self.assertIn("# Do not edit", got)
        self.assertEqual(os.stat(path).st_mode & 0o777, 0o600)
        self.assertEqual([n for n in os.listdir(self.data) if n.startswith(".postgresql")], [])

    def test_strip_auto_conf_leaves_clean_file_alone(self):
        self.make_data()
        path = os.path.join(self.data, "postgresql.auto.conf")
        with open(path, "w") as f:
            f.write("shared_buffers = '1GB'\n")
        before = os.stat(path).st_ino
        guard.strip_auto_conf(self.data)
        self.assertEqual(os.stat(path).st_ino, before)

    # --- how far the WAL goes ------------------------------------------------------
    #
    # pg_controldata and pg_waldump are fakes that print what the real ones of
    # Postgres 17 printed for these data directories (captured 2026-12-11 in
    # the image: a primary demoted by an immediate stop after writes its
    # standby never got, restarted in recovery and killed; the standby; the
    # standby promoted to timeline 2 and killed before a checkpoint).

    def fake_tools(self, controldata="", waldump_q="", waldump_out="", waldump_err=""):
        bin_dir = os.path.join(self.tmp.name, "bin")
        os.makedirs(bin_dir, exist_ok=True)
        self.waldump_log = os.path.join(self.tmp.name, "waldump.args")
        scripts = {
            "pg_controldata": "cat <<'EOF'\n%sEOF\n" % controldata,
            "pg_waldump": ("echo \"$@\" >> %s\n"
                           "case \" $* \" in *\" -q \"*) cat >&2 <<'EOF'\n%s\nEOF\nexit 1;; esac\n"
                           "cat <<'EOF'\n%sEOF\ncat >&2 <<'EOF'\n%s\nEOF\nexit 1\n") % (self.waldump_log, waldump_q, waldump_out, waldump_err),
        }
        for name, body in scripts.items():
            path = os.path.join(bin_dir, name)
            with open(path, "w") as f:
                f.write("#!/bin/sh\n" + body)
            os.chmod(path, 0o755)
        old = os.environ.get("PATH", "")
        os.environ["PATH"] = bin_dir + os.pathsep + old
        self.addCleanup(os.environ.__setitem__, "PATH", old)

    def make_wal(self, *names, history=None):
        wal = os.path.join(self.data, "pg_wal")
        os.makedirs(wal, exist_ok=True)
        for n in names:
            open(os.path.join(wal, n), "w").close()
        if history:
            tli, text = history
            with open(os.path.join(wal, "%08X.history" % tli), "w") as f:
                f.write(text)

    def waldump_args(self):
        with open(self.waldump_log) as f:
            return [l.split() for l in f.read().splitlines()]

    def test_control_summary_reads_the_wal(self):
        self.make_data()
        self.make_wal("000000010000000000000002", "000000010000000000000003")
        self.fake_tools(
            controldata=("Database system identifier:           %s\n"
                         "Database cluster state:               in archive recovery\n"
                         "Latest checkpoint location:           0/2000080\n"
                         "Latest checkpoint's REDO location:    0/2000028\n"
                         "Latest checkpoint's TimeLineID:       1\n"
                         "Minimum recovery ending location:     0/31884F0\n") % SYSID,
            waldump_q="pg_waldump: error: error in WAL record at 0/31884C8: invalid record length at 0/31884F0: expected at least 24, got 0")
        self.assertEqual(guard.control_summary(self.data),
                         "system identifier %s, state in archive recovery, latest checkpoint 0/2000080, timeline 1, "
                         "minimum recovery end 0/31884F0, WAL timeline 1, last WAL record 0/31884C8" % SYSID)
        self.assertEqual(self.waldump_args(),
                         [["-q", "-p", os.path.join(self.data, "pg_wal"), "-t", "1", "-s", "0/2000028"]])

    def test_wal_summary_follows_a_newer_timeline(self):
        # pg_control still names timeline 1: no checkpoint since the promotion.
        self.make_data()
        self.make_wal("000000010000000000000002", "000000010000000000000003", "000000020000000000000003",
                      history=(2, "1\t0/3139F08\tno recovery target specified\n"))
        self.fake_tools(waldump_q="pg_waldump: error: error in WAL record at 0/313D068: invalid record length at 0/313D090: expected at least 24, got 0")
        got = guard.wal_summary(self.data, guard.parse_lsn("0/2000028"), 1)
        self.assertEqual(got, "WAL timeline 2 (from timeline 1 at 0/3139F08), last WAL record 0/313D068")
        self.assertEqual(self.waldump_args()[0][-4:], ["-t", "2", "-s", "0/3139F08"])

    def test_wal_summary_newer_timeline_without_history(self):
        self.make_data()
        self.make_wal("000000010000000000000002", "000000020000000000000003")
        self.fake_tools()
        self.assertEqual(guard.wal_summary(self.data, guard.parse_lsn("0/2000028"), 1),
                         "WAL unreadable: timeline 2 has WAL here but no readable history file")

    def test_wal_summary_falls_back_to_the_last_record_printed(self):
        # The WAL ends where a segment file ends and the next one is missing.
        self.make_data()
        self.make_wal("000000010000000000000003")
        missing = 'pg_waldump: error: could not find file "000000010000000000000004": No such file or directory'
        self.fake_tools(
            waldump_q=missing, waldump_err=missing,
            waldump_out=("rmgr: Heap        len (rec/tot):     59/    59, tx:        747, lsn: 0/03FFFF80, prev 0/03FFFF48, "
                         "desc: INSERT off: 9, flags: 0x00, blkref #0: rel 1663/5/16384 blk 162\n"
                         "rmgr: Transaction len (rec/tot):     34/    34, tx:        747, lsn: 0/03FFFFC0, prev 0/03FFFF80, "
                         "desc: COMMIT 2026-12-11 17:03:05.170 UTC\n"))
        self.assertEqual(guard.wal_summary(self.data, guard.parse_lsn("0/3000028"), 1),
                         "WAL timeline 1, last WAL record 0/3FFFFC0")
        self.assertEqual([a[0] for a in self.waldump_args()], ["-q", "-p"])

    def test_wal_summary_unreadable(self):
        self.make_data()
        self.make_wal("000000070000000000000003")
        missing = 'pg_waldump: error: could not find file "000000070000000000000002": No such file or directory'
        self.fake_tools(waldump_q=missing, waldump_err=missing)
        self.assertEqual(guard.wal_summary(self.data, guard.parse_lsn("0/2000028"), 7),
                         "WAL unreadable: pg_waldump from 0/2000028 on timeline 7: " + missing)

    def test_wal_summary_without_wal(self):
        self.make_data()
        self.assertTrue(guard.wal_summary(self.data, 0, 1).startswith("WAL unreadable: "))

    # --- the script as a process ------------------------------------------------

    def run_guard(self, *command, timeout=20):
        return subprocess.run([sys.executable, "-I", GUARD_PATH, self.conf_path, self.data, *command],
                              capture_output=True, text=True, timeout=timeout)

    def test_execs_command_when_allowed(self):
        self.make_data()
        with open(os.path.join(self.data, "postgresql.auto.conf"), "w") as f:
            f.write("synchronous_standby_names = 'x'\n")
        self.etcd.kv[DESIG_KEY] = designate("adopt")
        r = self.run_guard(sys.executable, "-c", "print('patroni ran')")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("patroni ran", r.stdout)
        self.assertIn("starting Patroni", r.stderr)
        self.assertIn("removed from postgresql.auto.conf", r.stderr)

    # --- unique timeline numbers (design D45) ---------------------------------

    def test_main_removes_trailing_timeline_placeholders(self):
        self.make_data()
        self.fake_tools(controldata="Latest checkpoint's TimeLineID:       1\n"
                                    "Min recovery ending loc's timeline:   0\n")
        wal = os.path.join(self.data, "pg_wal")
        os.makedirs(wal)
        timeline.write_placeholder(wal, 2)
        timeline.write_placeholder(wal, 3)
        with open(os.path.join(wal, "00000005.history"), "wb") as f:
            f.write(timeline.placeholder_content(5) + b"# not only the marker\n")
        self.etcd.kv[DESIG_KEY] = designate("adopt")
        env = dict(os.environ)
        r = subprocess.run([sys.executable, "-I", GUARD_PATH, self.conf_path, self.data, sys.executable, "-c",
                            "print('patroni ran')"], capture_output=True, text=True, timeout=20, env=env)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("removed timeline placeholders on top of the history chain: 3, 2", r.stderr)
        self.assertEqual(sorted(os.listdir(wal)), ["00000005.history"])

    def test_main_starts_when_the_placeholder_cleanup_fails(self):
        self.make_data()
        wal = os.path.join(self.data, "pg_wal")
        os.makedirs(wal)
        timeline.write_placeholder(wal, 2)
        self.etcd.kv[DESIG_KEY] = designate("adopt")
        r = subprocess.run([sys.executable, "-I", GUARD_PATH, self.conf_path, self.data, sys.executable, "-c",
                            "print('patroni ran')"], capture_output=True, text=True, timeout=20,
                           env=dict(os.environ, PATH="/nonexistent"))
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("patroni ran", r.stdout)
        self.assertIn("timeline placeholder cleanup failed", r.stderr)
        self.assertEqual(os.listdir(wal), ["00000002.history"])

    def test_timeline_hook_settings(self):
        lib = os.path.join(self.tmp.name, "lib")
        os.makedirs(lib)
        py = sys.executable
        self.assertIsNone(guard.timeline_hook_settings("/run/patroni/patroni.yml", lib=lib, python=py))
        open(os.path.join(lib, "synha_timeline.py"), "w").close()
        self.assertIsNone(guard.timeline_hook_settings("/run/patroni/patroni.yml", lib=lib, python=py))
        wrapper = os.path.join(lib, "postgres")
        open(wrapper, "w").close()
        self.assertIsNone(guard.timeline_hook_settings("/run/patroni/patroni.yml", lib=lib, python=py))
        os.chmod(wrapper, 0o755)
        hook, w = guard.timeline_hook_settings("/run/patroni/patroni.yml", lib=lib, python=py)
        self.assertEqual(w, wrapper)
        self.assertEqual(hook.split(), [py, "-I", os.path.join(lib, "synha_timeline.py"), "pre-promote",
                                        "/run/patroni/patroni.yml"])
        self.assertIsNone(guard.timeline_hook_settings("/x.yml", lib=lib, python="/nonexistent/python"))

    def test_enable_timeline_hook(self):
        settings = ("/opt/patroni/bin/python -I /usr/local/lib/synha/synha_timeline.py pre-promote " + self.conf_path,
                    "/usr/local/lib/synha/postgres")

        def conf_with(pg):
            c = {"scope": SCOPE, "name": NAME, "etcd3": {"hosts": ["h:2379"]}}
            if pg is not None:
                c["postgresql"] = pg
            with open(self.conf_path, "w") as f:
                yaml.safe_dump(c, f)
            os.chmod(self.conf_path, 0o600)
            return c

        def file_conf():
            with open(self.conf_path) as f:
                return yaml.safe_load(f)

        # The image lacks the hook: nothing changes.
        c = conf_with({"data_dir": "/d"})
        self.assertIsNone(guard.enable_timeline_hook(self.conf_path, c, None, {}))
        self.assertEqual(file_conf(), c)

        # Turned off in the container's environment.
        c = conf_with({"data_dir": "/d"})
        msg = guard.enable_timeline_hook(self.conf_path, c, settings, {"SYNHA_TIMELINE_RESERVATION": "off"})
        self.assertIn("off", msg)
        self.assertNotIn("pre_promote", file_conf()["postgresql"])

        # Added, other bin_name entries kept, mode kept; a second run changes nothing.
        c = conf_with({"data_dir": "/d", "bin_name": {"pg_ctl": "pg_ctl"}, "parameters": {"port": 5432}})
        msg = guard.enable_timeline_hook(self.conf_path, c, settings, {})
        self.assertIn("unique timeline numbers on", msg)
        got = file_conf()
        self.assertEqual(got["postgresql"]["pre_promote"], settings[0])
        self.assertEqual(got["postgresql"]["bin_name"], {"pg_ctl": "pg_ctl", "postgres": settings[1]})
        self.assertEqual(got["postgresql"]["parameters"], {"port": 5432})
        self.assertEqual((got["scope"], got["name"], got["etcd3"]), (SCOPE, NAME, {"hosts": ["h:2379"]}))
        self.assertEqual(os.stat(self.conf_path).st_mode & 0o777, 0o600)
        self.assertIsNone(guard.enable_timeline_hook(self.conf_path, got, settings, {}))

        # Something else configured: neither is added.
        for pg in ({"pre_promote": "/bin/true"}, {"bin_name": {"postgres": "/usr/bin/postgres"}}):
            with self.subTest(pg=pg):
                c = conf_with(dict(pg))
                msg = guard.enable_timeline_hook(self.conf_path, c, settings, {})
                self.assertIn("stay off", msg)
                self.assertEqual(file_conf()["postgresql"], pg)

        c = conf_with(None)
        self.assertIn("no postgresql section", guard.enable_timeline_hook(self.conf_path, c, settings, {}))

    # --- libpq keepalives (design D52) ------------------------------------------

    def service_lib(self, content=None):
        lib = os.path.join(self.tmp.name, "lib")
        os.makedirs(lib, exist_ok=True)
        if content is None:
            with open(os.path.join(HERE, "pg_service.conf")) as f:
                content = f.read()
        with open(os.path.join(lib, "pg_service.conf"), "w") as f:
            f.write(content)
        return lib

    def test_libpq_keepalives(self):
        empty = os.path.join(self.tmp.name, "nolib")
        os.makedirs(empty)
        self.assertEqual(guard.libpq_keepalives({}, lib=empty), ({}, None))
        lib = self.service_lib()
        path = os.path.join(lib, "pg_service.conf")
        env, msg = guard.libpq_keepalives({"PATH": "/bin"}, lib=lib)
        self.assertEqual(env, {"PGSERVICEFILE": path, "PGSERVICE": "synha"})
        self.assertIn("libpq keepalives on", msg)
        env, msg = guard.libpq_keepalives({"SYNHA_LIBPQ_KEEPALIVES": "off"}, lib=lib)
        self.assertEqual(env, {})
        self.assertIn("SYNHA_LIBPQ_KEEPALIVES=off", msg)
        for own in ({"PGSERVICE": "mine"}, {"PGSERVICEFILE": "/etc/pg_service.conf"}):
            with self.subTest(own=own):
                env, msg = guard.libpq_keepalives(own, lib=lib)
                self.assertEqual(env, {})
                self.assertIn("stay off", msg)

    def test_libpq_service_file(self):
        """The shipped file as libpq reads it (parseServiceFile): one group,
        key=value lines with nothing around the "=", only connection
        parameters, and the bound the design states: a user timeout of 120 s,
        which the keepalive probes reach too where it is not available."""
        groups, cur = {}, None
        with open(os.path.join(HERE, "pg_service.conf")) as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                if line.startswith("["):
                    self.assertTrue(line.endswith("]"), line)
                    cur = groups.setdefault(line[1:-1], {})
                    continue
                self.assertIsNotNone(cur, "a setting outside a group: " + line)
                key, sep, val = line.partition("=")
                self.assertEqual(sep, "=", line)
                self.assertEqual(key, key.strip(), line)
                self.assertNotIn(key, cur, "set twice: " + key)
                cur[key] = val
        self.assertEqual(list(groups), [guard.LIBPQ_SERVICE])
        s = groups[guard.LIBPQ_SERVICE]
        self.assertEqual(set(s), {"keepalives", "keepalives_idle", "keepalives_interval", "keepalives_count",
                                  "tcp_user_timeout"})
        v = {k: int(x) for k, x in s.items()}
        self.assertEqual(v["keepalives"], 1)
        self.assertEqual(v["tcp_user_timeout"], 120000)
        self.assertEqual(v["keepalives_idle"] + v["keepalives_count"] * v["keepalives_interval"], 120)
        self.assertLessEqual(v["keepalives_idle"], 10)

    def test_libpq_takes_the_service_file(self):
        """A real libpq, when the host has one: the service file's settings
        are those of a connection that sets none, an explicit setting wins,
        and a file that libpq refuses gives the no-attempt answer the image
        build tests for (pg_isready exits 3, not 2)."""
        import ctypes
        import ctypes.util
        name = ctypes.util.find_library("pq")
        if not name:
            self.skipTest("no libpq on this host")
        try:
            pq = ctypes.CDLL(name)
        except OSError as e:
            self.skipTest("cannot load %s: %s" % (name, e))

        class Option(ctypes.Structure):
            _fields_ = [("keyword", ctypes.c_char_p), ("envvar", ctypes.c_char_p), ("compiled", ctypes.c_char_p),
                        ("val", ctypes.c_char_p), ("label", ctypes.c_char_p), ("dispchar", ctypes.c_char_p),
                        ("dispsize", ctypes.c_int)]

        pq.PQconnectdb.restype = ctypes.c_void_p
        pq.PQconnectdb.argtypes = [ctypes.c_char_p]
        pq.PQconninfo.restype = ctypes.POINTER(Option)
        pq.PQconninfo.argtypes = [ctypes.c_void_p]
        pq.PQconninfoFree.argtypes = [ctypes.POINTER(Option)]
        pq.PQfinish.argtypes = [ctypes.c_void_p]
        pq.PQping.argtypes = [ctypes.c_char_p]
        pq.PQping.restype = ctypes.c_int

        saved = {k: os.environ.get(k) for k in ("PGSERVICE", "PGSERVICEFILE")}

        def with_service(lib):
            env, _ = guard.libpq_keepalives({}, lib=lib)
            os.environ.update(env)

        def effective(conninfo):
            conn = pq.PQconnectdb(conninfo)
            opts = pq.PQconninfo(conn)
            out, i = {}, 0
            while opts and opts[i].keyword:
                if opts[i].val is not None:
                    out[opts[i].keyword.decode()] = opts[i].val.decode()
                i += 1
            if opts:
                pq.PQconninfoFree(opts)
            pq.PQfinish(conn)
            return out

        try:
            with_service(self.service_lib())
            got = effective(b"host=/nonexistent")
            for k, want in (("keepalives", "1"), ("keepalives_idle", "10"), ("keepalives_interval", "10"),
                            ("keepalives_count", "11"), ("tcp_user_timeout", "120000")):
                self.assertEqual(got.get(k), want, k)
            self.assertEqual(effective(b"host=/nonexistent keepalives_idle=3").get("keepalives_idle"), "3")
            self.assertEqual(pq.PQping(b"host=/nonexistent"), 2)  # PQPING_NO_RESPONSE
            with_service(self.service_lib("[synha]\nkeepalives_idle=10\nno_such_parameter=1\n"))
            self.assertEqual(pq.PQping(b"host=/nonexistent"), 3)  # PQPING_NO_ATTEMPT
        finally:
            for k, v in saved.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v

    def test_main_starts_patroni_with_the_service(self):
        self.make_data()
        self.etcd.kv[INIT_KEY] = SYSID
        lib = self.service_lib()
        ran = []
        orig_exec, orig_lib = guard.os.execvp, guard.SYNHA_LIB
        saved = {k: os.environ.get(k) for k in ("PGSERVICE", "PGSERVICEFILE", "SYNHA_LIBPQ_KEEPALIVES")}
        for k in saved:
            os.environ.pop(k, None)
        guard.os.execvp = lambda f, args: ran.append((args, os.environ.get("PGSERVICEFILE"),
                                                      os.environ.get("PGSERVICE")))
        guard.SYNHA_LIB = lib
        try:
            guard.main(["guard", self.conf_path, self.data, "patroni", "x"])
        finally:
            guard.os.execvp, guard.SYNHA_LIB = orig_exec, orig_lib
            for k, v in saved.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v
        self.assertEqual(ran, [(["patroni", "x"], os.path.join(lib, "pg_service.conf"), "synha")])

    def test_waits_and_stops_on_sigterm(self):
        self.make_data(standby=True)
        p = subprocess.Popen([sys.executable, "-I", GUARD_PATH, self.conf_path, self.data,
                              sys.executable, "-c", "print('patroni ran')"],
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            deadline = time.time() + 10
            line = ""
            while time.time() < deadline:
                line = p.stderr.readline()
                if "Patroni not started" in line:
                    break
            self.assertIn("no node is designated", line)
            p.send_signal(signal.SIGTERM)
            out, err = p.communicate(timeout=10)
        finally:
            if p.poll() is None:
                p.kill()
                p.wait()
        self.assertEqual(p.returncode, 0)
        self.assertNotIn("patroni ran", out)

    def test_starts_once_cluster_appears(self):
        self.make_data(standby=True)
        guard.POLL_SECONDS = 0.1
        timer = threading.Timer(0.5, lambda: self.etcd.kv.__setitem__(INIT_KEY, SYSID))
        timer.start()
        try:
            # In-process, so the shortened poll applies; execvp is replaced.
            ran = []
            orig = guard.os.execvp
            guard.os.execvp = lambda f, args: ran.append(args)
            try:
                guard.main(["guard", self.conf_path, self.data, "patroni", "x"])
            finally:
                guard.os.execvp = orig
                guard.POLL_SECONDS = 5
        finally:
            timer.cancel()
        self.assertEqual(ran, [["patroni", "x"]])


if __name__ == "__main__":
    unittest.main()
