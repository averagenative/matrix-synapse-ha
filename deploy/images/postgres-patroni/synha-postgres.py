#!/opt/patroni/bin/python -I
"""The postgres Patroni starts (postgresql.bin_name.postgres; synha design
D45). It replaces itself with the real postgres: same process, same arguments,
environment and standard streams. Before a server start it first removes
timeline placeholders on top of the history chain (synha_timeline.cleanup): a
standby that starts with one there would wait for WAL forever. Any error in
that step is logged and postgres starts anyway.

- The real binary's path is in postgres.path next to this file, written when
  the image is built. Postgres finds its share and library directories from
  argv[0], so argv[0] is that path, not this file's.
- The environment is the one this process was started with, read back from
  /proc/self/environ: Python itself may change its own (PEP 538 locale
  coercion).
- Python ignores SIGPIPE and SIGXFSZ, and ignored signals survive exec; they
  are set back to the default, as Patroni's subprocess.Popen does for a
  postmaster it starts directly.
"""

import os
import signal
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
PREFIX = "synha-postgres: "


def say(msg):
    try:
        sys.stderr.write(PREFIX + msg + "\n")
        sys.stderr.flush()
    except Exception:
        pass


def real_postgres():
    """The real postgres: postgres.path, or else the first postgres on PATH
    that is not this file."""
    try:
        with open(os.path.join(HERE, "postgres.path")) as f:
            path = f.read().strip()
        if path:
            return path
    except OSError:
        pass
    me = os.path.realpath(__file__)
    for d in os.environ.get("PATH", "").split(os.pathsep):
        p = os.path.join(d, "postgres")
        if os.access(p, os.X_OK) and os.path.realpath(p) != me:
            return p
    return None


def original_environ():
    """The environment this process was started with, when /proc/self/environ
    holds it in a form execve can pass on unchanged; else None."""
    try:
        with open("/proc/self/environ", "rb") as f:
            data = f.read()
    except OSError:
        return None
    env = {}
    for item in data.split(b"\0")[:-1] if data.endswith(b"\0") else [None]:
        if item is None:
            return None
        k, sep, v = item.partition(b"=")
        if not sep or not k or k in env:
            return None
        env[k] = v
    return env


def cleanup(real, args):
    sys.path.insert(0, HERE)
    sys.dont_write_bytecode = True
    import synha_timeline
    data_dir = synha_timeline.server_data_dir(args, os.environ)
    if not data_dir:
        return
    controldata = os.path.join(os.path.dirname(real), "pg_controldata")
    if not os.access(controldata, os.X_OK):
        controldata = "pg_controldata"
    removed = synha_timeline.cleanup(data_dir, controldata)
    if removed:
        say("removed timeline placeholders on top of the history chain before the start: "
            + ", ".join(str(n) for n in removed))


def main():
    args = sys.argv[1:]
    real = real_postgres()
    if not real:
        say("cannot find the real postgres (no postgres.path next to %s, none on PATH)" % __file__)
        sys.exit(127)
    try:
        cleanup(real, args)
    except Exception as e:
        say("timeline placeholder cleanup failed (%s: %s); starting postgres anyway" % (type(e).__name__, e))
    for name in ("SIGPIPE", "SIGXFSZ"):
        if hasattr(signal, name):
            signal.signal(getattr(signal, name), signal.SIG_DFL)
    env = original_environ()
    if env is None:
        os.execv(real, [real] + args)
    os.execve(real, [real] + args, env)


if __name__ == "__main__":
    main()
