#!/bin/sh
# synha's start gate for the Synapse container (design D33).
#
# Compose runs this script as the Synapse container's entrypoint, in place of
# the image's /start.py. It starts Synapse only while the synha agent's start
# token exists and its time has not passed, on the host's boot clock (the
# token names the boot ID and an uptime deadline) and on the wall clock: a
# wall clock that steps, in either direction, or a reboot, cannot make a
# token valid again. The agent writes the token right
# before it asks the container engine to start Synapse, and deletes it when
# the start fails or Synapse must not run on this node. Any other start (a
# bare `compose up`, a start the engine carries out late after its request
# had failed) finds no valid token: the script prints one line saying so and
# exits with status 77 before Synapse runs (a stop while it checks exits with
# 77 too). The token is checked once, when the container starts; a running
# Synapse is not affected by it.
#
# The image's two configuration modes, `generate` and `migrate_config`, run
# without a token, so `compose run --rm synapse generate` works as before:
# start.py only writes configuration in those modes and exits, and it refuses
# any mode other than `run`, so these two can never start the homeserver.
# There is no other way past the token. A one-off shell in the container
# replaces this script with `--entrypoint`.
#
# Lease watcher (design D39). When SYNHA_SERVE_LEASE names a file (the
# automatic-mode compose file sets it; the manual-mode one does not, and then
# everything below runs as described above), that file is the serving lease
# the agent renews, in the same format as the token plus kill_after (seconds),
# and Synapse runs only while it lasts: the lease must be valid at the start,
# and this script stays the container's main process (PID 1), runs Synapse as
# its child, and checks the lease every 0.25 s. When the lease has ended on
# the boot clock or on the wall clock it sends Synapse SIGTERM, and kill_after
# seconds after the end SIGKILL to every process in the container. It sends
# SIGKILL at once when the lease ended during a gap of more than 1 s between
# two of its checks on the boot clock (the container was paused, or the host
# suspended), on a boot ID other than the lease's, and when it cannot read the
# clocks. It exits with status 78 then, otherwise with Synapse's own status;
# stop signals are passed on to Synapse. It enforces the newest valid lease it has read,
# earlier or later: a file it cannot read or parse changes nothing (the agent
# renames whole files into place), so a lease can only be lengthened by a
# valid one. Two exceptions: a lease marked expired (the agent stops Synapse;
# it ends when it was written) never ends later than the one before it, and
# once SIGTERM is sent no lease postpones the SIGKILL.
# Should this process die, the kernel kills every other process in the
# container with it, Synapse included: it is PID 1, which is why the start is
# refused when it is not (an `init: true` in compose, or the engine's default
# init) unless SYNHA_LEASE_ANY_PID=1 (for the tests only).
#
# The token is JSON with not_after (Unix seconds), boot_id, boot_until and
# boot_written (uptime seconds). The boot ID and the uptime are read from
# /proc/sys/kernel/random/boot_id and /proc/uptime, which a container shares
# with the host. Anything it cannot read or parse means no start, and so
# does an uptime below the token's boot_written: that is not the host's
# uptime (lxcfs gives each container its own), so it cannot be trusted. The
# script needs only the image's shell and the Python interpreter that
# start.py names on its first line (matrixdotorg/synapse and
# element-hq/synapse images).
set -u

token=${SYNHA_START_TOKEN:-/synha-start/token}
lease=${SYNHA_SERVE_LEASE:-}
start=${SYNHA_SYNAPSE_START:-/start.py}
# Overridable for the tests only.
boot_id_file=${SYNHA_BOOT_ID_FILE:-/proc/sys/kernel/random/boot_id}
uptime_file=${SYNHA_UPTIME_FILE:-/proc/uptime}

# The interpreter from start.py's first line: "#!/usr/local/bin/python", or
# "#!/usr/bin/env python3".
interp() {
	case ${1:-} in
	*/env) printf '%s' "${2:-}" ;;
	*) printf '%s' "${1:-}" ;;
	esac
}
py=
if IFS= read -r first <"$start"; then
	case $first in
	'#!'*)
		set -f
		# shellcheck disable=SC2086 # split the interpreter line into words
		py=$(interp ${first#??})
		set +f
		;;
	esac
fi
case $py in
/*) ;;
*)
	found=
	for dir in /usr/local/bin /usr/bin /bin; do
		for name in ${py:-python3} python3 python; do
			if [ -x "$dir/$name" ]; then
				found=$dir/$name
				break 2
			fi
		done
	done
	py=$found
	;;
esac
if [ -z "$py" ] || [ ! -x "$py" ]; then
	echo "synha-start: cannot find the Python interpreter that $start needs; not starting Synapse" >&2
	exit 77
fi

case ${1:-} in
generate | migrate_config)
	exec "$py" "$start" "$@"
	;;
esac

exec "$py" -c '
import json, os, signal, sys, time

token, start, boot_id_file, uptime_file, lease = sys.argv[1:6]


def stopped(signum, frame):
    # As process 1 of the container, this would otherwise ignore the stop.
    sys.stderr.write("synha-start: stopped before Synapse started\n")
    sys.stderr.flush()
    os._exit(77)


signal.signal(signal.SIGTERM, stopped)
signal.signal(signal.SIGINT, stopped)


def refuse(why):
    sys.stderr.write(
        "synha-start: synha did not authorise this start of Synapse (%s); "
        "only the synha agent starts Synapse (design D33)\n" % why
    )
    sys.stderr.flush()
    os._exit(77)


try:
    with open(token) as f:
        tok = json.load(f)
except FileNotFoundError:
    refuse("there is no start token at " + token)
except Exception as e:
    refuse("the start token at %s cannot be read: %s" % (token, e))
if not isinstance(tok, dict):
    refuse("the start token at %s is not an object" % token)


def number(key):
    v = tok.get(key)
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        refuse("the start token at %s has no valid %s" % (token, key))
    return v


not_after, boot_until, boot_written = number("not_after"), number("boot_until"), number("boot_written")
tok_boot = tok.get("boot_id")
if not isinstance(tok_boot, str) or not tok_boot:
    refuse("the start token at %s has no boot_id" % token)
try:
    with open(boot_id_file) as f:
        boot_id = f.read().strip()
    with open(uptime_file) as f:
        uptime = float(f.read().split()[0])
except Exception as e:
    refuse("the boot clock cannot be read (%s)" % e)
if not boot_id:
    refuse("the boot ID is empty")
if boot_id != tok_boot:
    refuse("the start token was written in another boot of the host")
if uptime < boot_written:
    refuse("the uptime here (%.1f s) is below the one the token was written at (%.1f s): it is not the uptime of the host" % (uptime, boot_written))
if uptime >= boot_until:
    refuse("the start token expired %.1f s ago on the boot clock" % (uptime - boot_until))
left = not_after - time.time()
if left <= 0:
    refuse("the start token expired %.1f s ago" % -left)
left = min(left, boot_until - uptime)
sys.stdout.write(
    "synha-start: start authorised by synha (node %s, epoch %s, %.1f s left)\n"
    % (tok.get("node"), tok.get("epoch"), left)
)
sys.stdout.flush()
argv = [sys.executable, start] + sys.argv[6:]
if not lease:
    os.execv(sys.executable, argv)

# --- the lease watcher (D39) ---


def say(msg):
    sys.stderr.write("synha-start: " + msg + "\n")
    sys.stderr.flush()


def read_lease():
    # The lease in the file, or None when it cannot be read or is not valid.
    try:
        with open(lease) as f:
            m = json.load(f)
    except Exception:
        return None
    if not isinstance(m, dict):
        return None
    out = {}
    for key in ("boot_until", "boot_written", "not_after", "kill_after"):
        v = m.get(key)
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            return None
        out[key] = float(v)
    b = m.get("boot_id")
    if not isinstance(b, str) or not b or out["kill_after"] < 0:
        return None
    out["boot_id"] = b
    out["expired"] = m.get("expired") is True
    return out


def clocks():
    with open(boot_id_file) as f:
        b = f.read().strip()
    with open(uptime_file) as f:
        u = float(f.read().split()[0])
    return b, u, time.time()


def ended(l, b, u, w, grace):
    # Whether lease l has ended, grace seconds ago, at boot b, uptime u, wall w.
    return b != l["boot_id"] or u >= l["boot_until"] + grace or w >= l["not_after"] + grace


def what(l):
    # Why lease l ends: the agent withdrew it (it stops Synapse itself too),
    # or it was not renewed in time.
    return "synha withdrew the serving lease" if l["expired"] else "the serving lease ended"


def earliest(a, l):
    # Lease l, ending no later than a on either clock (a of the same boot).
    if a is None or a["boot_id"] != l["boot_id"]:
        return l
    l = dict(l)
    l["boot_until"] = min(l["boot_until"], a["boot_until"])
    l["not_after"] = min(l["not_after"], a["not_after"])
    return l


cur = read_lease()
if cur is None:
    refuse("there is no valid serving lease at " + lease)
if uptime < cur["boot_written"]:
    refuse("the serving lease at %s was written at a later uptime than this one" % lease)
if ended(cur, boot_id, uptime, time.time(), 0):
    refuse("the serving lease at %s has ended" % lease)
pid1 = os.getpid() == 1
if not pid1 and os.environ.get("SYNHA_LEASE_ANY_PID") != "1":
    refuse("the lease watcher must be the main process of the container (PID 1), and it is process %d: remove init from the Synapse service" % os.getpid())

child = os.fork()
if child == 0:
    try:
        os.setpgid(0, 0)
        for sig in (signal.SIGTERM, signal.SIGINT):
            signal.signal(sig, signal.SIG_DFL)
        os.execv(sys.executable, argv)
    finally:
        os._exit(77)


def forward(signum, frame):
    try:
        os.kill(child, signum)
    except OSError:
        pass


for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP, signal.SIGQUIT, signal.SIGUSR1, signal.SIGUSR2):
    signal.signal(sig, forward)


def kill_all():
    try:
        if pid1:
            os.kill(-1, signal.SIGKILL)
        else:
            os.killpg(child, signal.SIGKILL)
    except OSError:
        pass


def status_code(st):
    if os.WIFEXITED(st):
        return os.WEXITSTATUS(st)
    if os.WIFSIGNALED(st):
        return 128 + os.WTERMSIG(st)
    return 1


termed = killed = False
term_lease = None
why = ""
# The gap between two checks is measured on the boot clock (the uptime), which
# counts a host suspend as well as a paused container; the monotonic clock
# stands still while the host is suspended.
last = uptime
try:
    while True:
        while True:
            try:
                p, st = os.waitpid(-1, os.WNOHANG)
            except ChildProcessError:
                p, st = child, 0
            if p == 0:
                break
            if p == child:
                if termed or killed:
                    say("Synapse stopped: %s (D39)" % why)
                    os._exit(78)
                os._exit(status_code(st))
        l = read_lease()
        try:
            b, u, w = clocks()
        except Exception as e:
            say("the boot clock cannot be read (%s); stopping Synapse" % e)
            b, u, w = "", 0.0, 0.0
        if l is not None and b and u >= l["boot_written"]:
            # The newest lease, earlier or later; an expired one (the agent
            # stops Synapse) never ends later than the lease before it.
            cur = earliest(cur, l) if l["expired"] else l
        # Once SIGTERM is sent, no later lease postpones the SIGKILL.
        kl = earliest(term_lease, cur) if termed else cur
        gap = u - last > 1.0
        if gap:
            idle = u - last
        last = u
        if not killed and (ended(kl, b, u, w, kl["kill_after"]) or (gap and ended(kl, b, u, w, 0))):
            why = why or what(kl)
            say("%s %s; killing Synapse (SIGKILL)" % (what(kl), "while this container was paused or the host suspended (%.1f s without a check)" % idle
                                                     if gap and not termed else "and Synapse is still running"))
            kill_all()
            killed = True
        elif not termed and not killed and ended(cur, b, u, w, 0):
            why = what(cur)
            say("%s; stopping Synapse (SIGTERM, SIGKILL in %.0f s)" % (why, cur["kill_after"]))
            forward(signal.SIGTERM, None)
            termed, term_lease = True, cur
        time.sleep(0.25)
except BaseException as e:
    say("the lease watcher failed (%r); killing Synapse" % (e,))
    kill_all()
    os._exit(78)
' "$token" "$start" "$boot_id_file" "$uptime_file" "$lease" "$@"
