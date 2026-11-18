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

token, start, boot_id_file, uptime_file = sys.argv[1:5]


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
os.execv(sys.executable, [sys.executable, start] + sys.argv[5:])
' "$token" "$start" "$boot_id_file" "$uptime_file" "$@"
