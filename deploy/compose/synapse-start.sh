#!/bin/sh
# synha's start gate for the Synapse container (design D33).
#
# Compose runs this script as the Synapse container's entrypoint, in place of
# the image's /start.py. It starts Synapse only while the synha agent's start
# token exists and its time has not passed. The agent writes the token right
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
# The token is JSON with not_after (Unix seconds). The script needs only the
# image's shell and the Python interpreter that start.py names on its first
# line (matrixdotorg/synapse and element-hq/synapse images).
set -u

token=${SYNHA_START_TOKEN:-/synha-start/token}
start=${SYNHA_SYNAPSE_START:-/start.py}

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

token, start = sys.argv[1], sys.argv[2]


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
not_after = tok.get("not_after") if isinstance(tok, dict) else None
if isinstance(not_after, bool) or not isinstance(not_after, (int, float)):
    refuse("the start token at %s has no valid not_after" % token)
left = not_after - time.time()
if left <= 0:
    refuse("the start token expired %.1f s ago" % -left)
sys.stdout.write(
    "synha-start: start authorised by synha (node %s, epoch %s, %.1f s left)\n"
    % (tok.get("node"), tok.get("epoch"), left)
)
sys.stdout.flush()
os.execv(sys.executable, [sys.executable, start] + sys.argv[3:])
' "$token" "$start" "$@"
