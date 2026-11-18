#!/bin/bash
# Runs a command under a watchdog and kills it, and the test containers, if
# the machine starts to run out of memory or processes. Use it for the
# end-to-end suites: they start many containers, and a runaway test once
# exhausted a development machine.
#
#   test/tools/guarded-run.sh <log-dir> <command...>
#
# The command's output goes to <log-dir>/run.log, the watchdog's samples to
# <log-dir>/watch.log. Limits can be changed through the environment:
#   GUARD_MAX_CONMON   (default 300)   container helper processes
#   GUARD_MAX_PROCS    (default 2500)  processes of this user
#   GUARD_MIN_AVAIL_GB (default 6)     available memory
#   GUARD_NAME_FILTER  (default synha-e2e) containers to kill when tripped
set -u
[ $# -ge 2 ] || { echo "usage: $0 <log-dir> <command...>" >&2; exit 2; }
dir=$1; shift
mkdir -p "$dir"
# One guarded run per user at a time: the suites share container names and
# image tags, so two runs destroy each other.
lock=${XDG_RUNTIME_DIR:-/tmp}/synha-guarded-run.lock
exec 9> "$lock"
if ! flock -n 9; then
	echo "another guarded run is in progress (lock $lock); not starting" >&2
	exit 3
fi
: > "$dir/run.log"; : > "$dir/watch.log"
max_conmon=${GUARD_MAX_CONMON:-300}
max_procs=${GUARD_MAX_PROCS:-2500}
min_avail=${GUARD_MIN_AVAIL_GB:-6}
filter=${GUARD_NAME_FILTER:-synha-e2e}
engine=${SYNHA_TEST_ENGINE:-$(command -v podman >/dev/null 2>&1 && echo podman || echo docker)}

setsid "$@" > "$dir/run.log" 2>&1 9>&- &
pid=$!
while kill -0 "$pid" 2>/dev/null; do
	conmon=$(pgrep -xc conmon)
	avail=$(awk '/MemAvailable/{print int($2/1048576)}' /proc/meminfo)
	procs=$(ps -u "$(id -u)" --no-headers | wc -l)
	echo "$(date +%T) conmon=$conmon availGB=$avail procs=$procs" >> "$dir/watch.log"
	if [ "$conmon" -gt "$max_conmon" ] || [ "$avail" -lt "$min_avail" ] || [ "$procs" -gt "$max_procs" ]; then
		echo "WATCHDOG TRIPPED: conmon=$conmon availGB=$avail procs=$procs" | tee -a "$dir/watch.log"
		kill -9 -- "-$pid" 2>/dev/null
		"$engine" ps -q --filter "name=$filter" | xargs -r "$engine" kill >/dev/null 2>&1
		# Exec helpers that Podman keeps for minutes after an API exec.
		for q in $(pgrep -x conmon); do
			tr '\0' ' ' < "/proc/$q/cmdline" 2>/dev/null | grep -q -- '--exec-attach' && kill -9 "$q"
		done
		echo "exit=watchdog"
		exit 3
	fi
	sleep 2
done
wait "$pid"; rc=$?
echo "exit=$rc"
echo "peak: $(sort -t= -k2 -n -r "$dir/watch.log" | head -1)"
grep -E '^(--- |FAIL|PASS|ok )|^\s+--- ' "$dir/run.log" | tail -30
exit $rc
