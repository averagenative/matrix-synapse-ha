#!/bin/bash
# Runs a command under a watchdog and kills it, and the test containers, if
# the machine starts to run out of memory or processes, or the run takes too
# long. Use it for the end-to-end suites: they start many containers, and a
# runaway test once exhausted a development machine.
#
#   test/tools/guarded-run.sh <log-dir> <command...>
#
# The command's output goes to <log-dir>/run.log, the watchdog's samples to
# <log-dir>/watch.log. The output has a line "exit=<code>", "exit=watchdog"
# or "exit=timeout" when the run ends. Limits can be changed through the
# environment:
#   GUARD_CONMON_ALLOWANCE (default 300) container helper processes (conmon)
#                          above the count at the start
#   GUARD_MAX_PROCS        (default 2500) processes of this user
#   GUARD_MIN_AVAIL_GB     (default 6)    available memory
#   GUARD_TIMEOUT_MIN      (default 0: none) minutes the run may take
#   GUARD_NAME_FILTER      (default synha-e2e) containers to kill when tripped
#
# Podman keeps two conmon processes alive for five minutes after every exec
# through its API (exec-attach helpers), so their number follows the rate of
# execs, not the number of containers. Before the run, helpers whose
# container no longer runs are killed (by exact PID); the conmon limit counts
# from what is left.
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
allowance=${GUARD_CONMON_ALLOWANCE:-300}
max_procs=${GUARD_MAX_PROCS:-2500}
min_avail=${GUARD_MIN_AVAIL_GB:-6}
timeout_min=${GUARD_TIMEOUT_MIN:-0}
filter=${GUARD_NAME_FILTER:-synha-e2e}
engine=${SYNHA_TEST_ENGINE:-$(command -v podman >/dev/null 2>&1 && echo podman || echo docker)}

# exec_helpers prints "<pid> <container id>" for each conmon exec-attach
# helper process.
exec_helpers() {
	local q args
	for q in $(pgrep -x conmon); do
		args=$(tr '\0' '\n' 2>/dev/null < "/proc/$q/cmdline") || continue
		grep -qx -- '--exec-attach' <<< "$args" || continue
		echo "$q $(awk 'prev == "-c" { print; exit } { prev = $0 }' <<< "$args")"
	done
}

# kill_helpers kills, by exact PID, the exec-attach helpers whose container
# is not running, and those of the containers whose full IDs are given. It
# prints how many it killed.
kill_helpers() {
	local running ours n=0 pid id
	# Without the list of running containers nothing can be told stale.
	running=$("$engine" ps -q --no-trunc 2>/dev/null) || { echo 0; return; }
	ours=" $* "
	while read -r pid id; do
		[ -n "$pid" ] || continue
		if [ -z "$id" ] || ! grep -qx -- "$id" <<< "$running" || [[ $ours == *" $id "* ]]; then
			kill -9 "$pid" 2>/dev/null && n=$((n + 1))
		fi
	done < <(exec_helpers)
	echo "$n"
}

conmon_count() { pgrep -xc conmon; }

before=$(conmon_count)
stale=$(kill_helpers)
sleep 1
baseline=$(conmon_count)
max_conmon=$((baseline + allowance))
msg="$(date +%T) conmon baseline $baseline (was $before, $stale stale exec helpers of no running container killed); limit $max_conmon"
msg+=" (+$allowance), procs <= $max_procs, availGB >= $min_avail, timeout ${timeout_min}m"
echo "$msg" | tee -a "$dir/watch.log"

setsid "$@" > "$dir/run.log" 2>&1 9>&- &
pid=$!
t0=$(date +%s)

# trip stops the run: the command's process group, the test containers, and
# the exec helpers of those containers.
trip() {
	local why=$1 code=$2 ids
	echo "WATCHDOG TRIPPED ($why): conmon=$conmon availGB=$avail procs=$procs" | tee -a "$dir/watch.log"
	kill -9 -- "-$pid" 2>/dev/null
	ids=$("$engine" ps -aq --no-trunc --filter "name=$filter" 2>/dev/null)
	"$engine" ps -q --filter "name=$filter" | xargs -r "$engine" kill >/dev/null 2>&1
	# shellcheck disable=SC2086 # one ID per word
	echo "$(date +%T) killed $(kill_helpers $ids) exec helpers of our or stopped containers" | tee -a "$dir/watch.log"
	echo "exit=$code"
	exit 3
}

while kill -0 "$pid" 2>/dev/null; do
	conmon=$(conmon_count)
	avail=$(awk '/MemAvailable/{print int($2/1048576)}' /proc/meminfo)
	procs=$(ps -u "$(id -u)" --no-headers | wc -l)
	echo "$(date +%T) conmon=$conmon availGB=$avail procs=$procs" >> "$dir/watch.log"
	if [ "$conmon" -gt "$max_conmon" ] || [ "$avail" -lt "$min_avail" ] || [ "$procs" -gt "$max_procs" ]; then
		trip "limit" watchdog
	fi
	if [ "$timeout_min" -gt 0 ] && [ $(($(date +%s) - t0)) -gt $((timeout_min * 60)) ]; then
		trip "ran longer than ${timeout_min}m" timeout
	fi
	sleep 2
done
wait "$pid"; rc=$?
echo "exit=$rc"
echo "conmon: baseline $baseline, peak $(grep -o 'conmon=[0-9]*' "$dir/watch.log" | cut -d= -f2 | sort -n | tail -1), end $(conmon_count)"
grep -E '^(--- |FAIL|PASS|ok )|^\s+--- ' "$dir/run.log" | tail -30
exit $rc
