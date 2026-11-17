#!/bin/sh
# Starts synha containers that the engine could not start because their
# published address did not exist yet (the private link was not up when the
# engine started at boot). The engine does not retry such a start by itself.
# It leaves alone a container that an operator stopped: that one has no error.
: "${WATCH:=synha-agent synha-sshd}"
: "${EVERY:=15}"
while :; do
	for c in $WATCH; do
		st=$(docker inspect -f '{{.State.Status}}|{{.State.Error}}' "$c" 2>/dev/null) || continue
		case "$st" in
		running\|*) ;;
		*"container networking"* | *"cannot assign requested address"* | *"external connectivity"*)
			echo "$(date -u +%FT%TZ) $c is ${st%%|*} after a networking error; starting it"
			docker start "$c" >/dev/null 2>&1 && echo "$(date -u +%FT%TZ) $c started" ;;
		esac
	done
	sleep "$EVERY"
done
