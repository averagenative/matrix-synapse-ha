#!/bin/sh
# Builds the images of the upgrade rehearsal (test/e2e/upgrade_e2e_test.go)
# the way the live runbook does: from a source tarball of each commit (git
# archive), so that nothing uncommitted is in them.
#
#   build-images.sh <engine> <old commit> <new commit>
#
# Tags: localhost/synha-agent:rehearsal-<short> and
# localhost/synha-sync-sshd:rehearsal-<short> for each commit; the
# rehearsal's Synapse and Postgres images are pulled when missing. Prints the
# four image names as SYNHA_E2E_* assignments for the test.
set -eu
engine=$1 old=$2 new=$3
root=$(git rev-parse --show-toplevel)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

build() {
	rev=$1
	short=$(git -C "$root" rev-parse --short "$rev")
	version=$(git -C "$root" describe --tags --always "$rev" 2>/dev/null || echo "$short")
	src=$work/$short
	mkdir -p "$src"
	git -C "$root" archive "$rev" | tar -x -C "$src"
	"$engine" build -q -f "$src/deploy/images/agent/Containerfile" \
		--build-arg VERSION="$version" --build-arg COMMIT="$short" \
		-t "localhost/synha-agent:rehearsal-$short" "$src" >&2
	"$engine" build -q -f "$src/deploy/images/sync-sshd/Containerfile" \
		-t "localhost/synha-sync-sshd:rehearsal-$short" "$src/deploy/images/sync-sshd" >&2
	echo "$short"
}

for img in ghcr.io/element-hq/synapse:v1.167.0 docker.io/library/postgres:15.19-alpine; do
	"$engine" image exists "$img" 2>/dev/null || "$engine" image inspect "$img" >/dev/null 2>&1 || "$engine" pull -q "$img" >&2
done
o=$(build "$old")
n=$(build "$new")
echo "SYNHA_E2E_OLD_AGENT_IMAGE=localhost/synha-agent:rehearsal-$o"
echo "SYNHA_E2E_OLD_SSHD_IMAGE=localhost/synha-sync-sshd:rehearsal-$o"
echo "SYNHA_E2E_AGENT_IMAGE=localhost/synha-agent:rehearsal-$n"
echo "SYNHA_E2E_SSHD_IMAGE=localhost/synha-sync-sshd:rehearsal-$n"
echo "SYNHA_E2E_OLD_COMMIT=$o"
echo "SYNHA_E2E_NEW_COMMIT=$n"
