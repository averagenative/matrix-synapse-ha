#!/bin/sh
# Prepares the host keys and the sync key, then runs sshd in the foreground.
set -eu

state=/etc/synha-sshd
keys="$state/authorized_keys"

mkdir -p "$state"

# Host keys are generated once and kept in the persistent directory.
for t in ed25519 rsa; do
	if [ ! -s "$state/ssh_host_${t}_key" ]; then
		ssh-keygen -q -t "$t" -N "" -f "$state/ssh_host_${t}_key"
	fi
done
chmod 0600 "$state"/ssh_host_*_key

# The agent writes the sync key during `synha init` or `synha join`, which
# may be after this container first starts. Wait for it instead of exiting,
# so the container does not sit in a restart loop on a new node. The host
# keys above already exist by now, which `join` needs in order to pin them.
if [ ! -s "$keys" ]; then
	echo "entrypoint: waiting for the sync key at $keys (written by synha init or join)" >&2
	while [ ! -s "$keys" ]; do sleep 2; done
fi

# sshd's StrictModes wants root-owned files, so install a copy rather than
# trusting the owner of the mounted file.
install_keys() {
	install -d -m 0700 -o root -g root /root/.ssh
	install -m 0600 -o root -g root "$keys" /root/.ssh/authorized_keys.new
	mv /root/.ssh/authorized_keys.new /root/.ssh/authorized_keys
}
install_keys

# Pick up a changed key (for example after the peer is replaced) without a
# restart. sshd reads authorized_keys on every login.
(
	while sleep 5; do
		if [ -s "$keys" ] && ! cmp -s "$keys" /root/.ssh/authorized_keys; then
			install_keys && echo "entrypoint: sync key updated" >&2
		fi
	done
) &

# Alpine ships root with a locked password; sshd refuses locked accounts
# even for key logins. "*" keeps passwords impossible but allows keys.
sed -i 's/^root:[^:]*:/root:*:/' /etc/shadow

mkdir -p /run/sshd
exec /usr/sbin/sshd -D -e -f /etc/ssh/sshd_config
