# sync-sshd

The standby's half of synha file sync: a small sshd container that accepts
exactly one thing, an `rsync` push into the synced volume.

The leader's agent runs `rsync` over SSH to this container. The container
mounts the same volume at the same path as Synapse's data, so a file keeps its
path and ownership on the standby.

## What it accepts

- Key authentication only, on port 2222. No passwords, no keyboard-interactive.
- Login as `root`, only through a forced command. Root is deliberate: synced
  files must keep their owners. The key's `authorized_keys` line is
  `command="synha-rrsync /data",restrict ...`, so the key can only write under
  `/data`, and only when `/data/.synha-root` exists (a wrapper around
  `rrsync -wo`; it refuses when the volume is not mounted): no shell, no other command, no tty, no forwarding, no reading.
  `synha join` prints this line. `filesync.AuthorizedKeyEntry` builds it.
- Only while this node takes pushes (design D40). The node's synha agent writes
  `/etc/synha-sshd/receive` while the node is a standby and removes it before
  the node starts Synapse. Without it, `synha-rrsync` refuses the push. When
  the file goes while a push runs, `synha-rrsync` stops that push within about
  a second (rsync's `--delete-after` deletes nothing unless the transfer had
  already ended). It holds `/etc/synha-sshd/receive.lock` for as long as the
  push runs, so that the agent can tell when none runs any more. A former
  leader whose sync runs on can therefore never write into the node that
  serves now. The agent and this container must both run a version with
  D40: an older agent writes no marker, and this container then refuses
  every push.
- For a while after this node served, what a push deletes or replaces is kept, not removed (design D42). While the marker's `rescue_until` is in the future, `synha-rrsync` adds `--backup-dir=.synha-rescue/<stamp>` to the rsync command, so rsync moves each such file to `/data/.synha-rescue/<UTC time>.<PID>/` at its path under `/data`. It makes `/data/.synha-rescue` owner-only if it is missing, keeps nothing if it is not a directory, and removes an empty stamp after the push. The agent removes kept files after `sync.rescue_keep`. A change of `rescue_until` alone does not stop a push that runs.
- The container's host keys are created on first start and kept in
  `/etc/synha-sshd`, so the leader can pin them in `known_hosts`.

The sentinel `/data/.synha-root` must exist in the standby's volume (`synha join`
creates it). Without it every push fails with a clear message and writes nothing.

## Mounts

| Mount | Purpose |
| --- | --- |
| `/data` | The synced volume. Use the same volume and path Synapse uses. |
| `/etc/synha-sshd` | Persistent volume shared with the node's synha agent. It holds the host keys, `authorized_keys` (the restricted key line, which the agent writes there when `sync.authorized_keys_file` is `/etc/synha-sshd/authorized_keys`), and the agent's `receive` and `receive.lock` (D40). |

The agent writes `receive` in the directory of `sync.authorized_keys_file`,
so that file must be in the volume the sidecar mounts at `/etc/synha-sshd`, as
in the compose files. A key file mounted on its own leaves the sidecar without
the marker, and every push is refused.

If the path of the synced volume is not `/data`, change it in the
`synha-rrsync` part of the key line and mount the volume there.

## Run

```sh
podman build -t synha-sync-sshd deploy/images/sync-sshd
podman run -d --name synha-sync-sshd \
  -p 2222:2222 \
  -v synapse-data:/data \
  -v synha-sshd-keys:/etc/synha-sshd \
  synha-sync-sshd
```

Mount the same `synha-sshd-keys` volume at `/etc/synha-sshd` in the agent's
container, and set `sync.authorized_keys_file: /etc/synha-sshd/authorized_keys`
in its configuration.

Publish the port only on the private link between the nodes. Read the host
key to pin on the leader with
`podman exec synha-sync-sshd cat /etc/synha-sshd/ssh_host_ed25519_key.pub`.
