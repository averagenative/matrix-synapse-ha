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
- The container's host keys are created on first start and kept in
  `/etc/synha-sshd`, so the leader can pin them in `known_hosts`.

The sentinel `/data/.synha-root` must exist in the standby's volume (`synha join`
creates it). Without it every push fails with a clear message and writes nothing.

## Mounts

| Mount | Purpose |
| --- | --- |
| `/data` | The synced volume. Use the same volume and path Synapse uses. |
| `/etc/synha-sshd` | Persistent volume for the host keys. |
| `/etc/synha-sshd/authorized_keys` | Read-only file: the restricted key line. |

If the path of the synced volume is not `/data`, change it in the
`synha-rrsync` part of the key line and mount the volume there.

## Run

```sh
podman build -t synha-sync-sshd deploy/images/sync-sshd
podman run -d --name synha-sync-sshd \
  -p 2222:2222 \
  -v synapse-data:/data \
  -v synha-sshd-keys:/etc/synha-sshd \
  -v ./authorized_keys:/etc/synha-sshd/authorized_keys:ro \
  synha-sync-sshd
```

Publish the port only on the private link between the nodes. Read the host
key to pin on the leader with
`podman exec synha-sync-sshd cat /etc/synha-sshd/ssh_host_ed25519_key.pub`.
