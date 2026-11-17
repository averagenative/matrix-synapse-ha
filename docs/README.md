# Documentation

`matrix-synapse-ha` (`synha`) runs one Matrix Synapse homeserver across two
nodes on Docker or Podman. One node serves and the other holds a replicated
copy. This documentation covers manual mode, where you decide when to fail
over. Automatic mode with a witness node is planned and is not available.

The project is in early development and is not yet proven in production.

## Start here

- [Quickstart](quickstart.md): adopt an existing Compose-based Synapse, add a
  standby on a second machine, and put a proxy in front.

## Understand it

- [How it works](how-it-works.md): active/passive operation, leader, standby,
  and epoch, what the agent does, and the fencing rules.
- [Failure modes](failure-modes.md): what happens when a node, the link, or a
  service fails, and the data-loss caveats you must accept.

## Operate it

- [Runbooks](runbooks.md): planned switchover, failover after losing the
  leader, rejoin, forced start, recovery from a failed switchover, and
  rolling back to a single node.
- [Configuration](configuration.md): every setting in the node configuration.

## Deploy it

- [Node stack](../deploy/compose/README.md): the Compose files for one node.
- [Front-door proxy examples](../deploy/proxy/README.md): HAProxy, Caddy, and
  Traefik configurations that send traffic to the leader.
- [Sync sidecar](../deploy/images/sync-sshd/README.md): the sshd container
  that receives file sync on the standby.

## Design and specifications

The design and requirements live in [`openspec/`](../openspec/). The
documentation above describes what the code does. If the two differ, the code
is correct, and the difference is a bug in one of them.
