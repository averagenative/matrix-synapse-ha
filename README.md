# matrix-synapse-ha

High availability and automatic failover for self-hosted Matrix Synapse homeservers.

> **Status: early development. Not ready for production use.** Manual mode
> is implemented. Automatic mode is planned and is not available. The software
> is not yet proven in production.

`matrix-synapse-ha` runs one Synapse homeserver across two machines in
different places. One node serves; the other holds a continuously replicated
copy and takes over when the first is lost. It is **active/passive**: only one
node ever runs Synapse at a time, because two servers answering for the same
Matrix server name corrupt federation.

| Mode | Nodes | Failover | Status |
|---|---|---|---|
| **Pair** | 2 data nodes | Manual: the standby stays seconds behind, and you fail over with one command | Implemented |
| **Pair + witness** | 2 data nodes and 1 small voter that holds no data | Automatic, by majority vote | Planned |
| **Trio** | 3 data nodes | Automatic, and a standby remains after one node is lost | Planned |

Each mode builds on the one before it. In every mode only one node serves at a
time, and automatic modes tolerate the loss of any one node.

It runs in containers on Docker or Podman, and is driven by a single tool,
`synha`.

## Limits to know about

- Failing over with asynchronous replication can lose the last few seconds of
  messages. Synchronous replication is available at the cost of write stalls
  when the link between sites drops.
- Other Matrix servers follow a failover only after their DNS and delegation
  caches expire, which can take minutes. Their messages are delayed, not lost.
- Workers, Redis, bridges and Matrix Authentication Service are not covered yet.

## Documentation

Start with the [documentation index](docs/README.md).

- [Quickstart](docs/quickstart.md): adopt an existing Compose-based Synapse,
  add a standby, and put a proxy in front.
- [How it works](docs/how-it-works.md): leader, standby, epoch, and fencing.
- [Failure modes](docs/failure-modes.md): what happens when things fail, and
  the data-loss caveats.
- [Runbooks](docs/runbooks.md): switchover, failover, rejoin, and rollback.
- [Configuration](docs/configuration.md): every setting.
- [Proxy examples](deploy/proxy/README.md): HAProxy, Caddy, and Traefik.

## Development

```
make build   # bin/synha
make test
```

The design and specifications live in [`openspec/`](openspec/).

## Licence

MIT. This is an unofficial community project. It is not affiliated with or
endorsed by Element or the Matrix.org Foundation.
