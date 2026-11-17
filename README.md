# matrix-synapse-ha

High availability and automatic failover for self-hosted Matrix Synapse homeservers.

> **Status: early development. Not ready for production use.**

`matrix-synapse-ha` runs one Synapse homeserver across two machines in
different places. One node serves; the other holds a continuously replicated
copy and takes over when the first is lost. It is **active/passive**: only one
node ever runs Synapse at a time, because two servers answering for the same
Matrix server name corrupt federation.

- **Manual mode** (two nodes): the standby stays seconds behind, and you fail
  over with one command.
- **Automatic mode** (two nodes plus a small witness): leader election and
  failover with no one awake. Planned.

It runs in containers on Docker or Podman, and is driven by a single tool,
`synha`.

## Limits to know about

- Failing over with asynchronous replication can lose the last few seconds of
  messages. Synchronous replication is available at the cost of write stalls
  when the link between sites drops.
- Other Matrix servers follow a failover only after their DNS and delegation
  caches expire, which can take minutes. Their messages are delayed, not lost.
- Workers, Redis, bridges and Matrix Authentication Service are not covered yet.

## Development

```
make build   # bin/synha
make test
```

The design and specifications live in [`openspec/`](openspec/).

## Licence

MIT. This is an unofficial community project. It is not affiliated with or
endorsed by Element or the Matrix.org Foundation.
