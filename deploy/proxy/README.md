# Front-door proxy examples

These files show how to put a reverse proxy in front of two synha nodes so
that Matrix traffic always reaches the leader. They go with the `proxy`
traffic backend.

## How it works

Each agent serves `GET /leader` on port 7481 (the agent's private address).
It answers `200` with `X-Synha-Node` and `X-Synha-Epoch` headers only when
that node is the leader and its Synapse is healthy. Otherwise it answers
`503`. The proxy checks both nodes every 2 seconds and sends traffic only to
a node that answers 200. If neither does, the proxy sends traffic nowhere.

After a failover, new requests reach the new leader within about one to two
health-check intervals (roughly 2 to 4 seconds), with no change to the proxy.

## Files

- `haproxy.cfg`: HAProxy with TCP passthrough for TLS. Nodes must terminate
  TLS themselves.
- `Caddyfile`: Caddy terminates TLS and forwards plain HTTP to port 8008 on
  the node.

## Placeholders to replace

| Placeholder | Meaning |
| --- | --- |
| `10.0.0.1`, `10.0.0.2` | Private addresses of node A and node B |
| `matrix.example.com` | Your public Matrix server name (Caddy only) |

Also check the ports: the examples use 7481 for the agent, 8008 for Synapse
(Caddy), and 443 and 8448 on the nodes (HAProxy).

## Caveats

- The proxy is a single point of failure. If it goes down, nobody can reach
  Matrix even though the cluster is healthy. Run it on a host that is not
  one of the two nodes, or accept this limit for now.
- The `/leader` endpoint is unauthenticated and read-only. Keep port 7481
  reachable only from the proxy and the other node.
- If a network partition leaves two nodes both answering 200, both receive
  traffic until the older leader sees the higher epoch and steps down.
- The planned `dns` traffic backend will remove the proxy from the path.
