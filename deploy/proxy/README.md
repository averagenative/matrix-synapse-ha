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
- `traefik/traefik.yml` and `traefik/dynamic.yml`: Traefik v3 terminates TLS
  and forwards plain HTTP to port 8008 on the node. See
  [Traefik](#traefik).
- `haproxy-on-node.cfg`: HAProxy in a container on each node, behind that
  node's existing TLS proxy. It reaches the local node by container name. Use
  it when you have no third machine and want either site to be an entry
  point. This is the layout of the first live deployment.

## Placeholders to replace

| Placeholder | Meaning |
| --- | --- |
| `10.0.0.1`, `10.0.0.2` | Private addresses of node A and node B |
| `matrix.example.com` | Your public Matrix server name (Caddy and Traefik) |
| `admin@example.com` | Your ACME account contact address (Traefik only) |

Also check the ports: the examples use 7481 for the agent, 8008 for Synapse
(Caddy and Traefik), and 443 and 8448 on the nodes (HAProxy).

## Traefik

The Traefik example uses the file provider. `dynamic.yml` defines one
`loadBalancer` service with both nodes' Synapse URLs as servers and a
`healthCheck` on `GET /leader` at port 7481, checked every 2 seconds with a
1 second timeout and `status: 200`. Traefik removes a node from rotation
when the check fails and returns 503 to clients when no node is in rotation.

To run it:

1. Replace the placeholders in `dynamic.yml` and `traefik.yml`.
2. Run Traefik v3 with both files and a writable ACME storage directory.
   For example:

   ```sh
   podman run -d --name traefik --network host \
     -v ./traefik/traefik.yml:/etc/traefik/traefik.yml:ro,Z \
     -v ./traefik/dynamic.yml:/etc/traefik/dynamic.yml:ro,Z \
     -v traefik-acme:/letsencrypt:Z \
     docker.io/library/traefik:v3.6
   ```

   Rootless Podman cannot bind ports below 1024 by default. Use a rootful
   engine, or lower `net.ipv4.ip_unprivileged_port_start`.

Do not use Docker labels for this. Labels configure Traefik from containers
that run on the same engine as Traefik, and each label set describes one
container. Your two Synapse servers run on other machines, and which one
is the backend changes at each failover. The file provider is the way to
describe two remote servers behind one health check.

Traefik does not close connections that are already open to the old leader.
Open connections end when Synapse stops on that node, and clients reconnect
through the proxy.

The example sets `allowEncodedSlash: true` on the client and federation
entry points because Matrix event IDs in room version 3 can contain an
encoded slash, and Traefik v3 rejects those by default.

### What was tested

Traefik v3.6.25 ran in Podman with `--network host`, against two local
stand-in servers on `127.0.0.1` and `127.0.0.2`. Each stand-in answered on
port 8008 with its own name and on port 7481 with `200` or `503` on
`GET /leader`. The routers used plain HTTP entry points because the test
had no certificate. The load balancer and health check were the ones in
`dynamic.yml`.

- With node A answering 200 and node B answering 503, all 6 of 6 client
  requests and the federation request reached node A.
- After swapping the two answers, all 6 of 6 requests reached node B within
  5 seconds.
- With both answering 503, Traefik returned 503.
- With both answering 200, requests alternated between the two nodes. This
  is the split-leader case described in the caveats.
- A path with `%2F` and `%21` reached the backend with
  `allowEncodedSlash: true`.

The tests did not cover TLS, ACME certificate issuance, or a real Synapse.
`traefik.yml` was loaded by Traefik with test port overrides and produced
no configuration errors.

## Caveats

- The proxy is a single point of failure. If it goes down, nobody can reach
  Matrix even though the cluster is healthy. Run it on a host that is not
  one of the two nodes, or accept this limit for now.
- The `/leader` endpoint is unauthenticated and read-only. Keep port 7481
  reachable only from the proxy and the other node.
- If a network partition leaves two nodes both answering 200, both receive
  traffic until the older leader sees the higher epoch and steps down.
  The Caddy example (`lb_policy first`) prefers the first listed node.
  HAProxy and Traefik alternate between the two.
- A proxy that runs on one of the nodes, in a container, often cannot reach
  ports published on its own host's private address: the host firewall drops
  traffic from the container network. The health check then times out and the
  proxy never routes to its own node. Reach the local node by container name
  instead, as [`haproxy-on-node.cfg`](haproxy-on-node.cfg) does. That example
  is for a proxy on each node behind the node's existing TLS proxy, so either
  site can be the entry point.
- Until `synha init` has run on the first node, no node answers 200, so a
  proxy that is already in the path returns errors. Put the proxy in the path
  after `init`, or run `init` right after you recreate the containers.
- The planned `dns` traffic backend will remove the proxy from the path.
