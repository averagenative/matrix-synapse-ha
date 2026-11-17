## Why

Self-hosted Synapse has no free, packaged way to survive the loss of the machine or site it runs on: workers share one Postgres, and Element's HA offering needs Kubernetes and a paid licence. This change delivers the first usable slice of `matrix-synapse-ha`: two nodes, one live Synapse, a continuously replicated standby, and a safe operator-driven failover, without needing a third witness machine.

## What Changes

- Introduce `synha`, a single Go binary that runs as a per-node agent and as the operator CLI.
- Add a leadership abstraction with a `manual` provider: leadership is durable local state plus a monotonically increasing epoch, changed only by operator commands.
- Add a Synapse gate: the agent is the only thing that starts Synapse, and it stops Synapse whenever the node is not the confirmed leader.
- Add fencing for manual mode so a returning old leader never serves alongside a promoted standby.
- Add agent-driven Postgres streaming replication (base backup, promote, rewind, rejoin), async by default with an optional synchronous setting.
- Add continuous push of the media store, signing key, `homeserver.yaml` and appservice registration files from leader to standby.
- Add a pluggable traffic-switching interface with the first backend, `proxy` (a `/leader` health endpoint plus HAProxy and Caddy example configs).
- Add CLI commands: `init`, `join`, `status`, `switchover`, `promote`, `rejoin`.
- Add a container runtime layer supporting Docker and Podman (rootful and rootless), with the agent and all helpers shipped as container images.
- Add compose deployment files for a node that work with `docker compose` and `podman compose`.

Not in this change: the chaos test harness (next change), the DNS traffic backend, Patroni/etcd automatic failover, workers, Redis, bridges, MAS, Kubernetes.

## Capabilities

### New Capabilities
- `leadership`: Node roles, epochs, the leadership provider interface, and the `manual` provider.
- `synapse-gate`: Starting, stopping and health-supervising the Synapse container strictly according to leadership.
- `fencing`: The single-writer invariant and the rules that keep a stale leader from serving.
- `postgres-replication`: Streaming replication setup, promotion, demotion, rewind and lag reporting.
- `media-config-sync`: Replicating media, signing key and configuration files from leader to standby.
- `traffic-switching`: The traffic backend interface and the `proxy` backend.
- `cli`: Operator commands and their safety checks.
- `container-runtime`: Docker and Podman support, rootless operation, container-first distribution, and portable deployment files.

### Modified Capabilities

None. This is the first change in the repository.

## Impact

- New repository contents: Go module (`cmd/synha`, `internal/...`), `deploy/compose`, `deploy/proxy`, `docs`.
- Runtime dependencies: Docker Engine or Podman on each node (nothing else on the host), PostgreSQL 14 or later, a private network link between nodes (for example Tailscale or WireGuard) supplied by the operator.
- The agent needs access to the container engine's API socket. With rootful Docker or Podman that is root-equivalent on the host; with rootless Podman it is limited to the unprivileged user.
- Adopting an existing deployment requires one Postgres restart (to enable `wal_log_hints` and replication access) and making sure nothing but the agent starts the Synapse container (restart policy `no`).
- An inter-agent HTTP API is introduced on the private link, authenticated with a shared cluster token.
