# matrix-synapse-ha

![matrix-synapse-ha: high availability for self-hosted Matrix Synapse homeservers. A leader node replicates to a standby, with a witness as tie-breaker.](docs/assets/social-preview.png)

High availability and automatic failover for self-hosted Matrix Synapse homeservers.

`matrix-synapse-ha` has two modes. In manual mode you decide when to fail
over, and one command does it. In automatic mode a witness, Patroni and etcd
elect the leader, and the standby takes over by itself. Automatic mode is
built and tested, but it has not run a real homeserver yet.

It is **active/passive**. Exactly one node serves at a time, never two. Two
servers answering for the same Matrix server name corrupt federation, so the
design refuses to allow it.

This is an unofficial community project. It is not affiliated with or endorsed
by Element or the Matrix.org Foundation.

## Status

The project is pre-1.0 and young. Manual mode has run one small real
homeserver since November 2026, through planned switchovers, a failover drill
and unplanned reboots of one node. That is one deployment, not a track record.
Automatic mode passes its test suites on Docker and Podman, and its serving
logic is model-checked, but no real homeserver runs on it yet. Treat both
accordingly and keep backups.

| Capability | Status |
|---|---|
| Two nodes, manual failover (`init`, `join`, `switchover`, `promote`, `rejoin`) | Built |
| Postgres streaming replication, file sync, fencing by epoch | Built |
| Docker and Podman (rootless included) | Built, tested in CI |
| End-to-end test suite with two full nodes | Built, still growing |
| Automatic failover with a witness (Patroni and etcd) | Built, tested in CI, not yet run in production |
| Three data nodes | Planned |
| Kubernetes: a cluster as a node, with manifests and k3s examples | Planned |
| DNS traffic backend | Planned |
| Release packaging | Planned |

Not covered yet: Synapse workers, Redis, bridges, and Matrix Authentication
Service.

### Kubernetes

Docker and Podman come first because that is where most small homeservers
run, not because the project is against Kubernetes. Support for homelab
clusters (k3s, Talos, microk8s) is planned: the agent will control Synapse and
Postgres through the Kubernetes API, so a cluster can be one node of a
matrix-synapse-ha pair, next to another cluster or next to a Docker or Podman
host. The plan is in
[`openspec/changes/kubernetes-support`](openspec/changes/kubernetes-support/proposal.md).

This project is about surviving the loss of a site. For high availability
inside a single Kubernetes cluster, a Postgres operator or Element's ESS is
the better fit, and the two approaches combine well.

## Why it exists

Synapse has no free, packaged way to survive the loss of a site. If your
homeserver machine dies, your server is down until you restore it by hand.
`matrix-synapse-ha` keeps a second node close behind and gives you a safe,
checked way to move to it.

## How it works

- One node is the **leader** and runs Synapse. The other is the **standby**.
- Each node stores an **epoch**. It rises by one on every change of leader. A
  node that sees a higher epoch stops serving, which fences a stale leader.
- The `synha` agent on each node is the only thing that starts Synapse. Your
  container engine never restarts it on its own.
- Postgres streaming replication copies the database to the standby.
- File sync copies the media store and the signing key to the standby.
- A reverse proxy in front follows the leader.

For the details, read [How it works](docs/how-it-works.md).

Automatic mode adds a third machine, the witness, and runs Postgres under
Patroni with a three-member etcd. Start with
[`deploy/compose/auto/README.md`](deploy/compose/auto/README.md) and the
[Automatic mode runbooks](docs/auto-runbooks.md).

## Data-loss caveats

- Failing over after you lose the leader can lose the last few seconds of
  writes, because replication is asynchronous by default.
- A planned `switchover` loses nothing.
- Other Matrix servers follow a failover only after their DNS and delegation
  caches expire.

Read [Failure modes](docs/failure-modes.md) before you rely on this.

## Requirements

- Two machines, each running Docker or Podman 4.4 or later. Rootless Podman
  works.
- For automatic mode, a third small machine for the witness, at a different
  site and provider than both data nodes.
- A private link between them, such as WireGuard or Tailscale.
- An existing Synapse on Postgres 14 or later, run with Compose.
- A reverse proxy host for the public name.

No host packages are needed beyond the container engine. Everything else runs
in containers.

## Get started

Follow the [Quickstart](docs/quickstart.md). It adopts your existing Synapse,
adds a standby, and puts a proxy in front. The
[documentation index](docs/README.md) lists everything else.

## Commands

| Command | What it does |
|---|---|
| `synha init` | Makes this existing Synapse server the first cluster node and prints a join token. |
| `synha join` | Adds this node to the cluster as the standby. |
| `synha status` | Shows the state of this node and its peer. |
| `synha switchover` | Hands leadership to the standby with no data loss. Run it on the leader. |
| `synha promote` | Makes this node the leader after you lose the old one (manual failover). |
| `synha rejoin` | Brings a former leader back as a standby. |
| `synha start` | Starts Synapse on a leader that is waiting for your confirmation. |

`init` and `join` refuse to continue if the engine could restart a Postgres or
Synapse container on its own. See the [Runbooks](docs/runbooks.md) and the
[Configuration](docs/configuration.md) reference.

## Development

```sh
make build         # builds bin/synha
make test          # unit tests with the race detector
make lint          # go vet and golangci-lint
make integration   # runs against a real engine (SYNHA_TEST_ENGINE=docker or podman)
make e2e           # two full nodes through failover and partition
```

Warning: `make e2e` starts two complete nodes, each with Synapse, Postgres, an
agent, and a sync sidecar. Run it on a machine with plenty of CPU, memory, and
time.

CI runs the unit, integration, and end-to-end tests on both Docker and Podman.

The project plans its work with OpenSpec. Each change has a proposal and a task
list under [`openspec/changes/`](openspec/changes/). The planned modes above
each have a change there.

## License

MIT. See [LICENSE](LICENSE).
