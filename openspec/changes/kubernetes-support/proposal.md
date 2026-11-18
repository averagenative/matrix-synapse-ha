## Why

Many self-hosters run their homelab on Kubernetes (k3s, Talos, microk8s). Today the agent drives a Docker or Podman socket, so those users would have to run Synapse outside their cluster to use this project. Nothing in the design is against Kubernetes: the invariant, the leader record, Patroni and etcd are the same wherever the containers run. What is missing is a way for the agent to start and stop workloads through the Kubernetes API, and manifests to deploy a node.

The project's reason to exist is surviving the loss of a site. A single Kubernetes cluster is usually one site, and for high availability inside one cluster good tools already exist (a Postgres operator, Element's ESS). So this change does not add an operator. It makes a Kubernetes cluster able to be one *node* of a matrix-synapse-ha cluster, next to another Kubernetes cluster or next to a Docker or Podman host.

## What Changes

- Add a third engine backend, `kubernetes`, beside Docker and Podman. The agent runs as a pod and controls Synapse and Postgres by scaling their workloads between zero and one replica, confirms stops by watching the pod go away, and runs helper tasks as short-lived pods.
- Ship manifests for a data node and for a witness: a Kustomize base with overlays for manual and automatic mode, with namespace-scoped RBAC that lets the agent touch only its own workloads.
- Support mixed clusters: one node on Kubernetes and the other on Docker or Podman, since the peer protocol and etcd do not care.
- Document the cross-site link on Kubernetes (Tailscale operator, or a LoadBalancer or NodePort reached over WireGuard), storage requirements, and how to stop a GitOps controller from reverting the replica count the agent sets.
- Add worked examples for k3s: two clusters and a witness; one k3s node paired with a Docker host.
- Test in CI with `kind`: the manual-mode smoke scenarios and the automatic-mode leader-loss scenario, with the same single-writer monitor.
- State in the README what Kubernetes users get from this project and when a single-cluster tool is the better choice.
- Depends on `auto-mode-failover` and `release-packaging` (published images). Not an operator, no CRDs, no Helm chart in this change.

## Capabilities

### New Capabilities
- `kubernetes-engine`: The agent's Kubernetes backend, what it requires of the workloads it controls, its permissions, and the deployment manifests.

### Modified Capabilities
None. The Kubernetes test tier is a requirement of `kubernetes-engine`.

## Impact

- New code: a Kubernetes implementation of the engine interface (`internal/engine`), using the API directly with the pod's service account.
- New files: `deploy/kubernetes/` (base, overlays, examples), a CI job.
- Docs: a Kubernetes guide; the README's status table and positioning; the social preview image already says "Kubernetes planned".
- No change to the protocol, the state machine, or Docker and Podman behaviour.
