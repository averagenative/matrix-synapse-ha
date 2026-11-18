## Context

The agent reaches everything it controls through one interface: find a container, inspect it, start, stop, kill, exec into it, run a one-shot helper, and watch events. Docker and Podman implement it over their API socket. The rest of the system (the fence, the serving state machine, Patroni and etcd in automatic mode, file sync) sits above that interface.

## Goals / Non-Goals

**Goals**
- A Kubernetes cluster can be a data node or the witness.
- The single-writer invariant holds with the same strength as on Docker: Synapse and Postgres are started only by the agent, and a stop is believed only when it is confirmed.
- Mixed deployments work.
- The manifests are plain enough to read in one sitting and to adapt.

**Non-Goals**
- An operator or CRDs.
- High availability inside one cluster (use a Postgres operator or ESS for that).
- Spreading one Kubernetes cluster's nodes across sites and treating its zones as matrix-synapse-ha nodes.
- Synapse workers.

## Decisions

### D1. A node is a namespace
Everything one node needs lives in one namespace: the agent, Synapse, Postgres, the sync sidecar, and in automatic mode etcd. Two namespaces in one cluster can form a test cluster, which is what CI uses. A real deployment uses two clusters, or one cluster and one Docker or Podman host.

### D2. Start and stop are a replica count of one or zero
Synapse and Postgres are each a StatefulSet with `replicas: 0` in the manifests. Start sets one, stop sets zero.
- A StatefulSet, not a Deployment: it never runs two pods of the same identity, and it does not start a replacement until the old pod is confirmed gone.
- *Stop is believed only when the pod no longer exists.* A pod on a node that stopped answering stays `Terminating` forever and may still be running. The backend then reports the stop as failed, exactly as when a container engine hangs, and the agent's existing rules apply (no release of the record, no claim).
- Kill deletes the pod with a zero grace period after setting zero replicas, and still requires the pod to be gone. It does not force-delete from the API when the kubelet does not answer, for the same reason.
- "Would something else start it" (the check behind `restart: "no"` on Docker) becomes: the manifest's replica count must be zero, no HorizontalPodAutoscaler may target the workload, and the workload's replica field must have the agent as its only manager (server-side apply field ownership). `init` refuses otherwise and says why.
- GitOps: a controller that syncs `replicas` would undo the agent's start or, worse, start a stopped Synapse. The manifests leave `replicas` out of what is applied after creation, and the guide gives the Argo CD and Flux settings to ignore it. The ownership check above catches the case where this was not done.

### D3. Exec and helpers
Exec uses the pod exec API. The persistent `psql` session works as it does today. One-shot helpers (base backup, rewind) run as bare pods with the Postgres volume mounted and the same image as the running database, found by image ID from the pod status, with `restartPolicy: Never`, deleted afterwards.

### D4. Permissions
A Role in the node's namespace, nothing cluster-wide: read and scale the two StatefulSets by name, read and delete pods, create pods and exec for helpers, read events. The agent's own Deployment has one replica and a `Recreate` strategy, so two agents never run.

### D5. Storage
Postgres needs one ReadWriteOnce volume. The Synapse directory is mounted by Synapse and by the sync sidecar at once. With ReadWriteOnce that works only when both pods are on the same Kubernetes node, so the manifests pin them together with pod affinity; with ReadWriteMany no pinning is needed. Losing the Kubernetes node that holds the volumes is the loss of this matrix-synapse-ha node, which is what the other site is for.

### D6. The link between sites
The agent API, the leader endpoint, Postgres, etcd and the sync sshd must be reachable from the other node and nothing else. The guide covers two ways: the Tailscale operator (one Service per port, exposed on the tailnet), and LoadBalancer or NodePort Services reached over WireGuard. The peer API is plain HTTP in manual mode, so an encrypted link is required, as on Docker.

### D7. Traffic
The proxy backend's leader endpoint is a Service. Inside the cluster an Ingress or Gateway health-checks it the way HAProxy does today; the guide has one example for ingress-nginx and one for Traefik.

### D8. Tests
`kind` in CI: two namespaces as two nodes plus a witness namespace. The manual-mode smoke scenarios and the automatic-mode leader-loss scenario run with the existing monitor, which reads pod lifecycle events in place of container events. Network partitions use NetworkPolicy where the CNI enforces it; scenarios that need more are skipped and reported as skipped.

## Risks / Trade-offs

- A pod stuck `Terminating` on a dead Kubernetes node blocks a clean handover inside that cluster. The other site still takes over through the normal rules. This is stated in the guide.
- Field ownership checks depend on server-side apply metadata, which some tools strip. The check then cannot prove sole ownership and refuses; an override flag exists and the guide says what it gives up.
- More surface to test. The Kubernetes tier is small on purpose, and Docker and Podman stay the reference.

## Open Questions

- A Helm chart is the most asked-for packaging in homelabs. Whether to add one after the Kustomize base has settled.
- Whether to support CloudNativePG as the Postgres layer in automatic mode in place of the Patroni image. It would mean the agent follows a different leader signal, so it is a separate change if wanted.
