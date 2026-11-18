## 1. Engine backend
- [ ] 1.1 Kubernetes client from the pod's service account (in-cluster config), no heavyweight dependency if the plain REST calls suffice
- [ ] 1.2 Find and Inspect: workload by name, pod status, image ID
- [ ] 1.3 Start, Stop, Kill by replica count, with the "pod no longer exists" confirmation
- [ ] 1.4 Exec and the persistent psql session over the pod exec API
- [ ] 1.5 RunOnce as a bare pod with the database volume and image ID
- [ ] 1.6 Events from a pod watch
- [ ] 1.7 AutoStart check: manifest replicas, HPA, field ownership; override flag
- [ ] 1.8 Unit tests against a fake API server, including a pod stuck Terminating

## 2. Manifests
- [ ] 2.1 Kustomize base for a data node: agent Deployment, Synapse and Postgres StatefulSets, sync sidecar, Services, Role and RoleBinding
- [ ] 2.2 Overlays: manual, automatic (Patroni image, etcd StatefulSet), witness
- [ ] 2.3 Storage: ReadWriteOnce with pod affinity, and a ReadWriteMany variant
- [ ] 2.4 `synha` wrapper for `kubectl exec` into the agent pod

## 3. Docs and examples
- [ ] 3.1 Kubernetes guide: what you get, when a single-cluster tool fits better, the link between sites, storage, GitOps settings for Argo CD and Flux
- [ ] 3.2 Example: two k3s clusters and a witness
- [ ] 3.3 Example: one k3s node paired with a Docker host
- [ ] 3.4 Ingress examples for the leader endpoint (ingress-nginx, Traefik)
- [ ] 3.5 README status table and positioning

## 4. Tests
- [ ] 4.1 `kind` harness: two node namespaces and a witness namespace
- [ ] 4.2 Monitor reads pod lifecycle events
- [ ] 4.3 Manual-mode smoke scenarios on `kind`
- [ ] 4.4 Automatic-mode leader loss on `kind`
- [ ] 4.5 Mixed scenario: Docker node and `kind` node
- [ ] 4.6 CI job
