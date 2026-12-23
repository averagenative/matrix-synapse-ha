## ADDED Requirements

### Requirement: Kubernetes engine backend
The agent SHALL be able to control Synapse and Postgres through the Kubernetes API when it runs as a pod, with the same operations and guarantees as the Docker and Podman backends.

#### Scenario: Start
- **WHEN** the agent starts Synapse on a Kubernetes node
- **THEN** it sets the Synapse StatefulSet to one replica and reports Synapse running only once the pod is running

#### Scenario: Stop confirmed
- **WHEN** the agent stops Synapse and the pod is deleted within the stop timeout
- **THEN** the stop is reported as done

#### Scenario: Stop not confirmed
- **WHEN** the agent stops Synapse and the pod still exists, in any phase, when the stop and kill have run out of time
- **THEN** the stop is reported as failed, and the agent does not release the leader record or report Synapse as stopped

### Requirement: Only the agent starts the workloads
On Kubernetes, `init` and `join` SHALL refuse a Synapse or Postgres workload that something other than the agent could start: a replica count other than zero in the applied manifest, a HorizontalPodAutoscaler that targets it, or a replica field managed by another field manager.

#### Scenario: GitOps controller owns the replica count
- **WHEN** `init` runs and the Synapse StatefulSet's replica field is managed by a GitOps controller
- **THEN** `init` refuses, names the manager, and points to the guide's setting for ignoring that field

### Requirement: Namespace-scoped permissions
The shipped manifests SHALL grant the agent permissions only inside its own namespace, and only on the workloads, pods and events it needs.

#### Scenario: No cluster-wide access
- **WHEN** the manifests are applied
- **THEN** no ClusterRole or ClusterRoleBinding is created for the agent

### Requirement: Manifests for a node and a witness
The project SHALL ship Kustomize manifests that deploy a data node in manual mode, a data node in automatic mode, and a witness, each in one namespace, using the published images.

#### Scenario: Data node from the base
- **WHEN** an operator applies the manual-mode overlay with their server name and storage class and runs `synha init` in the agent pod
- **THEN** the node becomes leader and Synapse serves

### Requirement: Mixed clusters
A cluster SHALL be able to have one node on Kubernetes and another on Docker or Podman.

#### Scenario: Switchover between engines
- **WHEN** the leader runs on a Docker host and the standby on Kubernetes, and an operator runs `synha switchover`
- **THEN** leadership moves with the same guarantees as between two Docker hosts

### Requirement: Kubernetes test tier
Continuous integration SHALL run, on `kind`, the manual-mode smoke scenarios and the automatic-mode leader-loss scenario with the single-writer monitor.

#### Scenario: Leader namespace lost
- **WHEN** every pod of the leader's namespace is deleted and kept from returning
- **THEN** the other node takes over and at no time do two Synapse pods run
