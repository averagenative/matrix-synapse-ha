## ADDED Requirements

### Requirement: Docker and Podman are both supported
The agent SHALL manage containers through a container runtime interface with drivers for Docker Engine and for Podman, selected by configuration or detected from the available socket. Every feature of the system SHALL work on both, and a cluster SHALL be allowed to mix them across nodes.

#### Scenario: Podman node
- **WHEN** the agent runs on a node whose only container engine is Podman
- **THEN** it starts, stops and inspects the Synapse and Postgres containers and all commands work as on Docker

#### Scenario: Mixed cluster
- **WHEN** one data node runs Docker and the other runs Podman
- **THEN** `join`, replication, file sync, `switchover` and `promote` all work between them

#### Scenario: No usable engine
- **WHEN** the agent cannot reach a Docker or Podman API socket
- **THEN** it exits with a message naming the socket paths it tried and how to enable the engine's API

### Requirement: Rootless operation
The system SHALL work with rootless Podman and with rootful Docker or Podman. The documentation SHALL list anything that needs additional privileges.

#### Scenario: Rootless Podman data node
- **WHEN** a data node runs everything under an unprivileged user with rootless Podman
- **THEN** manual-mode operation works, and `status` reports any feature that is unavailable without extra privileges

### Requirement: Container-first distribution
The agent and every helper it needs SHALL be delivered as container images, and a node SHALL need no host packages beyond a supported container engine. Operator commands SHALL be runnable through the agent container. A host binary MAY also be provided.

#### Scenario: Fresh node
- **WHEN** an operator sets up a node that has only a container engine installed
- **THEN** they can run `init`, `join` and every other command without installing anything else on the host

### Requirement: Managed containers are found by name or label
The agent SHALL locate the Synapse and Postgres containers by a configured container name or label, and SHALL NOT depend on labels that only one compose tool sets.

#### Scenario: Stack created by podman compose
- **WHEN** the stack was created with `podman compose`
- **THEN** the agent finds the Synapse and Postgres containers from its configuration

#### Scenario: Container not found
- **WHEN** no container matches the configured name or label
- **THEN** the agent reports which name or label it looked for and lists the containers it can see

### Requirement: Portable deployment files
The shipped compose files SHALL work unchanged with `docker compose` and `podman compose`, SHALL reference images by fully qualified name, and SHALL work on hosts with SELinux enforcing.

#### Scenario: SELinux host
- **WHEN** the example stack is started on a host with SELinux enforcing
- **THEN** the containers can read and write their volumes and the agent can reach the engine socket without disabling SELinux

#### Scenario: Unqualified image names
- **WHEN** the example stack is started with Podman on a host with no default registry configured
- **THEN** every image resolves without a prompt
