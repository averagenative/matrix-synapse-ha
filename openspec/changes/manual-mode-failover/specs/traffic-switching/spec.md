## ADDED Requirements

### Requirement: Traffic backend interface
The agent SHALL direct client and federation traffic through a pluggable traffic backend with two operations: announce the leader and epoch, and read the currently announced leader and epoch. The backend SHALL be selected by configuration.

#### Scenario: Backend selected by configuration
- **WHEN** the configuration names the `proxy` backend
- **THEN** the agent uses it for announcing and reading the leader, with no code path specific to that backend outside the backend itself

### Requirement: Announce follows leadership
The agent SHALL announce only after Synapse is running and healthy on the new leader, and SHALL withdraw its announcement before stopping Synapse when leaving leadership.

#### Scenario: Promotion
- **WHEN** a node becomes leader
- **THEN** traffic is directed to it only after its Synapse passes a health check

#### Scenario: Demotion
- **WHEN** a node leaves leadership
- **THEN** it stops presenting itself as leader before Synapse is stopped

### Requirement: Proxy backend leader endpoint
With the `proxy` backend, each agent SHALL serve an unauthenticated, read-only HTTP endpoint that returns a success status and the node's epoch when the node is leader with a healthy Synapse, and a failure status otherwise.

#### Scenario: Leader is healthy
- **WHEN** a reverse proxy requests the endpoint on the leader
- **THEN** it receives a success status and a header carrying the epoch

#### Scenario: Standby
- **WHEN** a reverse proxy requests the endpoint on a standby
- **THEN** it receives a failure status

#### Scenario: Leader with Synapse down
- **WHEN** the node is leader but Synapse is failing its health check
- **THEN** the endpoint returns a failure status

### Requirement: Proxy example configurations
The project SHALL ship working example configurations for HAProxy and Caddy that route the Matrix client and federation endpoints to whichever node's leader endpoint reports success.

#### Scenario: Failover through the proxy
- **WHEN** leadership moves from node A to node B
- **THEN** a proxy using the example configuration routes new requests to node B after its health-check interval, with no manual proxy change
