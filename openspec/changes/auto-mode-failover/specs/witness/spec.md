## ADDED Requirements

### Requirement: Witness is a voter that holds no data
A witness node SHALL run a coordination store member and a minimal agent only. It SHALL NOT run Postgres or Synapse, SHALL NOT receive media, configuration or the signing key, and SHALL NOT be eligible to become leader.

#### Scenario: Both data nodes lost
- **WHEN** both data nodes are down and only the witness remains
- **THEN** nothing serves the homeserver and the witness holds no homeserver data

#### Scenario: Witness compromise exposure
- **WHEN** the contents of a witness node are inspected
- **THEN** they include no database contents, media or signing key

### Requirement: Witness placement guidance
`synha witness init` and the documentation SHALL state that the witness must be in a different failure domain from both data nodes. The command SHALL warn when the witness appears to share a network with a data node.

#### Scenario: Witness in the same network as a data node
- **WHEN** `witness init` detects that its address is in the same network as a data node's
- **THEN** it prints a warning explaining that one outage could remove two voters, and asks for confirmation

### Requirement: Secured coordination traffic
Coordination store traffic between nodes and from agents SHALL be authenticated and encrypted with mutual TLS, using certificates that the cluster CA issued at setup, independent of the private link. The store SHALL compact its history periodically and SHALL have a stated space quota, so that it does not fill up.

#### Scenario: Unauthenticated client
- **WHEN** a client without cluster credentials connects to a coordination store member
- **THEN** the connection is refused

#### Scenario: History stays short
- **WHEN** the cluster runs for longer than the compaction retention
- **THEN** the store compacts old revisions by itself and its database stays below the quota

### Requirement: Witness holds no passwords or cluster token
The witness SHALL receive only the CA certificate, its own certificate and key, and the coordination store settings. It SHALL NOT receive the database passwords, the Patroni passwords or the cluster token, and SHALL NOT be able to enroll as a data node, because join tokens work once and only for their node.

#### Scenario: Files on the witness
- **WHEN** the witness's configuration directory is inspected after enrolment
- **THEN** it holds no `secrets.yaml`, no replication password and no cluster token

#### Scenario: Witness presents a data node's role
- **WHEN** the witness tries to enroll as a data node
- **THEN** the issuing node refuses, because its token is bound to the witness's node ID

### Requirement: Witness health is visible
`status` on any node SHALL show each coordination store member's health and whether the cluster currently has quorum and can tolerate one more failure.

#### Scenario: Witness down
- **WHEN** the witness is unreachable
- **THEN** `status` on the data nodes shows the witness member as unhealthy and warns that fault tolerance is lost
