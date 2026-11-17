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
Coordination store traffic between nodes and from agents SHALL be authenticated and encrypted with credentials issued at cluster setup, independent of the private link.

#### Scenario: Unauthenticated client
- **WHEN** a client without cluster credentials connects to a coordination store member
- **THEN** the connection is refused

### Requirement: Witness health is visible
`status` on any node SHALL show each coordination store member's health and whether the cluster currently has quorum and can tolerate one more failure.

#### Scenario: Witness down
- **WHEN** the witness is unreachable
- **THEN** `status` on the data nodes shows the witness member as unhealthy and warns that fault tolerance is lost
