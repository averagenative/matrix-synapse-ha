## ADDED Requirements

### Requirement: Witness converts to a data node
`synha witness convert` SHALL turn a witness into a data node in place, without changing coordination store membership. It SHALL run preflight checks for capacity and cluster health, SHALL be resumable, and SHALL change the node's role to `data` only after it is a streaming standby. Quorum SHALL hold throughout.

#### Scenario: Successful conversion
- **WHEN** `witness convert` runs on a witness of a healthy pair + witness cluster
- **THEN** the node becomes a streaming standby, the coordination store keeps three healthy members, and the leader keeps serving

#### Scenario: Machine too small
- **WHEN** the machine lacks the disk space for a copy of the database and media store
- **THEN** the command fails before changing anything and states the shortfall

#### Scenario: Interrupted conversion
- **WHEN** the command is interrupted while the base backup runs
- **THEN** the node is still a witness and a voter, and re-running continues the conversion
