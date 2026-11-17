## ADDED Requirements

### Requirement: witness init sets up a witness node
`synha witness init` SHALL join a node to the cluster as a witness using the cluster token: obtain coordination credentials, start the coordination store member and the minimal agent, and verify that the node can reach both data nodes.

#### Scenario: Successful witness setup
- **WHEN** `witness init` runs with a valid peer address and token on a machine that can reach both data nodes
- **THEN** the coordination store reports three healthy members

#### Scenario: Cannot reach a data node
- **WHEN** `witness init` cannot reach one of the data nodes
- **THEN** it fails with the unreachable address and makes no change to the cluster

### Requirement: enable-auto migrates a manual-mode cluster
`synha enable-auto` SHALL convert a healthy manual-mode cluster with a reachable witness to auto mode without rebuilding the database. It SHALL run preflight checks first, tell the operator the expected outage before the step that causes it, be resumable after interruption, and preserve epoch ordering.

#### Scenario: Successful migration
- **WHEN** `enable-auto` runs on a healthy cluster with a witness
- **THEN** the same node is leader afterwards, the standby is streaming under Patroni, and no committed data is missing

#### Scenario: Preflight fails
- **WHEN** the standby is not streaming or the witness is unreachable
- **THEN** `enable-auto` fails before changing anything

#### Scenario: Interrupted migration
- **WHEN** `enable-auto` is interrupted after converting the standby
- **THEN** the leader is still serving in manual mode, and re-running the command continues from that point

### Requirement: init supports auto mode for new clusters
`synha init` SHALL accept a mode option, and with auto mode SHALL set up the first node under Patroni with a coordination store member, ready for `join` and `witness init`.

#### Scenario: New auto-mode cluster before the witness joins
- **WHEN** `init` in auto mode and `join` have completed but no witness exists yet
- **THEN** the leader serves, and `status` warns that the cluster has no fault tolerance until the witness joins

### Requirement: Existing commands in auto mode
In auto mode `switchover` SHALL perform a zero-loss handover through Patroni after stopping Synapse and completing a final file sync. `promote` SHALL request a failover through Patroni and SHALL require confirmation. `rejoin` SHALL force a rebuild of a standby. `status` SHALL additionally show coordination store members, quorum, lock holder, lock timing and watchdog state.

#### Scenario: Switchover in auto mode
- **WHEN** `switchover` runs on a healthy auto-mode cluster
- **THEN** leadership moves to the peer with no committed data missing and the previous leader becomes a streaming standby

#### Scenario: Promote when automatic promotion was withheld
- **WHEN** the leader is lost, the standby was not promoted because of lag, and an operator runs `promote` and confirms after seeing the lag
- **THEN** the standby becomes leader

#### Scenario: Status in auto mode
- **WHEN** `status` runs on a data node in auto mode
- **THEN** it shows the three coordination members, whether quorum holds, and which node holds the leader lock
