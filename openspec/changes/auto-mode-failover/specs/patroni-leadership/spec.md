## ADDED Requirements

### Requirement: Leadership follows the Patroni leader lock
In auto mode the agent SHALL report a node as leader only while Patroni reports that the node is the running primary holding the leader lock. The agent SHALL NOT promote or demote Postgres itself in auto mode.

#### Scenario: Patroni elects this node
- **WHEN** Patroni on a node reports it is the primary holding the lock
- **THEN** the provider reports the node as leader and the agent starts Synapse after Postgres accepts writes

#### Scenario: Patroni unreachable
- **WHEN** the agent cannot reach the local Patroni API
- **THEN** the provider reports the node as not leader

### Requirement: Automatic failover on leader loss
When the leader node, its Postgres or its site is lost and the standby together with a quorum of the coordination store remains, the standby SHALL become leader and serve Synapse without operator action.

#### Scenario: Leader site loses power
- **WHEN** the leader site goes down while the standby and the witness stay connected
- **THEN** the standby becomes leader, starts Synapse and announces to the traffic backend without any command being run

#### Scenario: Standby site lost
- **WHEN** the standby site goes down while the leader and the witness stay connected
- **THEN** the leader keeps serving without interruption

#### Scenario: Witness lost
- **WHEN** the witness goes down while both data nodes stay connected
- **THEN** the leader keeps serving and `status` warns that the cluster cannot tolerate another failure

### Requirement: No leader without quorum
A node that cannot reach a quorum of the coordination store SHALL NOT be or remain leader.

#### Scenario: Leader isolated from both other nodes
- **WHEN** the leader loses contact with the standby and the witness
- **THEN** it stops Synapse and its Postgres stops accepting writes before the other side can acquire the lock

#### Scenario: Only one node left
- **WHEN** two of the three nodes are down
- **THEN** the remaining node does not serve, and `status` explains that quorum is lost

### Requirement: Stale replicas are not promoted automatically
The system SHALL NOT automatically promote a standby whose replication lag exceeds a configurable limit.

#### Scenario: Standby far behind when the leader dies
- **WHEN** the leader is lost while the standby's lag exceeds the limit
- **THEN** no automatic promotion happens and `status` reports that operator action is needed, with the measured lag

### Requirement: Epoch continuity in auto mode
A node becoming leader in auto mode SHALL increment a cluster-wide epoch atomically in the coordination store before announcing to the traffic backend. The epoch SHALL never be lower than any epoch the cluster used in manual mode.

#### Scenario: Two leadership changes
- **WHEN** leadership moves twice
- **THEN** the announced epochs are strictly increasing

#### Scenario: Migrated cluster
- **WHEN** a cluster at manual-mode epoch N is migrated to auto mode and leadership then changes
- **THEN** the new epoch is greater than N

### Requirement: Handover on persistent Synapse failure
When Synapse on the leader stays unhealthy after a configurable number of restarts while the standby is healthy and within the lag limit, the agent SHALL request a switchover to the standby. This behaviour SHALL be configurable.

#### Scenario: Synapse cannot start on the leader
- **WHEN** Synapse fails its health check after the configured restarts and the standby is healthy
- **THEN** leadership moves to the standby and Synapse starts there

#### Scenario: Standby not healthy
- **WHEN** Synapse is failing on the leader and the standby is unavailable or lagging
- **THEN** leadership does not move and the agent keeps trying to restart Synapse

### Requirement: Automatic rejoin
A former leader that returns SHALL rejoin as a standby without operator action, discarding changes the current leader does not have.

#### Scenario: Old leader comes back
- **WHEN** the old leader's site returns after a failover
- **THEN** it becomes a streaming standby, never starts Synapse, and file sync toward it resumes

### Requirement: No automatic failback
The system SHALL NOT move leadership back to a previous leader merely because it has returned.

#### Scenario: Preferred node returns
- **WHEN** the original leader rejoins as a healthy standby
- **THEN** leadership stays where it is until an operator runs `switchover` or another failure occurs
