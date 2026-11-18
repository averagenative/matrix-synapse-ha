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

### Requirement: Cluster creation needs a designation
While etcd holds no cluster, Patroni SHALL start only on the node that an operator designated with `synha auto bootstrap`, and only with the data the designation expects. A start guard in the Patroni image SHALL read Patroni's `initialize` key and the designation in one linearizable read. Every other node SHALL wait and log why. A designation SHALL expire and SHALL live in etcd, so that losing etcd's data loses it too.

#### Scenario: Replica with empty etcd waits
- **WHEN** a node with a replica's data directory starts its Patroni container while etcd holds no cluster and no designation
- **THEN** the guard does not start Patroni, logs why, and the node does not become a primary

#### Scenario: Designated primary adopts
- **WHEN** the node designated with `bootstrap adopt` starts with a primary's data directory whose system identifier matches the designation
- **THEN** the guard starts Patroni, which takes the leader lock without running initdb

#### Scenario: Designated standby refuses
- **WHEN** the designated node's data directory has `standby.signal` and the designation mode is `adopt`
- **THEN** the guard does not start Patroni and says that the data directory is a standby's

#### Scenario: Restore after etcd loss
- **WHEN** etcd lost all its data, Patroni has demoted every primary, and the operator runs `bootstrap restore` with the system identifier of the node with the newest data
- **THEN** the guard starts Patroni on that node, which takes the lock, and the other node's guard then starts its Patroni, which rewinds or follows

#### Scenario: Cluster exists in etcd
- **WHEN** etcd holds the cluster's `initialize` key and the node's data directory is empty or belongs to that database
- **THEN** the guard starts Patroni, which clones or follows the leader

#### Scenario: Data of another database
- **WHEN** etcd holds a cluster whose system identifier differs from the node's data directory
- **THEN** the guard waits and explains instead of letting Patroni exit in a restart loop
