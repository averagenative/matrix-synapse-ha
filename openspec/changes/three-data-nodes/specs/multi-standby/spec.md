## ADDED Requirements

### Requirement: Trio runs the full stack on three data nodes
In trio mode every data node SHALL run a coordination store member, Postgres under Patroni, the agent and the sync sidecar. Exactly one node SHALL run Synapse, the one holding the leader lock. The single-writer and lock-based fencing requirements of auto mode SHALL apply unchanged.

#### Scenario: Normal operation
- **WHEN** a trio is healthy
- **THEN** one node serves Synapse and the other two are streaming standbys that run no Synapse

#### Scenario: Fencing unchanged
- **WHEN** the leader is isolated from both other nodes
- **THEN** it stops Synapse before its lock expires and another node starts Synapse only after the expiry

### Requirement: Member list from the coordination store
In trio mode each node SHALL learn the other members, with their addresses, sync targets and keys, from the coordination store, and SHALL NOT depend on `peer.json`. A change to the member list SHALL be picked up by every agent without a restart.

#### Scenario: Member added
- **WHEN** a third data node joins
- **THEN** both existing agents list it as a member and begin replication and file sync to it without restarting

#### Scenario: Pair mode unaffected
- **WHEN** a pair-mode node starts
- **THEN** it reads its single peer from `peer.json` as before

### Requirement: One failure tolerated, no more
A trio SHALL continue to serve after the loss of any one node. When two nodes are down it SHALL NOT serve, and `status` SHALL say that quorum is lost.

#### Scenario: One node lost
- **WHEN** any one node stops
- **THEN** a leader exists on the remaining two nodes, or the existing leader keeps serving, and `status` shows one standby remaining

#### Scenario: Two nodes lost
- **WHEN** two nodes are down
- **THEN** the survivor does not serve, stops Synapse if it was leader, and `status` explains that quorum is lost

### Requirement: A standby remains after one failure
After one node is lost, the two remaining nodes SHALL be able to fail over to each other automatically, and the leader SHALL continue replicating to the remaining standby.

#### Scenario: Second failure after the first node returns
- **WHEN** the first lost node has rejoined and caught up and the new leader is then lost
- **THEN** another node becomes leader without operator action

#### Scenario: Second failure while the first node is still down
- **WHEN** one node is down, and the leader is then lost while the other node remains reachable
- **THEN** the cluster has lost quorum and does not serve, as stated above

### Requirement: Most caught-up standby is promoted
When the leader is lost, the standby with the most received WAL among those within the lag limit SHALL become leader. A standby over the lag limit SHALL NOT be promoted automatically.

#### Scenario: Standbys differ in lag
- **WHEN** the leader dies while one standby is 1 MB behind and the other is 10 KB behind
- **THEN** the second standby becomes leader

#### Scenario: One standby over the limit
- **WHEN** the leader dies while one standby is over the lag limit and the other is within it
- **THEN** the one within the limit becomes leader

### Requirement: Remaining standby follows the new leader
After a failover or switchover the remaining standby SHALL follow the new leader without a rebuild when its history allows, and SHALL be rebuilt automatically otherwise.

#### Scenario: Both former standbys
- **WHEN** one standby is promoted
- **THEN** the other becomes a streaming standby of the new leader

### Requirement: Handover target is a healthy standby
When handing over because Synapse cannot be kept healthy, the agent SHALL choose the healthy standby with the smallest lag, and SHALL NOT hand over when no standby is healthy and within the lag limit.

#### Scenario: One standby unhealthy
- **WHEN** Synapse is failing on the leader, one standby is unreachable and the other is healthy
- **THEN** leadership moves to the healthy standby

#### Scenario: No eligible standby
- **WHEN** Synapse is failing on the leader and both standbys are unreachable or over the lag limit
- **THEN** leadership does not move

### Requirement: Adding a data node to a running cluster
`join` SHALL add a third data node to a running auto-mode pair or pair + witness cluster without interrupting service. Quorum SHALL hold at every step and the operation SHALL be resumable.

#### Scenario: Add to pair + witness
- **WHEN** `join` runs on a new machine against a healthy pair + witness cluster
- **THEN** the machine becomes a streaming standby with a coordination member, and the leader keeps serving throughout

#### Scenario: Interrupted join
- **WHEN** `join` is interrupted after the coordination member is added
- **THEN** quorum still holds, and re-running the command continues from that point

### Requirement: Membership changes keep quorum
A membership change SHALL change coordination store membership one member at a time, SHALL check before each step that the remaining members form a quorum and are healthy, and SHALL refuse a step that would break quorum.

#### Scenario: Unhealthy member during change
- **WHEN** one member is unreachable and a removal of another member is requested
- **THEN** the removal is refused, naming the unreachable member

### Requirement: Removing a data node
`remove-node` SHALL remove a standby from the cluster, including its Patroni member, replication slot, sync worker and coordination member. It SHALL refuse to remove the leader, and SHALL require confirmation when the result has no fault tolerance.

#### Scenario: Remove a standby
- **WHEN** `remove-node` runs for a healthy standby in a trio
- **THEN** the cluster is a two-node cluster plus any witness, and `status` shows the resulting fault tolerance

#### Scenario: Remove the leader
- **WHEN** `remove-node` names the current leader
- **THEN** it refuses and tells the operator to run `switchover` first

### Requirement: Replacing a failed data node
`replace-node` SHALL remove an unreachable data node and join a new machine in its place. It SHALL refuse unless the remaining members form a quorum, and SHALL state that there is no spare fault tolerance until the new node has caught up.

#### Scenario: Replace a dead standby
- **WHEN** one standby's machine is permanently lost and `replace-node` runs on a new machine
- **THEN** the new machine becomes a streaming standby and the dead member is gone from the member list

#### Scenario: No quorum
- **WHEN** two members are unreachable
- **THEN** `replace-node` refuses and explains that quorum must be restored first

### Requirement: Sizing and placement guidance
The documentation and `join` SHALL state that every data node needs capacity for Synapse, Postgres and the media store, that the three nodes must be in separate failure domains, and that the leader sends replication and media traffic to two targets. `join` SHALL warn when two data nodes appear to share a network.

#### Scenario: Two nodes in one network
- **WHEN** `join` detects that the new node is in the same network as an existing data node
- **THEN** it warns that one outage could remove two voters, and asks for confirmation
