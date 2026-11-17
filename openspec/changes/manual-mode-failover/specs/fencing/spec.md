## ADDED Requirements

### Requirement: Single-writer invariant
The system SHALL ensure that at most one node runs Synapse and at most one node has a writable Postgres primary at any time, across crashes, reboots, network partitions and any sequence of operator commands that does not include an explicit force override.

#### Scenario: Planned switchover
- **WHEN** a switchover runs to completion or fails at any step
- **THEN** at no instant are two Synapse containers running or two Postgres instances writable

#### Scenario: Old leader returns after a promotion
- **WHEN** the standby was promoted while the old leader was down, and the old leader later boots with connectivity to its peer
- **THEN** the old leader does not start Synapse and does not accept writes

### Requirement: Start confirmation
Before starting Synapse, a node whose persisted role is `leader` SHALL check for a higher epoch by querying the peer agent and by reading the traffic backend's leader record. If any source reports a higher epoch, the node SHALL demote itself. If no source can be read, the node SHALL act according to the `fencing.on_unconfirmed_start` setting, whose default is `stay-down`.

#### Scenario: Peer confirms no higher epoch
- **WHEN** a leader at epoch N starts and the peer reports role `standby` at epoch N or lower
- **THEN** the node proceeds to start Synapse

#### Scenario: Peer reports a higher epoch
- **WHEN** a node with persisted role `leader` at epoch N starts and the peer reports epoch N+1
- **THEN** the node persists a non-leader role at epoch N+1 and does not start Synapse

#### Scenario: Nothing reachable with the default setting
- **WHEN** a node with persisted role `leader` starts and neither the peer nor the leader record can be read, and `on_unconfirmed_start` is `stay-down`
- **THEN** the node does not start Synapse, keeps retrying the checks, and `status` states that it is waiting for confirmation

#### Scenario: Nothing reachable with start allowed
- **WHEN** the same situation occurs and `on_unconfirmed_start` is `start`
- **THEN** the node starts Synapse and logs a warning that leadership was not confirmed

### Requirement: Running leader self-demotes on a higher epoch
A running leader SHALL periodically query the peer and the leader record. On observing a higher epoch it SHALL first persist the role `demoting` at the higher epoch, then stop Synapse, then make Postgres non-writable, so that a crash at any point leaves a node that is durably not leader. Loss of contact with the peer alone SHALL NOT cause a running leader to stop.

#### Scenario: Partition heals after a forced promotion
- **WHEN** a leader at epoch N regains contact with a peer that is leader at epoch N+1
- **THEN** the node at epoch N stops Synapse within one polling interval plus the stop timeout and becomes non-leader

#### Scenario: Standby goes offline
- **WHEN** a running leader cannot reach its peer
- **THEN** the leader continues to run Synapse

### Requirement: Promotion requires the old leader to be fenced or declared down
`promote` SHALL attempt to contact the current leader and demote it before promoting. If the leader cannot be reached, promotion SHALL proceed only after the operator explicitly confirms that the old leader is down. A single failed attempt to reach the leader SHALL NOT count as unreachable: before accepting the operator's confirmation, `promote` SHALL keep trying to reach the leader for a fixed window and SHALL treat the leader as reachable if any attempt succeeds.

#### Scenario: Old leader reachable
- **WHEN** an operator runs `promote` on the standby and the leader is reachable
- **THEN** the leader is demoted and has confirmed Synapse stopped before the standby starts Synapse

#### Scenario: Old leader unreachable without confirmation
- **WHEN** an operator runs `promote` non-interactively without the confirmation flag and the leader is unreachable
- **THEN** the command fails without changing any state

#### Scenario: Leader misses one contact but is up
- **WHEN** an operator runs `promote` with the old-leader-down confirmation, the first attempt to reach the leader fails, and a later attempt within the window succeeds
- **THEN** the leader is not treated as down, and the promotion follows the rules for a reachable leader

#### Scenario: Leader silent for the whole window
- **WHEN** an operator runs `promote` with the old-leader-down confirmation and every attempt to reach the leader within the window fails
- **THEN** the node is promoted and the override is logged

### Requirement: Force overrides are explicit and recorded
Any operation that bypasses a fencing check SHALL require an explicit flag and SHALL be logged with the time, the check bypassed, and the node state.

#### Scenario: Forced start
- **WHEN** an operator starts a node with the force flag while confirmation is unavailable
- **THEN** the node starts Synapse and the log records that start confirmation was bypassed
