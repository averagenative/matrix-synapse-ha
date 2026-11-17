## ADDED Requirements

### Requirement: Independent leader record confirms a start
When the traffic backend provides a leader record that is stored outside both nodes, a node whose persisted role is `leader` and that cannot reach its peer SHALL treat a leader record naming itself at its own epoch as confirmation, and SHALL start Synapse.

#### Scenario: Leader reboots while the standby is offline
- **WHEN** a leader at epoch N boots, its peer is unreachable, and the leader record names it at epoch N
- **THEN** the node starts Synapse without operator action

#### Scenario: Superseded leader boots while partitioned from its peer
- **WHEN** a node with persisted role `leader` at epoch N boots, its peer is unreachable, and the leader record shows another node at epoch N+1
- **THEN** the node persists a non-leader role at epoch N+1 and does not start Synapse

### Requirement: Running leader polls the independent leader record
A running leader SHALL poll the independent leader record on a configurable interval and SHALL self-demote on observing a higher epoch, even when its peer is unreachable.

#### Scenario: Forced promotion during a partition
- **WHEN** the standby is force-promoted while partitioned from the old leader, and the old leader can still reach the DNS provider
- **THEN** the old leader stops Synapse within one record polling interval plus the stop timeout

### Requirement: Weakened fencing is reported
When the leader record cannot be written or read, the agent SHALL raise a warning in `status` stating that the independent confirmation source is unavailable.

#### Scenario: Leader record unreadable
- **WHEN** reads of the leader record have failed for longer than a configurable threshold
- **THEN** `status` shows the warning with the time of the last successful read
