## ADDED Requirements

### Requirement: Auto-mode single-writer guarantee without operator involvement
In auto mode the single-writer invariant SHALL hold through any combination of node crashes, reboots and network partitions with no operator action and no reliance on operator judgement.

#### Scenario: Leader partitioned from both other nodes
- **WHEN** the leader is cut off while the standby and witness can reach each other
- **THEN** the standby starts Synapse only after the old leader's lock has expired, and the old leader's Synapse has stopped before that expiry

#### Scenario: Partition heals
- **WHEN** the old leader regains connectivity after a failover
- **THEN** it does not start Synapse and does not accept writes at any point

### Requirement: Synapse stops within the lock's time-to-live
The agent SHALL stop Synapse when the node stops being the lock-holding primary or when the local Patroni is unreachable, and SHALL complete the stop before the leader lock can expire. Configuration SHALL be rejected when the Synapse stop timeout does not fit within that margin.

#### Scenario: Stop timeout too long
- **WHEN** the configured Synapse stop timeout exceeds the margin left by the lock timing settings
- **THEN** the agent refuses to start and names the conflicting settings

#### Scenario: Lock lost
- **WHEN** Patroni on the leader fails to renew the lock
- **THEN** Synapse is confirmed stopped before the lock's time-to-live elapses

### Requirement: Watchdog check
In auto mode the agent SHALL check whether a watchdog is configured for Patroni and SHALL warn in `status` when none is.

#### Scenario: No watchdog
- **WHEN** a data node runs in auto mode without a watchdog device available to Patroni
- **THEN** `status` shows a warning explaining the risk of a frozen leader

### Requirement: Manual start confirmation does not apply in auto mode
In auto mode a node SHALL start Synapse only on the basis of the leader lock. The `fencing.on_unconfirmed_start` setting SHALL have no effect, and no force flag SHALL start Synapse on a node that does not hold the lock.

#### Scenario: Forced start without the lock
- **WHEN** an operator tries to force Synapse to start on a node that does not hold the leader lock
- **THEN** the command is refused with an explanation
