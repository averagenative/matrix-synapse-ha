## ADDED Requirements

### Requirement: Commit waits for any one standby
With quorum commit enabled in a trio, a commit SHALL be acknowledged only after at least one standby has flushed it, and either standby SHALL be able to supply that acknowledgement.

#### Scenario: Both standbys healthy
- **WHEN** a transaction commits with both standbys streaming
- **THEN** it is acknowledged once the faster standby has flushed it

#### Scenario: Slower standby
- **WHEN** one standby's replication is delayed by seconds and the other is healthy
- **THEN** commit latency is that of the healthy standby

### Requirement: Zero acknowledged loss on failover
With quorum commit enabled, an unplanned failover to a standby within the lag limit SHALL NOT lose any acknowledged commit.

#### Scenario: Leader killed under workload
- **WHEN** the leader is killed during a write workload with quorum commit on and both standbys were streaming
- **THEN** the new leader holds every acknowledged message

#### Scenario: Promoted standby was the slower one
- **WHEN** the leader dies and Patroni promotes a standby
- **THEN** the promoted standby holds every commit that was acknowledged

### Requirement: One standby offline does not stall writes
With quorum commit enabled, writes SHALL continue without interruption when one standby is offline or unreachable.

#### Scenario: Standby stopped
- **WHEN** one standby is stopped while the other is streaming
- **THEN** writes on the leader continue, and `status` shows reduced redundancy

### Requirement: Both standbys offline stalls writes by default
With quorum commit enabled and `quorum_commit.strict` true, commits SHALL wait while no standby can acknowledge, and `status` SHALL report that writes are waiting and why. Writes SHALL resume when a standby returns. With `strict` false, the leader SHALL fall back to asynchronous commit and `status` SHALL report that the zero-loss guarantee is off.

#### Scenario: Both standbys unreachable, strict
- **WHEN** both standbys are unreachable for replication while the leader still holds the lock
- **THEN** commits wait, `status` reports stalled writes, and they complete once one standby returns

#### Scenario: Both standbys unreachable, not strict
- **WHEN** the same happens with `strict` false
- **THEN** writes continue asynchronously and `status` reports the guarantee is off

### Requirement: Quorum commit is configurable and visible
Quorum commit SHALL be configurable at cluster level, enabled or disabled without rebuilding the database, and `status` SHALL show whether it is on, the current acknowledging standbys, and the Patroni version where it is unsupported.

#### Scenario: Enable on a running trio
- **WHEN** an operator enables quorum commit on a healthy trio
- **THEN** commits start waiting for any one standby with no restart of Synapse

#### Scenario: Unsupported Patroni version
- **WHEN** a node runs a Patroni version without quorum mode
- **THEN** enabling is refused and the version is named

### Requirement: Quorum commit needs two standbys
Quorum commit SHALL be refused while fewer than two data standbys are registered, and SHALL fall back as `strict` dictates when a standby is removed.

#### Scenario: Enable in a pair
- **WHEN** an operator enables quorum commit on a cluster with one standby
- **THEN** it is refused with an explanation that two standbys are needed

#### Scenario: Standby removed
- **WHEN** a standby is removed from a trio with quorum commit on
- **THEN** the operator is told that commit now behaves per `strict` until another standby joins, and confirms
