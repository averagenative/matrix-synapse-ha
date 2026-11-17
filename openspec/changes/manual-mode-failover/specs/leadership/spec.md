## ADDED Requirements

### Requirement: Durable node state
Each node SHALL persist its node ID, role and epoch to local storage, and SHALL write every change atomically (write to a temporary file, fsync, rename) before acting on it. The role SHALL be one of `uninitialized`, `leader`, `standby` or `demoting`.

#### Scenario: State survives a crash
- **WHEN** the agent process is killed immediately after a role change is reported as complete
- **THEN** the restarted agent reads the new role and epoch from disk

#### Scenario: Corrupt state file
- **WHEN** the agent starts and the state file exists but cannot be parsed
- **THEN** the agent treats the node as `uninitialized`, keeps Synapse down, and reports the problem in `status`

#### Scenario: Missing state file
- **WHEN** the agent starts and there is no state file
- **THEN** the agent treats the node as `uninitialized` and never starts Synapse, and takes no other action on the node's containers until `init` or `join`

### Requirement: Monotonic epoch
The epoch SHALL increase by exactly one on every leadership change and SHALL never decrease on any node. A node SHALL adopt a higher epoch observed from its peer.

#### Scenario: Promotion increments the epoch
- **WHEN** a standby at epoch N is promoted
- **THEN** it persists role `leader` with epoch N+1

#### Scenario: Node observes a higher epoch
- **WHEN** a node at epoch N learns that its peer is at epoch M greater than N
- **THEN** the node persists epoch M and does not hold role `leader` at any epoch lower than M

### Requirement: Leadership provider interface
The agent SHALL obtain the node's role and epoch only through a leadership provider interface that offers the current role and epoch and a way to be notified of changes. The Synapse gate, Postgres control, sync and traffic components SHALL NOT determine leadership by any other means.

#### Scenario: Components follow the provider
- **WHEN** the provider reports that the node's role changed from `leader` to `standby`
- **THEN** every component reconciles to the standby role without consulting Postgres or the peer to decide the role

### Requirement: Manual provider
The `manual` provider SHALL change a node's role only as a result of an operator command (`init`, `join`, `promote`, `switchover`, `rejoin`) or of self-demotion required by fencing. It SHALL NOT promote a node automatically for any reason.

#### Scenario: Leader fails with no operator action
- **WHEN** the leader node becomes unreachable and no operator command is issued
- **THEN** the standby remains `standby` indefinitely and does not start Synapse

#### Scenario: Demoting is not leader
- **WHEN** a node's persisted role is `demoting`
- **THEN** the provider reports the node as not leader
