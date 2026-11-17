## ADDED Requirements

### Requirement: switchover accepts a target
`synha switchover` SHALL accept `--to <node>`. It SHALL refuse a target that is not a healthy standby within the switchover lag limit. Without `--to` in a trio it SHALL choose the healthy standby with the smallest lag and print the choice before acting.

#### Scenario: Explicit target
- **WHEN** `switchover --to <node>` runs and the node is a healthy standby
- **THEN** that node becomes leader with no committed data missing

#### Scenario: Unhealthy target
- **WHEN** `--to` names a node that is down
- **THEN** the command refuses before stopping Synapse

#### Scenario: No target given
- **WHEN** `switchover` runs without `--to` in a trio
- **THEN** it names the chosen standby and the lags it compared

### Requirement: status shows all members
`status` SHALL list every data member and witness with role, health, lag, sync state per target, coordination member health and quorum state, and SHALL show how many further failures the cluster can survive.

#### Scenario: Trio with one standby down
- **WHEN** `status` runs with one standby unreachable
- **THEN** it shows that member as down, quorum as held, and zero further failures tolerated

### Requirement: join into a running cluster
`join` SHALL support adding a data node to a running auto-mode cluster, as specified in `multi-standby`.

#### Scenario: Wrong cluster mode
- **WHEN** `join` targets a manual-mode cluster for a third node
- **THEN** it refuses and tells the operator to run `enable-auto` first

### Requirement: Membership commands
The CLI SHALL provide `remove-node <node>` and `replace-node <old>`. Each SHALL print the quorum and fault-tolerance effect before acting and SHALL require confirmation when fault tolerance drops.

#### Scenario: Confirmation on reduced tolerance
- **WHEN** `remove-node` would leave a cluster that tolerates no failure
- **THEN** the command states that and waits for confirmation

### Requirement: Trio mode is not available in manual mode
`join` of a third data node and quorum commit SHALL be refused in manual mode.

#### Scenario: Third node in manual mode
- **WHEN** a third node tries to `join` a manual-mode cluster
- **THEN** it is refused with the reason
