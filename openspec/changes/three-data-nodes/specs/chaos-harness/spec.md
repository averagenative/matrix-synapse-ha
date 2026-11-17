## ADDED Requirements

### Requirement: Third data site
The harness SHALL be able to bring up an environment of three data sites in auto mode, each running real Synapse, Postgres under Patroni, the agent and the sync sidecar, with links between each pair of sites that can be impaired independently.

#### Scenario: Trio starts clean
- **WHEN** the harness starts a trio environment
- **THEN** one node is leader, two are streaming standbys, the coordination store has three healthy members, and no data from a previous run remains

### Requirement: Trio scenario catalogue
The harness SHALL include at least these scenarios, each with declared expected outcomes: stop each node in turn; leader lost, rejoined, then the new leader lost; two nodes down with no quorum and recovery in each order; partition isolating each node in turn; quorum-commit failover under workload with zero acknowledged loss; one standby offline with quorum commit on (no stall) then both offline (stall, reported, resumes); switchover with `--to` and without; join, witness convert and remove-node under workload; replace-node after a permanent loss. Every scenario in the `multi-standby` and `quorum-commit` specs SHALL map to at least one harness scenario.

#### Scenario: Leader lost twice
- **WHEN** the leader is stopped, rejoins as a standby, and the new leader is then stopped
- **THEN** a third node becomes leader each time with no overlap of Synapse intervals

#### Scenario: Two nodes down
- **WHEN** two nodes are stopped
- **THEN** no Synapse runs, and starting one of them restores service

#### Scenario: Isolate each node
- **WHEN** each node in turn is partitioned from the other two
- **THEN** the isolated node stops Synapse and the other two keep or elect a leader, with the single-writer check passing

### Requirement: Quorum-commit verification
Trio scenarios with quorum commit on SHALL assert zero acknowledged messages missing from the final leader after an unplanned failover, and SHALL measure the longest write stall.

#### Scenario: One standby offline
- **WHEN** one standby is stopped under workload with quorum commit on
- **THEN** the longest interval without a successful send stays within the normal bound

#### Scenario: Both standbys offline
- **WHEN** both standbys are stopped while the leader holds the lock
- **THEN** the verifier records a stall and writes resume after one standby returns

### Requirement: Membership changes under workload
Membership scenarios SHALL run the Matrix workload and the single-writer check during `join`, `witness convert` and `remove-node`, and SHALL assert that service is not interrupted.

#### Scenario: Convert under workload
- **WHEN** `witness convert` runs during the workload
- **THEN** no acknowledged message is lost and the longest send gap stays within the normal bound
