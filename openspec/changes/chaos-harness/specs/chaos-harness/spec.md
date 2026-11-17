## ADDED Requirements

### Requirement: Multi-site test environment
The harness SHALL bring up, with one command, an environment of at least two simulated sites, each running real Synapse, Postgres and the agent, connected by a link that tests can impair independently of each site's internal network.

#### Scenario: Environment starts clean
- **WHEN** the harness starts an environment
- **THEN** one node is leader with Synapse serving, the other is a streaming standby, and a previous run's data is not reused

### Requirement: Runs on Docker and Podman
The harness SHALL run on Docker and on Podman, and continuous integration SHALL run the smoke tier on both and at least one scenario with the two data nodes on different engines.

#### Scenario: Podman run
- **WHEN** the harness is started on a host with only Podman
- **THEN** the environment comes up and the scenarios run with the same assertions as on Docker

### Requirement: Fault injection
The harness SHALL be able to kill, pause and restart individual containers, stop and start a whole site, partition the link fully or in one direction, and add latency or packet loss to the link. Every fault SHALL be reversible by the harness.

#### Scenario: Full partition
- **WHEN** a scenario partitions the link
- **THEN** agents and Postgres on different sites cannot reach each other while each site's own containers still can

#### Scenario: Fault undone
- **WHEN** a scenario removes a fault
- **THEN** connectivity or the process returns to its prior state without restarting the environment

### Requirement: Single-writer invariant detection
The harness SHALL determine from container lifecycle events and database role records the exact intervals during which each Synapse ran and each Postgres was writable, and SHALL fail the scenario if intervals from different nodes overlap for any duration.

#### Scenario: Brief overlap
- **WHEN** two Synapse containers run concurrently for less than the probe interval
- **THEN** the scenario fails and the report shows both intervals

#### Scenario: No overlap
- **WHEN** leadership moves and the old Synapse exits before the new one starts
- **THEN** the invariant check passes

### Requirement: Workload verification
The harness SHALL run a Matrix client workload that sends uniquely numbered messages and periodic media during each scenario and records which were acknowledged. Afterwards it SHALL report acknowledged messages missing from the final leader, media missing from the final leader, and the longest interval without a successful send.

#### Scenario: Planned switchover
- **WHEN** a switchover scenario completes
- **THEN** the verifier reports zero acknowledged messages missing and zero media missing

#### Scenario: Asynchronous failover
- **WHEN** the leader is killed and the standby promoted under asynchronous replication
- **THEN** the verifier reports any missing acknowledged messages, and the scenario passes only if they all fall within the replication lag measured before the kill

### Requirement: Federation verification
The harness SHALL include a second homeserver federating with the cluster and SHALL verify after each leadership change that messages flow in both directions within a configured time.

#### Scenario: Federation after failover
- **WHEN** leadership has moved to the other node
- **THEN** a message sent from the federation peer arrives on the cluster, and one sent from the cluster arrives on the peer, within the time limit

### Requirement: Scenario catalogue covers the fencing spec
The harness SHALL include at least these scenarios, each with declared expected outcomes: planned switchover; switchover aborted before the point of no return; leader killed then promote; leader site stopped then promote, old leader returns with the link up; old leader returns with the link down; promote during a partition followed by healing; standby killed while the leader serves; agent killed on the leader; Synapse killed on the leader; rejoin after divergence. Every scenario in the `fencing` spec SHALL map to at least one harness scenario.

#### Scenario: Old leader returns with the link down
- **WHEN** the standby was promoted, and the old leader boots while it cannot reach its peer, with the default fencing setting
- **THEN** the old leader does not start Synapse for as long as the link is down

#### Scenario: Promote during a partition then heal
- **WHEN** an operator force-promotes the standby while the old leader is alive but partitioned, and the partition then heals
- **THEN** the report records the dual-leader interval as an expected, operator-forced violation, and the old leader stops Synapse within the declared time after healing

### Requirement: Reports
Each run SHALL produce a machine-readable result per scenario, a merged timeline of faults, role changes, Synapse run intervals and workload gaps, and the logs of every container.

#### Scenario: Failed scenario
- **WHEN** a scenario fails
- **THEN** the timeline and logs for that scenario are available as artifacts without re-running it

### Requirement: Continuous integration tiers
A smoke subset SHALL run on every pull request, and the full catalogue SHALL run on a schedule and before every release. A release SHALL NOT be published when the most recent full run failed.

#### Scenario: Release gate
- **WHEN** a release is attempted and the latest full run has a failing scenario
- **THEN** the release workflow stops before publishing
