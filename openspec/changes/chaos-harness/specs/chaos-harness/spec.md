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
The harness SHALL be able to kill, pause and restart individual containers, stop and start a whole site, partition the link fully or in one direction, and add latency or packet loss to the link. Every fault SHALL be reversible by the harness. Faults that need privilege (one-way partition, latency, loss) SHALL be skipped, and reported as skipped, on an engine without it.

#### Scenario: Full partition
- **WHEN** a scenario partitions the link
- **THEN** agents and Postgres on different sites cannot reach each other while each site's own containers still can

#### Scenario: Fault undone
- **WHEN** a scenario removes a fault
- **THEN** connectivity or the process returns to its prior state without restarting the environment

#### Scenario: Privilege missing
- **WHEN** a scenario needs a one-way partition, latency or loss and the engine is rootless
- **THEN** the scenario is reported as skipped with the reason, not as passed

### Requirement: Single-writer invariant detection
The harness SHALL determine from container lifecycle events the exact intervals during which each Synapse ran, and SHALL fail the scenario if Synapse intervals from different nodes overlap for any duration. It SHALL determine when each Postgres was writable from exact edges (engine events and Postgres's own log) where they exist and from sampling otherwise, and SHALL fail the scenario on an overlap shown by exact edges or longer than twice the sampling interval; a shorter overlap that rests on sampling alone SHALL be reported and SHALL NOT fail the scenario. An overlap inside a window the scenario declared as an operator-forced violation SHALL be reported as expected, and the scenario SHALL fail if a declared window shows no overlap.

#### Scenario: Brief Synapse overlap
- **WHEN** two Synapse containers run concurrently for any length of time
- **THEN** the scenario fails and the report shows both intervals

#### Scenario: Brief sampled Postgres overlap
- **WHEN** two Postgres instances appear writable together for less than twice the sampling interval and no exact edge shows an overlap
- **THEN** the scenario passes and the report lists the overlap and the resolution

#### Scenario: No overlap
- **WHEN** leadership moves and the old Synapse exits before the new one starts
- **THEN** the invariant check passes

#### Scenario: Monitor self-test
- **WHEN** the harness deliberately starts a second Synapse, or promotes the standby's Postgres by hand, outside any declared window
- **THEN** the monitor reports a failure for it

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
The harness SHALL include at least these scenarios, each with declared expected outcomes: planned switchover; switchover aborted before the point of no return; leader killed then promote; leader site stopped then promote, old leader returns with the link up; old leader returns with the link down; promote during a partition followed by healing; leader frozen, promoted and thawed; standby killed while the leader serves; agent killed on the leader; Synapse killed on the leader; rejoin after divergence by rewind and by base backup. Every scenario in the `fencing` spec SHALL map to at least one harness scenario, and a test SHALL fail when one does not.

#### Scenario: Old leader returns with the link down
- **WHEN** the standby was promoted, and the old leader boots while it cannot reach its peer, with the default fencing setting
- **THEN** the old leader does not start Synapse for as long as the link is down

#### Scenario: Unmapped fencing scenario
- **WHEN** a scenario is added to the `fencing` spec and has no entry in the mapping file
- **THEN** the mapping test fails and names it

#### Scenario: Promote during a partition then heal
- **WHEN** an operator force-promotes the standby while the old leader is alive but partitioned, and the partition then heals
- **THEN** the report records the dual-leader interval as an expected, operator-forced violation, and the old leader stops Synapse within the declared time after healing

### Requirement: Reports
Each run SHALL produce JUnit XML, a machine-readable timeline and verifier report per scenario, a merged timeline of faults, role changes, Synapse run intervals and workload gaps, and the logs of every container.

#### Scenario: Failed scenario
- **WHEN** a scenario fails
- **THEN** the timeline and logs for that scenario are available as artifacts without re-running it

### Requirement: Continuous integration tiers
A smoke subset SHALL run on every pull request, and the full catalogue SHALL run on a schedule and before every release. A release SHALL NOT be published when the most recent full run failed.

#### Scenario: Release gate
- **WHEN** a release is attempted and the latest full run has a failing scenario
- **THEN** the release workflow stops before publishing

### Requirement: Run safety
A harness run SHALL NOT exhaust the host. It SHALL watch its own process count and free memory, SHALL abort with a full teardown when a limit is crossed, SHALL enforce an overall deadline, and SHALL refuse to start when free memory is below its limit.

#### Scenario: Runaway process count
- **WHEN** the number of processes started by a run exceeds the limit
- **THEN** the run is aborted, every container, volume and network it created is removed, and the failure names the limit

#### Scenario: Low memory at start
- **WHEN** free memory is below the limit when the run starts
- **THEN** the run refuses to start and changes nothing
