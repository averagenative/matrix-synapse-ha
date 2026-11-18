## ADDED Requirements

### Requirement: init adopts the first node
`synha init` SHALL turn an existing single-node Synapse deployment into the first cluster node: verify prerequisites, prepare Postgres for replication, verify the Synapse and Postgres restart policies, validate the node configuration, generate the cluster token and other secrets, and persist role `leader` at epoch 1. It SHALL make no change when a prerequisite check fails.

#### Scenario: Healthy existing deployment
- **WHEN** `init` runs on a server with a working Compose-based Synapse and Postgres
- **THEN** the node is `leader` at epoch 1, Synapse is running under the agent, and the command prints the token and the `join` command for the second node

#### Scenario: Already initialized
- **WHEN** `init` runs on a node that already has cluster state
- **THEN** it fails without changing anything

### Requirement: join adds the standby
`synha join` SHALL connect to the leader with the cluster token, create the replica database, set up the sync credential, pull configuration, and persist role `standby` at the leader's epoch.

#### Scenario: Successful join
- **WHEN** `join` runs with a valid peer address and token
- **THEN** the node is a streaming standby and Synapse is not running on it

#### Scenario: Wrong token
- **WHEN** `join` runs with an invalid token
- **THEN** it fails before modifying the node

### Requirement: status reports cluster health
`synha status` SHALL show, for the local node and for the peer when reachable: role, epoch, Synapse state, Postgres role, replication state and lag, last sync times, traffic backend state, and every active warning. It SHALL offer machine-readable output and SHALL exit non-zero when the node is unhealthy for its role.

#### Scenario: Peer unreachable
- **WHEN** `status` runs and the peer cannot be contacted
- **THEN** it shows local state, marks the peer as unreachable with the time of last contact, and still completes

#### Scenario: Machine-readable output
- **WHEN** `status` runs with the JSON output option
- **THEN** it prints a single JSON document containing the same information

### Requirement: switchover moves leadership with no data loss
`synha switchover` SHALL move leadership to the peer only when both nodes are reachable and the replica is streaming, and SHALL guarantee that every transaction committed on the old leader is present on the new leader. If it fails before the old leader gives up leadership, it SHALL restore service on the original leader.

#### Scenario: Successful switchover
- **WHEN** `switchover` runs on a healthy cluster
- **THEN** the peer is leader at epoch N+1 with Synapse running, the old leader is a streaming standby, and no committed data is missing

#### Scenario: Preflight failure
- **WHEN** `switchover` runs while the replica is not streaming
- **THEN** it fails with the reason and Synapse keeps running on the current leader

#### Scenario: Failure before the point of no return
- **WHEN** the final sync fails after Synapse was stopped on the leader
- **THEN** the command restarts Synapse on the original leader and reports the failure

#### Scenario: Standby refuses the takeover
- **WHEN** the old leader has given up leadership and the standby answers that it did not take over and remains a standby
- **THEN** the old leader records itself leader at the next epoch, obtains the standby's confirmation that it is a standby at that epoch with no writer, and only then starts Postgres and Synapse; the command reports that the switchover was refused and that the original node is leader again

#### Scenario: Failure before the standby is asked
- **WHEN** the old leader has given up leadership and a step fails before it has asked the standby to take over
- **THEN** the old leader resumes in the same way as when the standby refuses, after the standby confirms that it is a standby at the next epoch

#### Scenario: Resume cannot be confirmed
- **WHEN** the standby refused the takeover and the old leader cannot obtain the standby's confirmation, or the standby answers as a leader
- **THEN** the old leader starts nothing, returns to `demoting`, and the command reports that no node is leader

### Requirement: promote performs a manual failover
`synha promote` SHALL make a standby the leader, subject to the fencing requirements. It SHALL display the replication lag at last contact with the old leader before asking for confirmation. When the current leader is reachable, it SHALL refuse unless this node is an up-to-date streaming replica of that leader. The confirmation prompt and the result SHALL state whether the old leader needs `synha rejoin`, and SHALL NOT claim that it follows the new leader by itself, because a demoted or superseded leader stays out of service until rejoined.

#### Scenario: Promotion after leader loss
- **WHEN** the leader is down and an operator runs `promote` on the standby and confirms
- **THEN** the standby becomes leader at epoch N+1 and starts Synapse

#### Scenario: Stale node against a healthy leader
- **WHEN** `promote` runs on a node that is not an up-to-date streaming replica while the leader is reachable and healthy
- **THEN** it refuses, the leader keeps serving, and the message points to `switchover` and `rejoin`

#### Scenario: Prompt about the old leader's next step
- **WHEN** `promote` asks for confirmation over a reachable leader or an unreachable one
- **THEN** the prompt says the old leader stays out of service until `synha rejoin` is run on it, and the result repeats it after a successful promotion

#### Scenario: Promote on the leader
- **WHEN** `promote` runs on a node that is already leader
- **THEN** it reports that nothing needs doing and changes nothing

### Requirement: rejoin returns an old leader as standby
`synha rejoin` SHALL bring a node that is not the current leader back as a streaming standby of the current leader, discarding local database changes the current leader does not have. It SHALL state that those changes will be discarded and require confirmation.

#### Scenario: Old leader rejoins
- **WHEN** an old leader comes back after a failover and an operator runs `rejoin` and confirms
- **THEN** the node is a streaming standby at the current epoch and file sync to it resumes

#### Scenario: No current leader reachable
- **WHEN** `rejoin` runs and no leader with an epoch at least as high as the local one can be reached
- **THEN** it fails without changing local data

### Requirement: Destructive commands confirm before acting
Commands that can discard data or bypass a safety check SHALL require interactive confirmation or an explicit flag, and SHALL fail rather than assume consent when run non-interactively without the flag.

#### Scenario: Non-interactive rejoin without a flag
- **WHEN** `rejoin` runs without a terminal and without the confirmation flag
- **THEN** it exits with an error and changes nothing

### Requirement: One private address configures the advertise addresses
The node configuration SHALL accept an optional `private_address` (a host or IP address without a port). When it is set, every advertise address that the configuration leaves empty (`listen.advertise`, `postgres.advertise_address`, `sync.advertise_address`) SHALL be derived from it with its default port, and an address set explicitly SHALL always take precedence. An invalid `private_address` SHALL be rejected with an error that names the field. Configurations without it SHALL behave as before.

#### Scenario: Only the private address is set
- **WHEN** the configuration sets `private_address: 100.64.0.1` and none of the advertise addresses
- **THEN** the node advertises `100.64.0.1:7480`, `100.64.0.1:5432` and `100.64.0.1:2222`

#### Scenario: Explicit address wins
- **WHEN** the configuration sets `private_address` and also `postgres.advertise_address`
- **THEN** the explicit value is used for Postgres and the others are derived

#### Scenario: Invalid private address
- **WHEN** `private_address` contains a port or is a wildcard such as `0.0.0.0`
- **THEN** loading the configuration fails with an error naming `private_address`
