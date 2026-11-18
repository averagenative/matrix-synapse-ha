## ADDED Requirements

### Requirement: witness init sets up a witness node
`synha witness init` SHALL enroll a node as the witness with the one-time join token minted for it and the CA pin that `auto init` printed, after verifying that the node can reach both data nodes. It SHALL install only the CA certificate, the witness's own certificate and key, and the etcd settings, and SHALL keep no cluster token.

#### Scenario: Successful witness setup
- **WHEN** `witness init` runs with the issuing node's address, the witness's join token and the CA pin on a machine that can reach both data nodes, and etcd is then started there
- **THEN** the coordination store reports three healthy members, and the witness holds no password and no cluster token

#### Scenario: Cannot reach a data node
- **WHEN** `witness init` cannot reach one of the data nodes
- **THEN** it fails with the unreachable address and makes no change to the cluster

### Requirement: Per-node migration of a manual-mode cluster
A healthy manual-mode cluster with a reachable witness SHALL move to auto mode without rebuilding the database, through a per-node procedure. `synha auto bootstrap adopt` on the leader SHALL refuse, and change nothing, unless the leader's Postgres runs as a primary, the replication and rewind roles log in with the stored passwords, and no role that can log in has an md5 password. It SHALL then write the settings that Patroni would reset (Postgres command-line options such as `max_connections`) into the node's Patroni configuration, print them, and designate the node in etcd with its system identifier for a limited time. `synha auto finish-migration` SHALL drop manual mode's replication slots that nothing uses and remove the designation.

#### Scenario: Successful migration
- **WHEN** the operator runs `adopt` on the leader, converts the leader and then the standby, and runs `finish-migration` on both
- **THEN** the same node is leader afterwards, the standby streams under Patroni, and no committed data is missing

#### Scenario: Adopt on a node that is not a primary
- **WHEN** `adopt` runs on a node whose Postgres is a replica
- **THEN** it refuses and designates nothing

#### Scenario: Adopt with an md5 password role
- **WHEN** a role that can log in has an md5 password hash
- **THEN** `adopt` refuses, lists the roles and says how to give them SCRAM passwords

#### Scenario: Settings carried over
- **WHEN** the running primary has `max_connections` set to a value that `patroni.yml` would not give
- **THEN** `adopt` writes that value into the node's `adopted-parameters.yaml` and prints it

#### Scenario: Designation expires
- **WHEN** the operator starts the leader's Patroni container after the designation has expired
- **THEN** Patroni does not start, the container logs why, and the operator runs `adopt` again

### Requirement: Enrolment over TLS with a pinned CA and one-time join tokens
`synha auto init` SHALL print the SHA-256 pin of the cluster CA and one join token for each other member. A token SHALL work once, only for its node, and expire. The issuing node SHALL store only the hash of a token. A joining node SHALL verify the issuing node's certificate against the pin and the dialled address before it sends the token. `synha auto allow-enroll NODE` SHALL mint a new token for NODE on the issuing node.

#### Scenario: Token used twice
- **WHEN** a member presents a token that was used before
- **THEN** the issuing node refuses and issues nothing

#### Scenario: Token for another node
- **WHEN** a member presents the token of another node
- **THEN** the issuing node refuses

#### Scenario: Wrong pin
- **WHEN** the joining node's pin does not match the CA of the node it reaches
- **THEN** the joining node aborts before it sends the token

#### Scenario: Witness enrolment
- **WHEN** the witness enrolls
- **THEN** it receives the CA certificate, its own certificate and key and the etcd settings, and no password and no cluster token

### Requirement: Settings are compared at enrolment
At enrolment the issuing node and the joining node SHALL compare the cluster-wide settings: the members, the ports, the Patroni timings, `serve_lease`, synchronous replication and the other cluster-wide keys. They SHALL refuse on a difference and list the keys.

#### Scenario: Different settings
- **WHEN** a joining node has a different `auto.serve_lease`
- **THEN** enrolment is refused with the list of differing keys and nothing changes on either node

### Requirement: auto check covers the setup
`synha auto check` SHALL be read-only, print a table and exit with status 1 when a check fails. It SHALL check the configuration, the generated files against `config.yaml`, certificate validity (fail within 30 days of expiry, warn within 90), every etcd member over mutual TLS, quorum, that the etcd member list equals `auto.members`, one cluster ID, alarms, the database size against the quota, clock offsets, component versions, and on a data node Patroni, the rewind and replication roles, md5 passwords and the replication slots. It SHALL require Patroni to answer only with `--patroni`.

#### Scenario: Healthy cluster
- **WHEN** all three members answer and nothing is wrong
- **THEN** every row is ok and the exit status is 0

#### Scenario: NOSPACE alarm
- **WHEN** etcd has a NOSPACE alarm
- **THEN** a row fails and names the alarm

#### Scenario: Unconfigured member
- **WHEN** the etcd member list contains a member that is not in `auto.members`
- **THEN** a row reports it

#### Scenario: One member down
- **WHEN** one etcd member does not answer and the other two do
- **THEN** that member is reported as a warning, because the cluster still has quorum

### Requirement: Repair commands
`synha auto render` SHALL write the generated files again from `config.yaml` and the existing material, on any node, and SHALL NOT create a CA, a certificate or a password. `synha auto renew` SHALL issue the issuing node's own certificate again from the same CA, and on any other node SHALL say how to renew. `synha auto allow-enroll` SHALL mint a one-time token. `synha auto member replace NODE` SHALL refuse without quorum and while NODE's etcd answers. `synha auto member rejoin` SHALL start the node's etcd in a fresh data directory with the cluster state `existing`. `synha auto member remove` SHALL remove a member that is not configured.

#### Scenario: Render after a configuration change
- **WHEN** the operator changes `config.yaml` and runs `render`
- **THEN** the generated files change, no CA or password is created, and the command says what to restart

#### Scenario: Replace a member that still answers
- **WHEN** `member replace` runs for a node whose etcd answers
- **THEN** it refuses and changes nothing

#### Scenario: Replace without quorum
- **WHEN** `member replace` runs and the cluster has no quorum without that node
- **THEN** it refuses

#### Scenario: Rejoin after replace
- **WHEN** `member rejoin` runs on a node that the cluster lists as added but not started
- **THEN** its etcd starts in a fresh data directory with `initial-cluster-state existing` and joins the running cluster

### Requirement: auto init and bootstrap set up new clusters
`synha auto init` on the first data node SHALL create the cluster material, and `synha auto bootstrap new` SHALL designate the node whose Patroni creates the empty database. The second data node and the witness SHALL then enroll with `auto join` and `witness init`. `init` and `join` SHALL refuse in auto mode and point to the `auto` commands.

#### Scenario: New cluster before the witness joins
- **WHEN** `auto init`, `bootstrap new` and `auto join` have completed but no witness exists yet
- **THEN** `status` warns that the cluster has no fault tolerance until the witness joins

#### Scenario: auto init twice
- **WHEN** `auto init` runs on a node that has cluster material
- **THEN** it refuses, and with `--force` it refuses while any etcd member answers

### Requirement: Existing commands in auto mode
In auto mode `switchover` SHALL perform a zero-loss handover through Patroni after stopping Synapse and completing a final file sync. `promote` SHALL request a failover through Patroni and SHALL require confirmation. `rejoin` SHALL force a rebuild of a standby. `status` SHALL additionally show coordination store members, quorum, lock holder, lock timing and watchdog state.

#### Scenario: Switchover in auto mode
- **WHEN** `switchover` runs on a healthy auto-mode cluster
- **THEN** leadership moves to the peer with no committed data missing and the previous leader becomes a streaming standby

#### Scenario: Promote when automatic promotion was withheld
- **WHEN** the leader is lost, the standby was not promoted because of lag, and an operator runs `promote` and confirms after seeing the lag
- **THEN** the standby becomes leader

#### Scenario: Status in auto mode
- **WHEN** `status` runs on a data node in auto mode
- **THEN** it shows the three coordination members, whether quorum holds, and which node holds the leader lock
