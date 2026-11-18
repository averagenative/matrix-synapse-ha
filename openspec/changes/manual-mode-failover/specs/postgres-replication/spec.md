## ADDED Requirements

### Requirement: Replication prerequisites
`init` SHALL verify, and apply where it can, the Postgres settings replication depends on: `wal_level` of `replica` or higher, `wal_log_hints` on or data checksums enabled, sufficient `max_wal_senders`, a replication role, host-based access for the peer, a physical replication slot for the standby, and a `max_slot_wal_keep_size` limit. It SHALL verify that the Synapse database uses `UTF8` encoding and `C` collation. It SHALL tell the operator before any step that needs a Postgres restart.

#### Scenario: Existing database lacks wal_log_hints
- **WHEN** `init` runs against a Postgres without `wal_log_hints` or checksums
- **THEN** it reports that a restart is required, and applies the setting only after the operator agrees

#### Scenario: Wrong collation
- **WHEN** the Synapse database does not use `C` collation
- **THEN** `init` fails with an explanation and changes nothing

### Requirement: Standby creation by base backup
`join` SHALL create the standby's database by taking a base backup from the leader and configuring it as a streaming replica using the replication slot. It SHALL refuse to overwrite a non-empty data directory unless the operator explicitly requests it.

#### Scenario: Fresh standby
- **WHEN** `join` runs on a node with an empty Postgres data directory
- **THEN** the node ends with a Postgres in recovery that is streaming from the leader

#### Scenario: Data directory not empty
- **WHEN** `join` runs and the data directory contains a database
- **THEN** it fails without modifying the directory unless the overwrite flag was given

### Requirement: Promotion
On becoming leader the agent SHALL promote the local Postgres and SHALL wait until it accepts writes before starting Synapse.

#### Scenario: Promote a streaming replica
- **WHEN** a standby is promoted
- **THEN** Postgres leaves recovery, accepts writes, and only then is Synapse started

### Requirement: Demotion and rejoin
A node leaving leadership SHALL reconfigure its Postgres as a replica of the new leader. When its timeline has diverged it SHALL use `pg_rewind`, and SHALL fall back to a new base backup if rewind fails or the required WAL is no longer available.

#### Scenario: Clean switchover
- **WHEN** the old leader is demoted during a planned switchover
- **THEN** it becomes a streaming replica of the new leader without a base backup

#### Scenario: Old leader diverged after a failover
- **WHEN** an old leader that accepted writes the new leader never received runs `rejoin`
- **THEN** its divergent changes are discarded by rewind or base backup and it becomes a streaming replica

### Requirement: Lag reporting
The agent SHALL measure replication state and lag (bytes and time) and SHALL expose them through `status` on both nodes. It SHALL warn when the replica is not streaming or the slot is at risk of invalidation.

#### Scenario: Standby offline
- **WHEN** the standby has been disconnected long enough for retained WAL to approach the configured limit
- **THEN** `status` on the leader shows a warning naming the slot and the retained size

### Requirement: Optional synchronous replication
The system SHALL use asynchronous replication by default and SHALL support a configuration setting that makes commits wait for the standby. `status` SHALL show which mode is in effect.

#### Scenario: Synchronous mode with the standby down
- **WHEN** synchronous mode is enabled and the standby is unreachable
- **THEN** `status` reports that writes are blocked waiting for the standby and names the setting responsible

#### Scenario: Synchronous mode configured off while Postgres still names a standby
- **WHEN** the leader is running with synchronous mode configured off and Postgres has `synchronous_standby_names` set outside a promotion or switchover
- **THEN** the leader clears the setting, reloads the configuration, and `status` shows asynchronous mode

#### Scenario: Synchronous mode configured on
- **WHEN** synchronous mode is configured on and the standby is streaming
- **THEN** the leader sets `synchronous_standby_names` to that standby and `status` shows synchronous mode

### Requirement: Helper containers run the database's exact image
A helper container that works on the data directory SHALL run the image the database container runs, identified by image ID and not by name, so that removing an image name or pulling a newer image under the same name cannot stop it from starting or make it run another Postgres version.

#### Scenario: Image name removed
- **WHEN** the name the database container was created from no longer exists on the host
- **THEN** helper containers still start, from the database container's image

#### Scenario: Name moved to a newer version by a pull
- **WHEN** a pull moves the image name to a newer Postgres version while the database container keeps running the older one
- **THEN** helper containers run the older image, the one the database runs
