## ADDED Requirements

### Requirement: Leader pushes files to the standby
While leader, the agent SHALL copy the media store, the signing key, `homeserver.yaml`, the log configuration and appservice registration files to the standby on a configurable interval. A node that is not leader SHALL NOT push.

#### Scenario: New media uploaded
- **WHEN** a file is added to the leader's media store
- **THEN** the file exists on the standby within one sync interval plus transfer time

#### Scenario: Standby does not push
- **WHEN** a node's role is `standby`
- **THEN** it initiates no file transfer to its peer

### Requirement: Identity and configuration first
Each sync cycle SHALL transfer the signing key and configuration files before the media store, so a standby always has what it needs to start Synapse even if the media transfer is incomplete.

#### Scenario: Large media backlog
- **WHEN** a sync cycle is interrupted during the media transfer
- **THEN** the standby already holds the current signing key and configuration from that cycle

### Requirement: Restricted transport
File transfer SHALL use a dedicated credential created at `join` that permits only the sync operation into the configured directories on the standby.

#### Scenario: Credential misuse
- **WHEN** the sync credential is used to request a shell or to write outside the synced directories
- **THEN** the standby refuses the request

### Requirement: Deletion safety
The sync SHALL propagate deletions, and SHALL abort a cycle without deleting anything when the source directory is missing, empty, or when the number of deletions exceeds a configurable limit.

#### Scenario: Source volume not mounted
- **WHEN** the leader's media directory is empty because its volume failed to mount
- **THEN** the sync cycle fails, nothing is deleted on the standby, and `status` reports the failure

### Requirement: Final sync on switchover
A planned switchover SHALL run a complete sync after Synapse has stopped on the leader and before the standby starts Synapse.

#### Scenario: Upload just before switchover
- **WHEN** media is uploaded seconds before a switchover begins
- **THEN** the media is present on the new leader when it starts serving

### Requirement: Sync status
The agent SHALL record the time and result of the last successful sync for configuration and for media, and SHALL expose both through `status`. Only the leader SHALL warn that sync is behind, and it SHALL measure the threshold from no earlier than the time it became leader.

#### Scenario: Sync failing
- **WHEN** sync cycles have failed for longer than a configurable threshold
- **THEN** `status` shows a warning with the last success time and the most recent error
