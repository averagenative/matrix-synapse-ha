## ADDED Requirements

### Requirement: Fan-out to every standby
While leader, the agent SHALL push the files covered by media and config sync to every standby, each on the configured interval, using each standby's own restricted credential.

#### Scenario: New media uploaded in a trio
- **WHEN** a file is added to the leader's media store
- **THEN** it exists on both standbys within one sync interval plus transfer time

### Requirement: Independent per-target sync
Each target SHALL have its own schedule, status, backoff and deletion safety checks. A slow, failing or offline target SHALL NOT delay or block sync to another.

#### Scenario: One standby offline
- **WHEN** one standby is unreachable
- **THEN** sync to the other continues on schedule and `status` shows the failing target and its last success

### Requirement: Final sync on switchover reaches the chosen target
A switchover SHALL complete a final sync to the target before it starts Synapse. A failure to sync to another standby SHALL be reported but SHALL NOT block the switchover.

#### Scenario: Other standby unreachable
- **WHEN** a switchover runs while the non-target standby is unreachable
- **THEN** the switchover completes and the failure is reported

#### Scenario: Target sync fails
- **WHEN** the final sync to the target fails
- **THEN** the switchover aborts before the point of no return

### Requirement: Convergence after unplanned failover
After an unplanned failover the new leader SHALL start syncing to the remaining standby so that it matches the new leader, including deletions subject to the deletion limit, and SHALL report the sync age of each target at the time of failover.

#### Scenario: Standbys differed
- **WHEN** the new leader lacks a file the remaining standby has
- **THEN** the next cycle removes that file from the remaining standby, unless the deletion limit is exceeded, in which case the cycle aborts and is reported

#### Scenario: Media missing on new leader
- **WHEN** the leader fails with an unsynced upload
- **THEN** `status` reports the age of the last successful sync to the new leader
