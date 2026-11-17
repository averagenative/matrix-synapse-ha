## ADDED Requirements

### Requirement: Verifiable release artifacts
Each release SHALL publish static binaries for linux/amd64 and linux/arm64, multi-architecture container images, a checksums file, and signatures that let a user verify the artifacts came from the project's release workflow.

#### Scenario: User verifies a download
- **WHEN** a user follows the documented verification steps on a release binary
- **THEN** verification succeeds for a genuine artifact and fails for a modified one

### Requirement: Version reporting
The binary SHALL report its version, commit and inter-agent protocol version, and `status` SHALL show the version of each reachable node.

#### Scenario: Mixed versions
- **WHEN** the two data nodes run different versions
- **THEN** `status` shows both versions and whether they are compatible

### Requirement: Adjacent-version interoperability
Agents within the same major version whose minor versions differ by at most one SHALL interoperate for all operations. An agent SHALL refuse cluster operations with an incompatible peer, and SHALL NOT stop a running Synapse because of a version mismatch.

#### Scenario: Rolling upgrade in progress
- **WHEN** the standby runs version X.(Y+1) and the leader runs X.Y
- **THEN** replication, file sync, `status` and `switchover` all work

#### Scenario: Incompatible peer
- **WHEN** a peer's protocol version is incompatible
- **THEN** `switchover` is refused with an explanation and the leader keeps serving

### Requirement: Versioned state and configuration
The state file and the configuration SHALL carry a schema version. A newer agent SHALL migrate an older format forward and keep a backup of the original. An older agent SHALL refuse a newer format without modifying it.

#### Scenario: Upgrade
- **WHEN** a newer agent starts with a state file in the previous format
- **THEN** it migrates the file, keeps a backup, and preserves role and epoch

#### Scenario: Downgrade
- **WHEN** an older agent starts with a state file in a newer format
- **THEN** it exits with a message naming the required version and leaves the file unchanged

### Requirement: Documented and tested rolling upgrade
The project SHALL document a procedure that upgrades a cluster one node at a time with no outage beyond a planned switchover, and SHALL test that procedure from the previous release to each release candidate.

#### Scenario: Upgrade test
- **WHEN** the upgrade scenario runs from the previous release to the candidate under workload
- **THEN** no acknowledged message is lost and the single-writer invariant holds

### Requirement: Published compatibility
Each release SHALL state the Synapse and PostgreSQL versions it supports, and those combinations SHALL be exercised in continuous integration.

#### Scenario: Unsupported Postgres version
- **WHEN** `init` runs against a PostgreSQL major version outside the supported range
- **THEN** it warns that the version is untested and requires confirmation to continue

### Requirement: Releases are gated on the chaos suite
A release SHALL be published only from a commit whose full chaos run passed, and the release notes SHALL link to that run's report.

#### Scenario: Failing chaos run
- **WHEN** the full chaos run on the release commit has a failing scenario
- **THEN** the release workflow does not publish

### Requirement: Project documentation
The project SHALL provide a README that states near the top that the system is active/passive and describes its data-loss caveats; quickstarts for manual and auto mode; a failure-modes reference; operational runbooks; a configuration reference; a contribution guide; and a security policy with a private reporting route.

#### Scenario: New user evaluates the project
- **WHEN** a reader opens the README
- **THEN** they learn from its first section what the project does, that only one node serves at a time, and where the limits and caveats are documented
