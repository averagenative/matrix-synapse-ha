## ADDED Requirements

### Requirement: Agent is the only starter of Synapse
The Synapse container SHALL be started only by the agent. The agent SHALL verify that the container engine will not start or restart the Synapse container on its own (restart policy `no`, and not registered for start at boot) and SHALL refuse to manage a container configured otherwise.

#### Scenario: Host reboot
- **WHEN** a node reboots and the container engine starts
- **THEN** Synapse is not running until the agent has confirmed leadership and started it

#### Scenario: Wrong restart policy
- **WHEN** the agent finds the Synapse container configured with restart policy `always` or `unless-stopped`
- **THEN** the agent does not start Synapse and reports the misconfiguration in `status`

### Requirement: Agent is the only starter of Postgres
The agent SHALL verify, with the same check it uses for Synapse, that the container engine will not start or restart the Postgres container on its own (restart policy `no`, and not registered for start at boot). `init` and `join` SHALL refuse to proceed when it could, with an error naming the container, the policy found and the change to make, and the running agent SHALL report the condition in `status`.

#### Scenario: Postgres with a restart policy
- **WHEN** `init` or `join` finds the Postgres container configured with restart policy `always` or `unless-stopped`
- **THEN** the command fails without changing anything, and the error names the container, the policy and `restart: "no"`

#### Scenario: Policy changed after init
- **WHEN** the running agent finds the Postgres container configured to be started by the engine
- **THEN** `status` shows a warning naming the container and the change to make

### Requirement: Synapse runs only on the confirmed leader
The agent SHALL start Synapse only when the node's role is `leader`, the fencing checks have passed, and the local Postgres is a writable primary. The agent SHALL stop Synapse whenever any of these stops being true.

#### Scenario: Standby never runs Synapse
- **WHEN** a node's role is `standby` or `demoting`, or its state file exists but cannot be used
- **THEN** the Synapse container is stopped, and the agent stops it again if anything else starts it

#### Scenario: Node that was never initialised
- **WHEN** the agent runs on a node that has no state file
- **THEN** it takes no action on the Synapse or Postgres containers until `init` or `join` is run

#### Scenario: Leader with a read-only database
- **WHEN** the node's role is `leader` but the local Postgres is in recovery
- **THEN** the agent does not start Synapse

### Requirement: Bounded stop
When stopping Synapse the agent SHALL request a graceful stop and SHALL kill the container if it has not exited within a configurable timeout. The agent SHALL confirm the container is not running before reporting the stop as complete.

#### Scenario: Synapse ignores the stop signal
- **WHEN** Synapse has not exited when the stop timeout elapses
- **THEN** the agent kills the container and verifies it is no longer running

### Requirement: Health supervision on the leader
While the node is leader the agent SHALL poll Synapse's health endpoint and SHALL restart Synapse in place after a configurable number of consecutive failures. A Synapse health failure SHALL NOT change the node's role.

#### Scenario: Synapse crashes on the leader
- **WHEN** the Synapse container exits unexpectedly on the leader
- **THEN** the agent starts it again on the same node and the role and epoch are unchanged
