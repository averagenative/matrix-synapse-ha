## 1. Project scaffolding

- [x] 1.1 Create Go module, `cmd/synha` with cobra root command, and the `internal/` package layout from the design
- [x] 1.2 Add Makefile targets (build, test, lint), golangci-lint config, and a CI workflow running them
- [x] 1.3 Add README stub and `.gitignore` (MIT `LICENSE` is already in the repository)
- [x] 1.4 Define the node configuration schema (D11) with loading, defaults and validation, plus unit tests

## 2. Leadership

- [x] 2.1 Implement the durable state store (atomic write, fsync, rename; corrupt or missing file yields `uninitialized`) with tests
- [x] 2.2 Define the `leadership.Provider` interface (`Current`, `Watch`) and role and epoch types
- [x] 2.3 Implement the `manual` provider: transitions for init, join, promote, demote, rejoin; monotonic epoch; adopt higher observed epoch
- [x] 2.4 Table-driven tests for every legal and illegal transition, including `demoting` never reporting leader

## 3. Container runtime and Synapse gate

- [x] 3.1 Define the `runtime` interface (find by name or label, inspect, start, stop with timeout, kill, exec, run one-shot, events) and implement the Docker driver
- [x] 3.1a Implement the Podman driver over the Docker-compatible API: rootful and rootless socket discovery, boot-start check, behavioural differences
- [x] 3.1b Implement engine detection and the no-usable-engine error; check user lingering for rootless Podman
- [x] 3.2 Implement restart-policy verification and the refusal path
- [x] 3.3 Implement the gate: start only when leader, fence passed and Postgres writable; bounded stop with kill and verification
- [x] 3.4 Implement health polling and in-place restart on the leader
- [x] 3.5 Enforce "stop Synapse if running while not leader" on every reconcile tick
- [x] 3.6 Unit tests for the gate against a fake runtime, plus integration tests of both drivers against real Docker and real Podman

## 4. Postgres replication

- [x] 4.1 Implement prerequisite checks (WAL settings, hints or checksums, encoding and collation, role, hba, slot, slot size limit)
- [x] 4.2 Implement applying prerequisites, with an explicit prompt before any restart
- [x] 4.3 Implement base backup into an empty data directory and replica configuration (`standby.signal`, `primary_conninfo`, slot)
- [x] 4.4 Implement promote and wait-until-writable
- [x] 4.5 Implement demote: read-only, stop, reconfigure as replica, start
- [x] 4.6 Implement rejoin with `pg_rewind` and fallback to base backup
- [x] 4.7 Implement replication state and lag measurement, slot retention warning, and LSN catch-up wait
- [x] 4.8 Implement the synchronous replication setting and its status reporting
- [x] 4.9 Integration tests with two real Postgres containers: join, promote, rewind rejoin, base-backup fallback

## 5. Inter-agent API

- [x] 5.1 Implement the HTTP server bound to the private address with cluster-token authentication
- [x] 5.2 Implement `GET /v1/state`, `POST /v1/demote`, and the switchover step endpoints
- [x] 5.3 Implement the peer client with timeouts and last-contact tracking
- [x] 5.4 Implement the local Unix-socket control API used by CLI commands
- [x] 5.5 Tests for authentication failure, timeouts and unreachable peer

## 6. Fencing

- [x] 6.1 Implement start confirmation: query peer and leader record, self-demote on higher epoch, honour `on_unconfirmed_start`
- [x] 6.2 Implement the running-leader poll and ordered self-demotion (Synapse, then Postgres, then state)
- [x] 6.3 Implement the promote-time fence: demote reachable leader, require confirmation when unreachable
- [x] 6.4 Implement force flags with audit logging
- [x] 6.5 Table-driven tests for every scenario in the fencing spec

## 7. Media and config sync

- [x] 7.1 Build the sshd sidecar image (restricted rsync only, mounts only the synced directories) and implement credential creation at join
- [x] 7.2 Implement the sync cycle: config and key first, then media; interval scheduling; leader-only
- [x] 7.3 Implement deletion safety (missing or empty source, max-delete limit)
- [x] 7.4 Implement on-demand final sync and last-success tracking for status
- [x] 7.5 Integration test: sync between two containers, interrupted cycle, empty-source abort, credential restriction

## 8. Traffic switching

- [x] 8.1 Define the `traffic.Backend` interface (`Announce`, `ReadLeader`) and config-driven selection
- [x] 8.2 Implement the `proxy` backend and `GET /leader` with epoch header, tied to Synapse health
- [x] 8.3 Write and test the HAProxy example config in `deploy/proxy`
- [x] 8.4 Write and test the Caddy example config in `deploy/proxy`

## 9. Agent reconcile loop

- [x] 9.1 Implement the reconcile loop with the ordering from D3 for becoming and leaving leader
- [x] 9.2 Wire leadership watch, gate, Postgres, sync, traffic and fencing together
- [x] 9.3 Structured logging and a warnings registry consumed by status
- [x] 9.4 Tests driving the loop through role changes with fakes, asserting operation order

## 10. CLI commands

- [x] 10.1 `synha init`: prerequisite checks, Postgres preparation, config and token generation, state `leader` epoch 1
- [x] 10.2 `synha join`: token validation, base backup, sync credential, config pull, state `standby`
- [x] 10.3 `synha status`: local and peer view, warnings, JSON output, exit codes
- [x] 10.4 `synha switchover`: preflight, the seven steps from D7, abort and restore before the point of no return
- [x] 10.5 `synha promote`: lag display, fence, confirmation, epoch bump
- [x] 10.6 `synha rejoin`: leader discovery, discard warning, confirmation, rewind or base backup
- [x] 10.7 Shared confirmation helper that fails when non-interactive without a flag

## 11. Deployment and docs

- [x] 11.1 Agent Containerfile (binary, rsync, OpenSSH client), multi-arch image build in CI, and the `synha` wrapper script for `docker exec` or `podman exec`
- [x] 11.2 `deploy/compose` node example: Synapse (`restart: "no"`), Postgres, agent with the engine socket and state volume, sshd sidecar; fully qualified images and SELinux labels
- [x] 11.2a Verify the example starts unchanged with `docker compose`, rootful `podman compose` and rootless `podman compose` on an SELinux-enforcing host
- [x] 11.3 Quickstart: adopt an existing server, add a standby, put the proxy in front
- [x] 11.4 How-it-works and failure-modes docs, including data-loss and one-time-key caveats for async failover
- [x] 11.5 Runbooks: planned switchover, failover after leader loss, rejoin, rollback to single node

## 12. End-to-end verification

- [x] 12.1 Scripted two-node compose environment with real Synapse and Postgres for local end-to-end runs, runnable on Docker and on Podman
- [x] 12.1a End-to-end run with one Docker node and one Podman node
- [x] 12.2 End-to-end: init, join, send messages, switchover, verify messages and media on the new leader
- [x] 12.3 End-to-end: kill the leader, promote, bring the old leader back, verify it stays down then rejoins
- [x] 12.4 Assert in both runs that two Synapses were never running and two primaries were never writable
- [x] 12.5 Run `openspec validate manual-mode-failover --strict` and fix any findings

## 13. Follow-ups found during implementation

- [x] 13.1 Add a way to turn synchronous replication off through `synha` (today it is only turned on automatically; turning it off needs a manual `ALTER SYSTEM`)
- [x] 13.2 Have `init` report the Postgres container's restart policy, and decide whether anything but `no` should be refused
- [x] 13.3 Make the `promote` prompt say whether the peer will need `rejoin`, instead of always saying so
- [x] 13.4 Reduce the number of addresses a standby's operator must set by hand (derive the advertise addresses from one private address where possible)
- [x] 13.5 When the standby definitively refuses a switchover takeover (it answers that it is not promoting), have the old leader resume leadership by itself; today it stays `demoting` and the operator runs `promote`
- [ ] 13.6 `status` on a node that is not initialised reports "Synapse container not found" and "Postgres stopped" while both run; show what is there (found in the first live deployment)
- [x] 13.7 Ports published on the private address fail to bind if the private link is not up when the engine starts at boot, and Docker does not retry the start, so the agent stays down. Documented in `deploy/compose/README.md` with two fixes: a kernel setting as root, or the optional `boot-helper` service (found in the first live deployment; confirmed from boot logs and a bind test, not by a reboot)
