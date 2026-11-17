## Context

By this point the agent, both modes, both traffic backends and the chaos harness exist. Nothing yet says how a stranger installs the project, which versions it works with, or how to upgrade a running pair of nodes.

## Goals / Non-Goals

**Goals:**
- Install from a release in minutes, with artifacts that can be verified.
- Upgrade one node at a time with no outage beyond a normal switchover.
- Make the project's safety claims checkable (public chaos results).
- Make contributing straightforward.

**Non-Goals:**
- Distribution packages (deb, rpm, AUR), Helm charts or Ansible roles; welcome from the community later.
- A hosted service or telemetry of any kind.

## Decisions

### D1. Artifacts
Static `synha` binaries for linux/amd64 and linux/arm64; multi-arch images for the agent and for Postgres-with-Patroni on a public registry; a checksums file; signatures with Sigstore cosign (keyless, tied to the CI identity).
*Alternative:* GPG-signed releases. More key management for little gain.

### D2. Semantic versioning with an explicit compatibility rule
Agents whose minor versions differ by at most one, within a major version, interoperate. The inter-agent API carries a protocol version; an agent refuses operations with an incompatible peer and says so in `status`, but never stops a running Synapse because of a version mismatch.

### D3. Versioned state and configuration
The state file and configuration carry a schema version. A newer agent migrates older formats forward on start and keeps a backup. An older agent refuses a newer format with a clear message. This is what makes rolling back an upgrade a documented procedure.

### D4. Rolling upgrade procedure
Upgrade the standby, confirm it is healthy, switch over, upgrade the former leader. In auto mode, upgrade the witness first. A chaos scenario runs this procedure from the previous release to the candidate.

### D5. Compatibility matrix
CI runs the smoke tier against the oldest and newest supported Postgres majors and against the current and previous Synapse releases; the nightly run covers the full matrix. The supported list is published and updated per release.

### D6. Release gate and public results
The release workflow requires a passing full chaos run on the release commit. Each release links to that run's report so users can see what was tested.

### D7. Documentation
A README that states in its first screen what the project does, that it is active/passive, and its data-loss caveats. A docs site built from `docs/` with quickstarts for manual and auto mode, concepts, the failure-modes table, runbooks, configuration reference (generated from the schema), and a comparison with the alternatives (workers, ESS Pro, plain backups). CONTRIBUTING, SECURITY (private reporting route), code of conduct, issue and pull-request templates, changelog.

## Risks / Trade-offs

- **Compatibility promise constrains refactoring** → Limited to one minor version of skew; protocol version makes breaks explicit.
- **Matrix cost in CI** → Smoke tier on pull requests, full matrix nightly.
- **Users treat a young project as production-proven** → README and docs state maturity plainly; pre-1.0 versions until real deployments have run for a sustained period.

## Open Questions

- Repository home (which GitHub account or organisation hosts `matrix-synapse-ha`). The README must state that this is an unofficial community project, not affiliated with Element or the Matrix.org Foundation.
- Which registry: GitHub Container Registry is the default assumption.
