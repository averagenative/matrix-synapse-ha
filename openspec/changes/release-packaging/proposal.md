## Why

A failover tool is only useful to the community if people can install it, upgrade it safely across two nodes that cannot both be down, and judge whether to trust it. This change turns the working code into a project others can adopt and contribute to.

## What Changes

- Publish versioned releases: static binaries and multi-architecture container images, with checksums and signatures.
- Define and test compatibility: supported Synapse and Postgres versions, and agents of adjacent versions working together so nodes can be upgraded one at a time.
- Version the on-disk state and configuration formats with forward migration.
- Gate releases on the full chaos run.
- Add the project's public face: README, documentation site, contribution guide, security policy, issue templates, changelog.
- Depends on the earlier changes; can begin once `manual-mode-failover` and `chaos-harness` are complete.

## Capabilities

### New Capabilities
- `distribution`: Release artifacts, versioning and compatibility guarantees, rolling upgrades, and project documentation requirements.

### Modified Capabilities

None.

## Impact

- New release workflow, image registry usage, and signing keys to manage.
- The inter-agent API and state file gain explicit version fields.
- CI time increases with the compatibility matrix.
- Requires a decision on the public repository name and home. The licence is MIT.
