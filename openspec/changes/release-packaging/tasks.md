## 1. Decisions

- [ ] 1.1 Confirm `LICENSE` (MIT) names the right copyright holder before the first public push
- [ ] 1.2 Confirm the repository home and container registry for `matrix-synapse-ha`; add the "unofficial community project" notice to the README; set the GitHub description and topics

## 2. Versioning

- [ ] 2.1 Embed version, commit and protocol version at build time; add `synha version`
- [ ] 2.2 Add the protocol version to the inter-agent API with the adjacent-minor compatibility check
- [ ] 2.3 Show peer versions and compatibility in `status`; refuse cluster operations with an incompatible peer without touching a running Synapse
- [ ] 2.4 Add schema versions to the state file and configuration, with forward migration, backup, and refusal of newer formats
- [ ] 2.5 Tests for migration, refusal and mixed-version operation

## 3. Release pipeline

- [ ] 3.1 Release workflow: build static binaries for amd64 and arm64, checksums, cosign signatures
- [ ] 3.2 Build and push multi-arch images for the agent and Postgres-with-Patroni
- [ ] 3.3 Gate publishing on the full chaos run for the release commit and link its report in the release notes
- [ ] 3.4 Changelog process and release notes template

## 4. Compatibility

- [ ] 4.1 Define the supported Synapse and Postgres versions and the unsupported-version warning in `init`
- [ ] 4.2 Add the matrix to CI (smoke tier on pull requests, full matrix nightly)
- [ ] 4.3 Add the rolling-upgrade chaos scenario from the previous release to the candidate

## 5. Documentation and community

- [ ] 5.1 README with the active/passive statement, caveats, and a two-minute overview
- [ ] 5.2 Docs site from `docs/`: quickstarts, concepts, failure modes, runbooks, comparison with alternatives
- [ ] 5.3 Generate the configuration reference from the schema
- [ ] 5.4 Upgrade and rollback guide, and artifact verification steps
- [ ] 5.5 CONTRIBUTING, SECURITY, code of conduct, issue and pull-request templates
- [ ] 5.6 Cut the first pre-1.0 release and announce it where Matrix self-hosters gather
