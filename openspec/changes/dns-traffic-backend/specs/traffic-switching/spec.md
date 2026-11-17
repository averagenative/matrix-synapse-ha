## ADDED Requirements

### Requirement: DNS backend updates the service record
With the `dns` backend, announcing SHALL set the homeserver's configured DNS record to the leader's configured public target with the configured TTL, through the DNS provider's API.

#### Scenario: Leadership moves
- **WHEN** node B becomes leader and announces
- **THEN** the homeserver record resolves to node B's target at the authoritative servers

#### Scenario: Record already correct
- **WHEN** the leader announces and the record already holds its target
- **THEN** no change is made at the provider

### Requirement: DNS leader record
The `dns` backend SHALL publish a TXT leader record containing the leader's node ID and epoch, and SHALL write it before the service record.

#### Scenario: Announce order
- **WHEN** an announce is interrupted after its first write
- **THEN** the leader record names the new leader while the service record may still name the old one, and never the reverse

### Requirement: Leader record is read from the source of truth
Reading the leader SHALL query the provider API, falling back to the zone's authoritative name servers, and SHALL NOT use a caching resolver.

#### Scenario: Provider API unreachable
- **WHEN** the provider API cannot be reached but the authoritative name servers can
- **THEN** the read returns the record from the authoritative servers

#### Scenario: Nothing reachable
- **WHEN** neither the provider API nor the authoritative servers can be reached
- **THEN** the read returns an error and not a cached value

### Requirement: Epoch guard on announce
The `dns` backend SHALL refuse to announce when the existing leader record carries a higher epoch than the announcing node's.

#### Scenario: Stale leader tries to announce
- **WHEN** a node at epoch N announces and the leader record shows epoch N+1
- **THEN** no record is changed and the node is told a higher epoch exists

### Requirement: Announce failure does not block service
When an announce fails, the agent SHALL keep Synapse running on the leader, retry with backoff, and raise a warning in `status` that says traffic may not be reaching the leader.

#### Scenario: Provider outage during promotion
- **WHEN** a node is promoted while the provider API is down
- **THEN** Synapse starts on the new leader, the announce is retried until it succeeds, and `status` shows the warning until then

### Requirement: Pluggable DNS providers
The `dns` backend SHALL select its provider by configuration and SHALL support at least Cloudflare, Hetzner DNS and RFC 2136 dynamic update. Adding a provider SHALL NOT require changes outside the provider registration.

#### Scenario: Unknown provider
- **WHEN** the configuration names a provider that is not registered
- **THEN** the agent fails at startup with a message listing the supported providers
