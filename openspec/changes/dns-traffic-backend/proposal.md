## Why

The `proxy` traffic backend depends on a front door that is itself a single point of failure. Switching the DNS record instead lets either site die without taking the service down. A DNS-hosted leader record also gives manual mode an independent place to check who the leader is, which closes the gap where a returning old leader can only ask its (possibly unreachable) peer.

## What Changes

- Add a `dns` traffic backend that points the homeserver's record at the current leader through the DNS provider's API.
- Publish a TXT leader record carrying the leader's node ID and epoch, and read it from the provider or the authoritative servers, not from caching resolvers.
- Refuse to announce over a record that carries a higher epoch.
- Extend fencing so the leader record is an independent confirmation source at start and while running.
- Support a first set of providers through `libdns`, plus RFC 2136 dynamic update for self-hosted DNS.
- Document TTL choice, `.well-known` and SRV delegation, and how long federation takes to follow a change.
- Depends on `manual-mode-failover`.

## Capabilities

### New Capabilities

None.

### Modified Capabilities
- `traffic-switching`: adds the `dns` backend and the leader record requirements.
- `fencing`: adds the independent leader record as a confirmation source.

## Impact

- New package `internal/traffic/dns` and a dependency on `libdns` provider modules.
- Each node needs a DNS API credential scoped to the homeserver's zone.
- New configuration: provider, zone, record name and type, per-node target address, TTL.
- New chaos scenarios using a fake DNS provider inside the test environment.
