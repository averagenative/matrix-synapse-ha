## 1. Backend core

- [ ] 1.1 Add `internal/traffic/dns` implementing `traffic.Backend`, with configuration (provider, zone, record name and type, per-node target, TTL)
- [ ] 1.2 Implement the leader record format (`v=1 node=<id> epoch=<n>`) with parsing and tests, including malformed records
- [ ] 1.3 Implement announce: read, epoch guard, write leader record, then service record; no-op when already correct
- [ ] 1.4 Implement `ReadLeader` through the provider API with fallback to direct authoritative queries; never the system resolver
- [ ] 1.5 Implement retry with backoff and the `status` warnings for failed announce and unreadable record

## 2. Providers

- [ ] 2.1 Add the provider registry and startup validation with a helpful unknown-provider error
- [ ] 2.2 Register Cloudflare
- [ ] 2.3 Register Hetzner DNS
- [ ] 2.4 Register RFC 2136 dynamic update
- [ ] 2.5 Implement an in-memory fake provider for unit and chaos tests

## 3. Fencing integration

- [ ] 3.1 Mark backends as providing an independent leader record or not, and use it in start confirmation
- [ ] 3.2 Add the running-leader record poll with its own interval
- [ ] 3.3 Extend the fencing table-driven tests for the new scenarios

## 4. Verification

- [ ] 4.1 Unit tests for announce order, epoch guard and fallback reads against the fake provider
- [ ] 4.2 Add a fake DNS provider service to the chaos environment
- [ ] 4.3 Chaos scenarios: leader reboots with standby offline; superseded leader boots partitioned; forced promote during partition with DNS reachable; provider outage during promotion
- [ ] 4.4 Manual test against one real provider with a throwaway record

## 5. Documentation

- [ ] 5.1 Per-provider setup with least-privilege token instructions
- [ ] 5.2 TTL, `.well-known` and SRV guidance, and what federation lag to expect
- [ ] 5.3 Runbook for changing the record by hand when the provider API is down
