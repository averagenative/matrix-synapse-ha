## Context

`manual-mode-failover` defines `traffic.Backend` (`Announce`, `ReadLeader`) and ships `proxy`. With `proxy`, `ReadLeader` can only relay the peer's own claim. Many self-hosters, including the reference deployment, already route the homeserver name with a DNS record that could be repointed.

## Goals / Non-Goals

**Goals:**
- Traffic follows leadership with no front-door machine.
- A leader record outside both nodes that fencing can read when the peer is unreachable.
- Provider support that the community can extend without touching core code.

**Non-Goals:**
- Running DNS servers.
- GeoDNS, weighted records or health-checked DNS products (operators may use them with the `proxy` endpoint).
- Making federation follow faster than remote caches allow.

## Decisions

### D1. libdns for provider access
`libdns` gives one interface over many providers. Ship Cloudflare, Hetzner DNS and RFC 2136 first; others are a small registration each.
*Alternative:* shelling out to provider CLIs or `lego`-style scripts. Harder to test and to fake.

### D2. Two records
- The service record: the homeserver's A/AAAA (or CNAME) set to the leader's configured public target, with a short TTL (default 60 s).
- The leader record: TXT at `_synha.<name>` with `v=1 node=<id> epoch=<n>`.
Announce writes the leader record first, then the service record, so a reader never sees the service pointing at a node the leader record does not name.

### D3. Read from the source of truth
`ReadLeader` asks the provider API. If the API is unreachable it queries the zone's authoritative name servers directly. It never uses the system resolver, whose cache could return a stale epoch.

### D4. Epoch guard on announce
Before writing, the backend reads the leader record and refuses when it carries a higher epoch than the caller's. Provider APIs have no compare-and-set, so a race between two announcers is possible; the loser discovers the higher epoch on its next poll and self-demotes under the existing fencing rule.

### D5. Fencing uses the leader record as an independent source
Start confirmation already consults "the peer and the leader record". With `dns` the record is truly independent, so a node that cannot reach its peer can still confirm (record names it at its own epoch) or learn it was superseded (record shows a higher epoch). A running leader polls the record on a slower interval (default 30 s) to respect provider rate limits.

### D6. Announce is retried and reported
A failed announce does not block Synapse from starting on the leader; the agent retries with backoff and raises a warning in `status`, because serving with stale DNS is better than not serving. The leader record write failing is treated the same way but is flagged as weakening fencing.

### D7. Guidance on what DNS cannot do
Docs state plainly: clients follow within the TTL; federating servers cache DNS and `.well-known` results for longer and retry with backoff, so inbound federation may lag by minutes. Recommend delegating with `.well-known` served from both nodes (or from the same name) so the delegation itself does not depend on one site.

## Risks / Trade-offs

- **Provider API outage during failover** → Service starts on the new leader but traffic does not move. Mitigation: retries, loud warning, documented manual record change.
- **Credential on both nodes can rewrite the zone** → Mitigation: document zone- or record-scoped tokens per provider.
- **Race between two announcers** → Bounded by the poll interval; covered by a chaos scenario.
- **Resolvers ignoring short TTLs** → Outside our control; documented.

## Open Questions

- Which providers after the first three? Decide from community demand.
- Should the `proxy` and `dns` backends be usable together (DNS for failover between two front doors)?
