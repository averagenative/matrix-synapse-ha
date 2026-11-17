## ADDED Requirements

### Requirement: Proxy backend with three backends
The proxy backend documentation and example configurations SHALL cover three health-checked backends, routing to the one whose leader endpoint reports leadership, preferring the higher epoch when more than one reports it.

#### Scenario: Leader moves between three nodes
- **WHEN** leadership moves from the first to the third node
- **THEN** the proxy routes to the third node once its endpoint reports leadership

### Requirement: DNS backend with per-node targets
The DNS backend SHALL support one target per data node and SHALL publish only the current leader's target, withdrawing the previous one.

#### Scenario: Failover to a different standby
- **WHEN** either of two standbys becomes leader
- **THEN** the record points to that node, with the new epoch, and not to the old leader
