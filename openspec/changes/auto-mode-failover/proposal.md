## Why

Manual mode needs a person awake to fail over. With a third, data-less witness node the cluster has a quorum, so it can elect a leader safely and fail over by itself when a site dies. This is the mode the project is ultimately for: home server plus a VPS plus a tiny witness, surviving the loss of any one of them.

## What Changes

- Add an `auto` cluster mode in which Patroni manages Postgres (election, promotion, demotion, rejoin) using a three-member etcd cluster spread over the two data nodes and the witness.
- Add a `patroni` leadership provider: the agent follows Patroni's decision and never elects on its own.
- Add a witness role: a node that runs only etcd and a minimal agent, holds no Synapse data, and can never become leader.
- Add auto-mode fencing: Synapse stops when the node loses the leader lock or contact with the quorum, within the lock's time-to-live.
- Add Synapse-failure handling: when Synapse cannot be kept healthy on the leader while the standby is healthy, hand leadership over.
- Add CLI: `synha auto init`, `auto join`, `witness init` (TLS enrolment with a pinned CA and one-time join tokens), `auto check`, `auto bootstrap` (designates the node that creates or adopts the cluster), a per-node migration of a manual-mode cluster (`auto bootstrap adopt`, `auto finish-migration`; this replaces the planned `enable-auto`), repair commands (`auto render`, `renew`, `allow-enroll`, `member replace|rejoin|remove`), and auto-mode behaviour for `switchover`, `promote`, `rejoin` and `status`.
- Add a Postgres-with-Patroni image, etcd and witness Compose files, and chaos scenarios for three sites.
- Depends on `manual-mode-failover` and `chaos-harness`. Works with either traffic backend.

## Capabilities

### New Capabilities
- `patroni-leadership`: Leadership derived from Patroni and etcd, automatic failover behaviour, and epoch handling in auto mode.
- `witness`: The witness node role, its footprint, and placement requirements.

### Modified Capabilities
- `fencing`: adds the quorum-based rules that apply in auto mode.
- `cli`: adds witness and migration commands and auto-mode behaviour of existing commands.

## Impact

- New packages `internal/leadership/patroni` and `internal/etcd`; new image `deploy/compose/postgres-patroni`; new Compose files for etcd and the witness.
- New runtime dependencies: Patroni, etcd, and a third machine in a separate failure domain from both data nodes.
- In auto mode Patroni owns the Postgres configuration and lifecycle; the agent's own replication code from manual mode is not used.
- Migrating from manual to auto mode involves a short planned outage on the leader.
- etcd runs across WAN links, so its timing parameters must be tuned and all three nodes need mutual reachability on the private link.
