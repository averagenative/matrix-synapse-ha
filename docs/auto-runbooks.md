# Automatic-mode runbooks

These procedures cover the operations you run in an automatic-mode cluster:
two data nodes with Postgres under Patroni, and a witness. Every node runs
etcd. Each runbook says when to use it, what to check first, the steps, how to
verify the result, and what can go wrong. The manual-mode runbooks are in
[runbooks.md](runbooks.md).

Read [deploy/compose/auto/README.md](../deploy/compose/auto/README.md) first.
It explains the bring-up, the files in `config/auto/` and the migration from
manual mode. These runbooks use the same conventions.

- Run the commands of a data node in `deploy/compose/auto`, and those of the
  witness in `deploy/compose/auto/witness`. Change into the directory once and
  stay there.
- `compose` means `docker compose`, `podman compose` or `podman-compose`, with
  the compose file of that directory. `engine` means `docker` or `podman`. Set
  shell aliases so that the commands run as written:

  ```sh
  alias compose='docker compose' engine=docker        # Docker
  alias compose=podman-compose engine=podman          # Podman
  ```

- `../synha` runs `synha` inside the agent container on a data node. On the
  witness, run `../../synha`. A command that says `../synha` applies to the
  witness as `../../synha`, unless the runbook says it is for data nodes only.
- podman-compose has no `rm` command, so these runbooks never use `compose rm`.
  To replace a container, run `compose up -d --force-recreate <service>`. To
  remove one, run `engine rm -f <container-name>`. Put `CONTAINER_PREFIX` in
  front of the name if you set it.
- The volumes are named `synha_<volume>` on a data node (compose project
  `synha`) and `synha-witness_<volume>` on the witness. Remove them with
  `engine volume rm`.
- The boot helper is under a compose profile. Write `compose --profile
  boot-helper stop boot-helper` to stop it and `compose --profile boot-helper
  up -d boot-helper` to start it.
- Run SQL with `compose exec -T postgres psql -U synapse -d postgres ...`. Use
  the role you set in `postgres.superuser` if it is not `synapse`.
- Never run a bare `compose up`. It would start Synapse, and only the agent may
  start Synapse. Always name the services.
- Names such as `X`, `Y`, `home`, `vps` and `witness` are node IDs from
  `auto.members`.

Runbooks in this page:

- [Replace a dead data node](#replace-a-dead-data-node)
- [Replace the witness](#replace-the-witness)
- [An etcd member lost its data](#an-etcd-member-lost-its-data)
- [A replica cannot catch up](#a-replica-cannot-catch-up)
- [A node held for a timeline collision](#a-node-held-for-a-timeline-collision)
- [A promotion withheld for a newer timeline](#a-promotion-withheld-for-a-newer-timeline)
- [A rejoin does not complete](#a-rejoin-does-not-complete)
- [etcd is out of space](#etcd-is-out-of-space)
- [Disk full on the leader](#disk-full-on-the-leader)
- [Back up and restore the CA key](#back-up-and-restore-the-ca-key)
- [Restore after losing etcd entirely](#restore-after-losing-etcd-entirely)
- [A node frozen longer than the lock](#a-node-frozen-longer-than-the-lock)
- [The container engine does not answer](#the-container-engine-does-not-answer)
- [Renew certificates](#renew-certificates)
- [Rolling upgrade](#rolling-upgrade)
- [Repair stream positions after a switchover and back](#repair-stream-positions-after-a-switchover-and-back)
- [Start over](#start-over)

## Commands

| Command | Where | What it does |
| --- | --- | --- |
| `synha status` | any node | the cluster as the agent sees it |
| `synha auto check` | any node | read-only health check; exits with 1 when something FAILs |
| `synha auto check --patroni` | a data node | the same, and the local Patroni must answer |
| `synha auto render` | any node | writes the generated files again from `config.yaml`; never a new CA or password |
| `synha auto renew` | issuing node | issues this node's certificate again from the same CA |
| `synha auto allow-enroll NODE` | issuing node | a new one-time join token for NODE |
| `synha auto join ...` | a data node | enrolls this node with the issuing node |
| `synha witness init ...` | the witness | enrolls the witness with the issuing node |
| `synha auto member replace NODE` | a healthy node | removes NODE's etcd member and adds it back empty |
| `synha auto member rejoin` | the repaired node | points etcd at a fresh data directory that joins the running cluster |
| `synha auto member remove NAME_OR_ID` | a healthy node | removes a stale etcd member that is not in `auto.members` |
| `synha auto member reset` | every node | starts a new, empty etcd cluster with the same token, after all etcd volumes are removed |
| `synha auto accept-store` | both data nodes | after etcd was restored or set up again: lets the agent use the new etcd; until then it keeps Synapse and Postgres stopped |
| `synha auto ensure-roles` | a data node | sets the rewind role (and with `--replication` the replication role) in a running primary |
| `synha auto bootstrap new\|adopt\|restore` | a data node | designates the node whose Patroni may create the cluster |
| `synha auto bootstrap show\|clear` | any node | shows or removes the designation |
| `synha switchover` | the leader | moves leadership to the other data node without data loss |
| `synha rejoin` | a replica | deletes this node's database and copies it again from the leader |

## Replace a dead data node

### When to use it

Use this when a data node, call it `X`, is gone for good: the machine is lost,
or you rebuild it from scratch. The other data node, `Y`, leads and keeps
serving. etcd runs 2 of 3 members, so the cluster has no fault tolerance until
you finish.

If `X` only lost its etcd data, use
[An etcd member lost its data](#an-etcd-member-lost-its-data) instead.

Do not use `patronictl remove`. It deletes the keys of the whole cluster in
etcd, not only `X`'s. `X`'s Patroni member key expires by itself, and Patroni
drops `X`'s replication slot on `Y` after `member_slots_ttl` (30 minutes).

### Before you start

Run the commands on `Y` in `deploy/compose/auto`. Run the commands on the
witness in `deploy/compose/auto/witness`, with `../../synha`.

1. On `Y`, run `../synha status`. Check that `Y` holds the leader lock, that
   Synapse runs and is healthy, and that `X` and its etcd member show as
   unreachable.
2. On `Y` and on the witness, run `../synha auto check` (`../../synha auto
   check` on the witness). Check that the quorum line says `2 of 3 members`,
   and that the only FAILs or warnings name `X`. Both healthy nodes must show
   `X`'s member as unreachable. From one node alone, a partition can make a
   healthy member look dead.
3. Find out which node is the issuing node: the one that has
   `config/auto/ca.key`. On that node, run:

   ```sh
   ls -l config/auto/ca.key
   ```

   If `X` was the issuing node, `Y` has no `ca.key`. Restore the CA backup onto
   `Y` first (see [Back up and restore the CA key](#back-up-and-restore-the-ca-key)).
   Without a backup you cannot enroll the new node. Your only way out is
   [Start over](#start-over).
4. Prepare the new machine with the same node ID and the same private address
   as `X`, the prerequisites of the README, and the images.

### Steps

1. On `Y`, remove the dead etcd member and add it back empty:

   ```sh
   ../synha auto member replace X
   ```

   The command refuses while `X`'s etcd still answers, and when the cluster
   has no quorum without `X`. It also refuses while etcd lists a member that is
   not in `auto.members`. Run `../synha auto member remove <id>` for that
   member first, then run `member replace` again.
2. If `X` was the issuing node, copy `ca.key` and `ca.crt` from the backup to
   `Y`'s `config/auto/` and set the mode (the details are in the CA runbook):

   ```sh
   chmod 0600 config/auto/ca.key
   ```

   `Y` is now the issuing node.
3. On the issuing node, mint a join token for the new `X`:

   ```sh
   ../synha auto allow-enroll X
   ```

   Copy the printed `synha auto join ...` command. It works once, for `X`
   only, for one hour by default (`--ttl`).
4. On the new `X`, create `.env` and `config/config.yaml` as in the README
   bring-up. `node_id` and `private_address` must be the ones `X` had, and
   `auto.members` must be the same as on the other nodes. Then create the
   Synapse container without starting it, and start the agent and the sync
   sidecar:

   ```sh
   compose up --no-start synapse
   compose up -d synha sync-sshd
   ```

   Use this release's `compose.yaml`: its Synapse container runs synha's start
   gate (see "Synapse's start gate" in the [node stack README](../deploy/compose/README.md)), and `auto join`
   refuses a Synapse container without it.

5. On the new `X`, run the command from step 3:

   ```sh
   ../synha auto join --peer <issuer address>:7480 --token <X token> --ca-hash sha256:<pin>
   ```

   The command also sets up file sync with the issuing node. If the issuing
   node is `Y` after a restore, the pin is the pin of the restored CA.
6. On `X`, restart the agent, so it reads the new material:

   ```sh
   compose restart synha
   ```

7. On `X`, let etcd join the running cluster instead of starting a new one:

   ```sh
   ../synha auto member rejoin
   ```

   The command checks that the cluster lists `X` as added but not started.
   After you confirm, it writes `etcd.env` with `initial-cluster-state
   existing` and a fresh data directory.
8. On `X`, start etcd:

   ```sh
   compose up -d etcd
   ```

9. On every node, run `../synha auto check` (on the witness,
   `../../synha auto check`). Repeat until the quorum line says `3 of 3
   members; can lose 1 more` and nothing FAILs.
10. On `X`, start Postgres:

    ```sh
    compose up -d postgres
    ```

    The start guard in the Patroni image finds the cluster in etcd and an
    empty data directory. It starts Patroni, which clones the database from
    `Y`. The clone asks `Y` for an immediate checkpoint and then takes as
    long as it takes to copy the database. Follow it with `compose logs -f
    postgres`.

### Verify

1. On either data node, run `../synha status`. Expect three etcd members with
   quorum, `Y` as the leader with Synapse running, and `X` as a streaming
   standby with a small lag.
2. On `X`, run `../synha auto check --patroni`. Expect no FAIL.
3. Wait for file sync from `Y`. It fills `X`'s Synapse volume. `../synha
   status` shows the age of the last sync.

### What can go wrong

- **`member replace` refuses because `X` still answers.** The old machine is
  still on. Turn it off, or use `--force` only when you are sure it will not
  come back.
- **`member replace` waits with `etcd refuses the add for now (unhealthy
  cluster) on <node>`, or then fails.** It asks the other members in turn by
  itself. See [An etcd member lost its data](#an-etcd-member-lost-its-data):
  running it again is safe.
- **`member replace` refuses because there is no quorum.** Two members are
  down. Do not continue. Use
  [Restore after losing etcd entirely](#restore-after-losing-etcd-entirely)
  if the data is gone, or bring a member back.
- **`auto join` is refused with a list of keys.** The new node's
  `config.yaml` differs from the issuing node's in a cluster-wide setting.
  Change the listed keys, then run the command again. Nothing changed.
- **The token expired or was used.** Run `../synha auto allow-enroll X` on the
  issuing node again.
- **`X`'s address changed.** The certificates, the etcd peer URL and
  `patroni.yml` name the address. Edit `auto.members` on all three nodes, run
  `../synha auto render` on each, and issue new certificates for `X` with the
  join command above. Restart Patroni on the other data node as
  [Renew certificates](#renew-certificates) describes, because `patroni.yml`
  lists the etcd hosts.
- **Postgres on `X` waits and the guard says why.** The guard logs lines that
  start with `synha-guard:`. Read them with `compose logs postgres`. If etcd
  has no quorum, it waits. If the data directory belongs to another database,
  it waits with an explanation: remove the volume of `X`'s old data and start
  again.
- **The clone fails for lack of disk space on `Y` or `X`.** Free the space and
  run `compose restart postgres` on `X`.

## Replace the witness

### When to use it

Use this when the witness machine is lost, or you move it. The data nodes keep
serving. etcd runs 2 of 3 members, so the cluster cannot lose another node
until you finish.

### Before you start

Run the commands on a data node in `deploy/compose/auto`, with `../synha`. Run
the commands on the witness in `deploy/compose/auto/witness`, with
`../../synha`.

1. On a data node, run `../synha status` and `../synha auto check`. Check that
   a data node leads, Synapse runs, and only the witness's etcd member shows as
   unreachable. Run `../synha auto check` on both data nodes. Both must show the
   witness's member as unreachable.
2. Pick the failure domain of the new witness. It must not share a site, power
   feed or network with a data node. See the placement section of the README.
3. Prepare the new machine: the agent image, and the prerequisites of the
   README. On a rootless Podman host, enable lingering and Podman's restart
   service, or the containers do not come back after a reboot:

   ```sh
   sudo loginctl enable-linger "$USER"
   systemctl --user enable --now podman-restart.service
   ```

4. Find the issuing node (the one with `config/auto/ca.key`). If it is gone,
   restore the CA first; see
   [Back up and restore the CA key](#back-up-and-restore-the-ca-key).

### Steps

If the witness keeps its node ID and private address, start at step 1. If the
address changes, first do the address change below, then step 1.

1. On a data node, remove the dead etcd member and add it back empty:

   ```sh
   ../synha auto member replace witness
   ```

   If it refuses because etcd lists a member that is not in `auto.members`,
   run `../synha auto member remove <id>` first.

2. On the issuing node, mint a join token:

   ```sh
   ../synha auto allow-enroll witness
   ```

3. On the new witness, in `deploy/compose/auto/witness`:

   ```sh
   cp .env.example .env
   mkdir config
   cp config.example.yaml config/config.yaml
   compose up -d synha
   ```

   Edit `.env` and `config/config.yaml` first: the node ID, the address and
   the same `auto.members` as on the data nodes.
4. Run the command from step 2:

   ```sh
   ../../synha witness init --peer <issuer address>:7480 --token <witness token> --ca-hash sha256:<pin>
   ```

   The command checks that both data nodes answer, and asks for confirmation
   when the addresses suggest a shared network.
5. Restart the agent, rejoin etcd to the running cluster, and start etcd:

   ```sh
   compose restart synha
   ../../synha auto member rejoin
   compose up -d etcd
   ```

6. On every node, run `auto check` until the quorum line says `3 of 3
   members` and nothing FAILs.

**New address.** `patroni.yml` lists the etcd hosts, so Patroni must restart
on both data nodes. Do this before step 1:

1. On both data nodes and on the witness, change the witness's address in
   `auto.members` in `config/config.yaml`.
2. On both data nodes, run `../synha auto render`. It prints what to restart.
3. On the standby, run `compose restart postgres`. Wait until `../synha
   status` shows it as streaming.
4. On the leader, run `../synha switchover`. Then run `compose restart
   postgres` on the old leader, which is now the standby.
5. Go on with step 1 above. The new witness gets a certificate for its new
   address when it enrolls.

### Verify

1. On a data node, run `../synha status`. Expect three etcd members with
   quorum and the witness listed as healthy.
2. On the witness, run `../../synha status`. Expect its own etcd member, the
   quorum and who leads.
3. On a data node, run `../synha auto check`. Expect `3 of 3 members; can lose
   1 more`.

### What can go wrong

- **`witness init` cannot reach a data node.** It fails and changes nothing.
  Fix the link and the firewall, then run it again.
- **The witness is in the same /24 as a data node.** The command warns and
  asks you to confirm. On an overlay network such as Tailscale the address says
  nothing about the location. Check the placement yourself.
- **etcd on the new witness does not start.** Check `compose logs etcd`. A
  clock that is more than a few seconds off breaks certificate checks. Fix NTP.
- **Containers do not start after a reboot.** Lingering or
  `podman-restart.service` is missing on a rootless Podman host.

## An etcd member lost its data

### When to use it

Use this when one member's etcd data is gone: the volume was removed, someone
ran `compose down -v`, or the disk failed. The node itself and its other files
are intact.

Symptoms: that node's etcd container restarts in a loop, and `auto check` on
another node shows that member as unreachable. Its log says it cannot fetch the
cluster information from its peers, or that the member has already been
bootstrapped. That refusal is on purpose: once a member has joined, synha
renders its etcd settings so that it never starts again without its data
(see "What each file holds" in the README).

Repair one member at a time. If two members lost their data, the cluster has no
quorum. Use [Restore after losing etcd entirely](#restore-after-losing-etcd-entirely).

### Before you start

Run the commands on a data node in `deploy/compose/auto`, with `../synha`. On
the witness, run them in `deploy/compose/auto/witness`, with `../../synha`.

1. On both healthy nodes, run `../synha auto check`. Check that exactly one
   member is unreachable and that the quorum line says `2 of 3 members`. Both
   nodes must show the same member as unreachable. From one node alone, a
   partition can make a healthy member look dead.
2. On the broken node, run `compose logs --tail 20 etcd`. It shows the restart
   loop and the reason.
3. Check that the broken node still has `config/auto/` with its certificate
   and `etcd-state.yaml`.

### Steps

1. On a healthy node, remove the member and add it back empty. `<id>` is the
   node ID of the broken node:

   ```sh
   ../synha auto member replace <id>
   ```

   The command refuses while etcd lists a member that is not in
   `auto.members`. Run `../synha auto member remove <id>` for that member
   first.
2. On the broken node, point etcd at a fresh data directory that joins the
   running cluster. The command asks for confirmation:

   ```sh
   ../synha auto member rejoin
   ```

3. On the broken node, recreate the etcd container:

   ```sh
   compose up -d --force-recreate etcd
   ```

4. On every node, run `../synha auto check` until the quorum line says `3 of 3
   members`.

### Verify

1. Run `../synha auto check` on all three nodes. Expect no FAIL, one cluster
   ID, and the member list equal to `auto.members`.
2. On a data node, run `../synha status`. Expect three etcd members with
   quorum.

The old data stays in the volume, under `/etcd-data` or under the previous
`gen-N` directory. etcd does not use it. Remove it later if you need the space.

### What can go wrong

- **`member replace` refuses because the member still answers.** Its etcd is
  not broken. Look for another cause. Use `--force` only when you are sure.
- **`member replace` refuses because there is no quorum.** Another member is
  down too. Fix that one first, or restore etcd.
- **`member replace` waits with `etcd refuses the add for now (unhealthy
  cluster) on <node>`.** A member adds another only once its own connections
  to the other members have lasted 5 seconds, which right after the removal,
  or on a poor link, takes a moment. A member can also keep refusing for
  longer, while another accepts. A refusal changes nothing, so the command
  asks the next member that answers at once (`Asking <node> instead.`), and
  when all have refused, asks them again in turn every 2 seconds for up to a
  minute. Before each new try it lists the members, and it never adds a
  member whose peer URL is listed already. If it then fails with `etcd still
  refused after ..., on every member that answers (<node> N times, ...)`
  and `the cluster now has 2 members: run this command again`, check the
  link between the remaining members (`../synha auto check`, and `compose
  logs etcd` for `rejecting member add request` and `peer became`), then run
  `../synha auto member replace <id>` again: it lists the members first and
  only adds the member back.
- **`member replace` says the outcome of the add is unknown.** etcd took the
  add but did not answer in time, or it answered with an error that does not
  say whether the add was applied. The command does not ask another member
  then. Run `../synha auto member replace <id>` again: if the add went
  through, it finds the new member by its peer URL, removes it and adds it
  back.
- **`member replace` says the outcome of the removal is unknown.** etcd did
  not answer the membership change in time, usually because a disk is slow
  (etcd logs `slow fdatasync`). Run `../synha auto member replace <id>`
  again: it lists the members first, and if the removal went through it only
  adds the member back.
- **The broken node is slow while etcd loops.** Podman restarts a failing
  container at once, with no backoff, so the loop keeps the container engine
  busy, and the agent, Patroni and Synapse on that node wait for it. If you
  cannot repair the member soon, stop the loop with `compose stop etcd` on the
  broken node; step 3 starts etcd again.
- **etcd still loops after the recreate.** Check `compose logs etcd`. A
  certificate that is expired or names another address needs
  [Renew certificates](#renew-certificates).
- **A stale member remains in the list.** `auto check` reports a member that is
  not in `auto.members`. Remove it with `../synha auto member remove
  NAME_OR_ID` on a healthy node.
- **You repaired two members at once.** Do not. Wait for `3 of 3` before the
  next member.

## A replica cannot catch up

### When to use it

Use this when the standby's database cannot follow the leader any more. The
replication slot was invalidated or the WAL it needs is gone.

The WAL can also be gone after a double promotion: during a long network
fault, Patroni on the standby took the leader lock and promoted its Postgres,
then lost the lock again, and Patroni rewound the database with `pg_rewind`
when the link came back. To start, the rewound database needs the WAL from
the last checkpoint before the two diverged. If neither node kept it, its
Postgres stays in `starting` and never accepts connections. The leader keeps
at least the last `wal_keep_size` of WAL (1 GB by default; see
[`auto.patroni.parameters`](configuration.md#autopatroniparameters)). So a
rewound node lacks that WAL only when the leader wrote more than that after
the checkpoint, or when the cluster still runs with Patroni's `128MB` (see
[Rolling upgrade](#steps-the-synha-agent)).

Symptoms:

- On the replica, `status` exits with 1 and says `this node is a replica of
  <leader> but does not stream from it`.
- After a double promotion and rewind: on the replica, `status` exits with 1
  and says `this node is a replica of <leader>, but Patroni has reported its
  Postgres starting for <duration>`. `status` reports this after its Postgres
  has been starting for 2 minutes. `status` also reports `cannot read Postgres
  status: not asked: Patroni reports Postgres starting`.
- On the leader, `status` warns that the replica `is N bytes behind ..., more
  than auto.patroni.maximum_lag_on_failover`: Patroni would not promote it, so
  losing the leader stops the homeserver.
- On the leader, `status` warns that `<replica> has not been seen streaming
  from this node since <time>`, once that has lasted 30 seconds, with the
  bytes of WAL it lacks. If the leader is lost now, a failover to the replica
  loses them.
- While the replica is down, `auto check` on the leader FAILs with `slot ...
  was invalidated (wal_status lost)`. Once the replica runs again, Patroni
  creates the slot again, and `auto check` only warns that the slot `is about
  to lose WAL its standby needs (wal_status unreserved)`.
- The standby's Postgres log (`compose logs postgres`) says `requested WAL
  segment ... has already been removed`. After a double promotion and rewind,
  the log says this every 5 seconds, and the lines before it show
  `pg_rewind exit code=0` and `starting backup recovery with redo LSN ...`.
  If the log instead shows `started streaming WAL from primary` without that
  error, wait: the replica is catching up, and a large backlog takes longer
  than 2 minutes.
- The standby's Postgres log repeats `unexpected timeline ID <n> in WAL
  segment ...`, and its walreceiver starts again and again: `started
  streaming WAL from primary at ... on timeline <n>`, then `terminating
  walreceiver process due to administrator command`. A timeline placeholder
  sits on top of the standby's history: see [Look for a timeline
  placeholder](#look-for-a-timeline-placeholder) first, because a restart
  fixes that without a copy.
- On the replica, `status` says `Patroni reports Postgres stopped` for
  minutes, and the replica's Postgres log repeats `running pg_rewind from
  <node> in progress` every 10 seconds while `<node>` is down or cut off.
  The node that the rewind copies from was lost during the rewind. With the
  Patroni image's libpq keepalives (design D52) the rewind ends within 2
  minutes and Patroni tries again by itself. If it still waits after 5
  minutes (a Patroni image from before them, or rootless Podman between
  hosts, see [known limits](failure-modes.md#known-limits-in-automatic-mode)),
  run the [Steps](#steps) on the replica once a leader runs again: `synha
  rejoin` stops the rewind and copies the database instead.
- On the replica, `status` says `its walreceiver has not connected to the
  primary in <duration>`, or that it `says streaming but has received nothing
  from the primary for <duration>`. The network, or the leader's Postgres,
  does not answer the walreceiver's connection, and nothing in Postgres ends
  that wait. After 2 minutes one of two things ends the walreceiver, and
  Postgres starts a new one within 5 seconds:
  - With the Patroni image's libpq keepalives (design D52), when the leader
    acknowledges nothing, the kernel ends the connection after 120 seconds,
    usually first. The replica's Postgres log says `could not connect to the
    primary server: ... could not receive data from server: Operation timed
    out` (or `Connection timed out`), about every 2 minutes while the link
    stays broken, and `status` shows no stop.
  - Otherwise the agent stops the walreceiver, and `status` warns about each
    stop (`the agent stopped this node's walreceiver`). The agent waits 2, 4,
    8, 16, then 30 minutes between stops.

  If either repeats, the link between the nodes drops traffic to or from the
  leader's port 5432: fix the link. A copy does not help while the link is
  broken. If the warning says that the agent `could not stop this node's
  walreceiver`, it names the reason; the agent tries again every 2 minutes.

### Look for a timeline placeholder

Every promotion reserves its timeline number in etcd first, and Patroni's
`pre_promote` hook writes a placeholder history file on the promoting node for
each number below it that another node took. The placeholder makes Postgres
skip the number. When a promotion is cancelled after the hook wrote a
placeholder, the file can stay on top of the node's history. Each start of
Postgres removes such files, but a Postgres started some other way (by hand,
or with a Patroni image from before the hook) treats the placeholder as its
timeline and waits forever for WAL on it.

Skipped numbers are normal. `patronictl history` lists only the ancestors of
the current timeline, so a skipped number never appears there. For example,
after a promotion from timeline 5 that skipped 6, it shows a row for 5 and
none for 6.

1. On the standby, print the first line of each history file:

   ```sh
   compose exec -T postgres sh -c 'head -n 1 /var/lib/postgresql/data/pg_wal/*.history'
   ```

   Use your data directory if `postgres.data_dir` is not the default. A
   placeholder's first line starts with `# synha: timeline`.
2. If the file with the highest number is a placeholder, restart Postgres:

   ```sh
   compose restart postgres
   ```

   The start removes the placeholders on top of the history and logs `removed
   timeline placeholders on top of the history chain`. Wait for `../synha
   status` to show the replica `streaming`.
3. If the Patroni image has no timeline hook (`auto check` warns that the
   node `runs a Patroni image without the timeline hook`), nothing removes
   the file. Continue with [Steps](#steps): the copy replaces the database
   and its history.

### Before you start

Run the commands on a data node in `deploy/compose/auto`.

1. On the leader, run `../synha status`. Check that the leader holds the lock
   and that Synapse runs. Never run the fix on the leader.
2. On the leader, check the free disk space of the Postgres volume. The copy
   needs room on the standby, and the leader keeps WAL for the new standby
   while it copies. Find the path of the volume, then check the free space
   there:

   ```sh
   engine volume inspect --format '{{.Mountpoint}}' synha_postgres-data
   df -h <mountpoint>
   ```

   Replace `<mountpoint>` with the printed path. On rootless Podman, the path
   is in your home directory.
3. On the replica, run `../synha auto check --patroni`. Check that Patroni
   answers and that the replica is the one with the problem.

### Steps

1. On the replica, run:

   ```sh
   ../synha rejoin
   ```

   The command asks Patroni to reinitialize the member. After you confirm,
   Patroni deletes this node's database and copies it again from the leader.
   If Patroni is running `pg_rewind`, the command stops it first and warns
   `Patroni was running pg_rewind from <node>; the rejoin cancelled it and
   copies the database instead`.
2. Follow the copy:

   ```sh
   compose logs -f postgres
   ```

### Verify

1. On either data node, run `../synha status`. Expect the replica as
   `streaming` with a small lag.
2. Run `../synha auto check --patroni` on the replica. Expect no FAIL for the
   slot.

### What can go wrong

- **The leader runs out of disk space during the copy.** Free space first,
  then run `../synha rejoin` again.
- **The lag grows again.** The replica is slower than the write rate, or
  `replication.max_slot_wal_keep_size` is too small for your outages. Raise it
  in `config.yaml` on both data nodes and run `../synha auto render` on both.
- **The command refuses.** It needs a leader and etcd quorum. Read the
  message.
- **The copy takes long.** It copies the whole database. The leader keeps
  serving. Do not interrupt it. If nothing is copied for minutes at the start,
  the node's `patroni/patroni.yml` predates the immediate checkpoint
  (`basebackup` with `checkpoint: "fast"`), and the copy waits for the
  leader's next checkpoint: let it finish, then see [Rolling
  upgrade](#rolling-upgrade).

## A node held for a timeline collision

### When to use it

Use this when the agent holds a data node because it led on a timeline that
the other node then took too. Every promotion reserves its own timeline
number in etcd (the Patroni image's `pre_promote` hook), but a promotion
without the hook, or with the reservation lost with etcd's data, can take a
number another node already took. Patroni then starts the old leader as a
replica of the new one without `pg_rewind`, because it rewinds only onto a
higher timeline. The old leader's database keeps writes the new leader never
had. The agent notices this after 30 seconds, stops the node's Postgres
container and keeps it stopped.

Symptoms:

- On the held node, `status` exits with 1 and says `this node led on timeline
  <n>, and Patroni then made it a replica of <leader>, which leads on timeline
  <n> too`. It also says `Patroni does not answer because the Postgres
  container it runs in is kept stopped`.
- On the other node, `status` and `auto check` (row `timelines`) say `<node>
  is held (D45)`.
- The held node's agent log says `TIMELINE COLLISION`.
- On the leader, `status` can also say `<node> led on timeline <n>, the
  timeline the leader <leader> runs on`, before the hold or with an older
  agent on the other node.

While the node is held, its Patroni does not run, and its `pre_promote` hook
refuses a promotion. If the leader is lost now, no node takes over by itself.

### Before you start

Run the commands on the held node in `deploy/compose/auto`.

1. Run `../synha status` on the leader. Check that the leader holds the lock
   and that Synapse runs.
2. Decide which data you keep. The held node's writes since the two
   promotions took the same number are not on the leader, and the leader's
   are not on the held node. `synha rejoin` keeps the leader's and loses the
   held node's. Keep the held node's only when the leader is lost.

### Steps

1. If the leader runs, on the held node run:

   ```sh
   ../synha rejoin
   ```

   After you confirm, the agent starts the Postgres container and has Patroni
   delete this node's database at once and copy it again from the leader. The
   hold ends when the node streams from the leader on the leader's timeline.
2. If the leader is lost and you accept losing what it accepted, on the held
   node run:

   ```sh
   ../synha promote --yes
   ```

   The prompt names the epoch from which the leader's writes are lost. The
   command refuses while another node holds the leader lock.

Do not run `patronictl reinit` by hand instead of `synha rejoin`. The agent
does not see a hand reinitialization, and the copy of the leader's database on
the leader's timeline then looks like a collision: the node is held again
after 30 seconds. If that happened, run `../synha rejoin`, which ends it.

### Verify

1. On the formerly held node, run `../synha status`. Expect no problem and
   the replica as `streaming`.
2. Run `../synha auto check` on any node. Expect the row `timelines` without
   FAIL.

### What can go wrong

- **The rejoin does not stream within 10 minutes.** Patroni may still be
  copying the database. The hold stays until the node streams. Follow the
  copy with `compose logs -f postgres`. If it has not completed an hour after
  Patroni accepted the reinitialization, see [A rejoin does not
  complete](#a-rejoin-does-not-complete).
- **Patroni never accepts the reinitialization.** The command fails, and the
  hold applies again: the agent stops the container. Read the message, then
  run `../synha rejoin` again.
- **`synha promote --yes` refuses.** Another node holds the leader lock. Run
  `../synha rejoin` instead.

## A promotion withheld for a newer timeline

### When to use it

Use this when no node holds the leader lock because the data node that runs is
behind another node's newer timeline (design D49). This happens when the
leader is lost before the other node received its timeline, for example after
a switchover whose old leader never reached the new one. Patroni does not
promote the node that is behind, because every write the lost leader
acknowledged on its timeline would be lost. Patroni's `check_timeline` setting
keeps the node out of the leader race, and the node's `pre_promote` hook
refuses a promotion while the timeline reservation in etcd names another node
and is above this node's timeline.

Symptoms:

- `status` shows `Promotion WITHHELD (see warnings)`, and the warning
  `auto.lock` says `no member holds the leader lock, and the timeline
  reservation <n> (<node>'s promotion reserved it) is above the timeline of
  <replica> (on timeline <m>)`, followed by what to do.
- The Postgres container log of the node that is behind says `My timeline <m>
  is behind last known cluster timeline <n>`. Or, every `ttl` seconds, it says
  `promotion refused: the reservation of timeline <n> is above this node's
  timeline <m>`, followed by Patroni's `Releasing the leader key voluntarily
  because the pre-promote script failed`.

No node serves until you act or the node named in the reservation runs again.
When the named node runs again as a replica and Patroni defers to the node
that is behind, the named node's agent asks Patroni for a failover to it once
no node has held the lock for `ttl` + 2 x `loop_wait`, 50 seconds by default
(design D53).

### Before you start

Run the commands in `deploy/compose/auto`.

1. Find out whether the node named in the reservation can run again. If it
   can, starting it loses nothing.
2. Decide which data you keep. `synha promote --yes` on the node that is
   behind keeps that node's database and loses every write the named node
   accepted on its timeline. Use it only when the named node is lost for
   good.

### Steps

1. If the named node can run, start its Postgres container. On that node,
   run:

   ```sh
   compose up -d postgres
   ```

   Its Patroni takes the lock and leads again, and the node that was behind
   follows it. If that node does not stream after a few minutes, run
   `../synha rejoin` on it. Run `synha rejoin` only once a node leads: with no
   leader, it has nothing to copy from.
2. If the named node runs as a replica and still no node takes the lock,
   `status` says `<node> runs on that timeline but does not take the lock`.
   Patroni defers to the node that is behind, because its WAL position is
   ahead on its older timeline. Wait about a minute: the named node's agent
   asks Patroni for a failover to it. On the named node, `../synha status`
   shows a `Standoff` line with when it asks, or asked, and Patroni's answer.
   The line says `NOT NOW` and why when the agent does not ask, for example
   while the other node is not listed in Patroni's view. To end the standoff
   at once, run `../synha promote --yes` on the named node. Its own reservation
   does not refuse it, and nothing acknowledged is lost: the node that was
   behind loses only what it wrote after the newer timeline forked off, which
   the failover to the named node already gave up.
3. If the named node is lost and you accept losing its writes, on the node
   that is behind, run:

   ```sh
   ../synha promote --yes
   ```

   The prompt says that the timeline reservation is above this node's
   timeline and that those writes are lost. After you confirm, the command
   records your acceptance in the node's record in etcd and asks Patroni for
   the failover. The hook lets this one promotion through and logs that
   `synha promote --yes` accepted promoting over the reservation. The acceptance ends with the
   promotion, or after 10 minutes: another promotion over a newer
   reservation needs the command again.

### Verify

1. Run `../synha status` on the new leader. Expect it to lead with Synapse
   running, and no `Promotion` line.
2. Run `../synha auto check --patroni` on a data node. Expect the row
   `check_timeline` as OK and the row `timelines` without FAIL.
3. When the other node runs again, expect it to stream from the leader. After
   step 3, Patroni rewinds it onto the leader's timeline, which discards its
   writes from the newer timeline.

### What can go wrong

- **`synha promote --yes` reports `Patroni has not promoted <node>`.** After a
  refusal, Patroni keeps the node out of the race for `ttl` seconds. Run
  `../synha status`, and look for the hook's refusal in the node's Postgres
  container log with `compose logs postgres`. Then run the command again.
- **The named node runs but does not lead, and its `Standoff` line says `NOT
  NOW`.** The agent acts only when it can show that its node holds everything
  on the reserved timeline and that the other node cannot have served since.
  Read the reason on the line. With three or more data nodes, the agent does
  not act. If you know the reason does not apply, run `../synha promote --yes`
  on the named node.
- **The reservation names a node that never ran on that timeline.** A
  promotion that was cancelled after its hook reserved the number (the node
  lost the lock, or crashed) leaves the reservation naming it. If that node is
  then lost, the other node is refused although it lacks nothing. In that
  case, `synha promote --yes` on it loses nothing.
- **The hook cannot read this node's timeline.** It refuses with `this node's
  timeline could not be read from its running Postgres`. The hook connects to
  its own Postgres over TCP to localhost with the replication user. Check
  that Postgres runs and that `pg_hba.conf` allows that connection. `synha
  promote --yes` lets the promotion through anyway.
- **`auto check` warns on the row `check_timeline`.** The cluster was created
  before this release, or someone changed the setting. The leader's agent
  writes `true` back within 5 minutes. To set it at once, run the command
  that the row names.

## A rejoin does not complete

### When to use it

Use this when `synha rejoin` ran on a data node and the node still does not
stream from the leader an hour after Patroni accepted the reinitialization.
After the acceptance, Patroni stops the node's Postgres, deletes its database
and copies the leader's with `pg_basebackup`. A copy fails when this node's
data volume runs out of space, when the leader refuses the connection
(`pg_hba.conf`, or all `max_wal_senders` in use), or when the link between the
nodes fails. Patroni then deletes the partial copy and tries again by itself,
on every cycle. A large database over a slow link can also take longer than
an hour: at 10 MB/s, an hour copies about 36 GB.

Symptoms:

- On the node, `status` exits with 1 and says that `Patroni accepted its
  reinitialization at <time>, <duration> ago, but this node does not stream
  from the leader yet`, with the state Patroni reports, for example `"creating
  replica"`.
- `status` shows the row `Rejoin` with `STALLED (see problems)`.
- The node's agent log says the same once, at level ERROR.
- The Postgres log (`compose logs postgres`) shows `Error when fetching
  backup: pg_basebackup exited with code=<n>` or `failed to bootstrap from
  leader '<leader>'`, then `trying to bootstrap from leader '<leader>'` again.

The agent does not end the rejoin by itself, because the copy may still be
running. Until the node streams:

- The node is not a replica the cluster can fail over to. If the leader is
  lost now, no node takes over by itself.
- The node's timeline collision check is off. Its old database is deleted,
  and the copy, on the leader's timeline, looks like a collision until it
  streams.
- On a node held for a timeline collision, the hold stands: its `pre_promote`
  hook refuses a promotion. The Postgres container runs so that Patroni can
  copy.

### Steps

Run the commands on the node in `deploy/compose/auto`.

1. Read the Postgres log:

   ```sh
   compose logs --tail 200 postgres
   ```

   If the log shows `pg_basebackup` writing without errors, the copy is still
   running. Leave it, and check `../synha status` again later.
2. If `pg_basebackup` fails, fix the cause the error names:
   - `No space left on device`: free space on this node's data volume. [A
     replica cannot catch up](#a-replica-cannot-catch-up) shows how to find
     the volume's path and check its free space.
   - `no pg_hba.conf entry`, a password failure, or `number of requested
     standby connections exceeds max_wal_senders`: the leader refuses the
     copy's connection. Read the leader's Postgres log at the same time
     (`compose logs postgres` on the leader) and fix the reason it gives.
   - A connection timeout or reset: check the link between the nodes.

   Patroni tries again on its next cycle. You do not need to run anything.
3. If the copy still does not start, run the rejoin again. It starts a fresh
   copy:

   ```sh
   ../synha rejoin
   ```

### Verify

1. On the node, run `../synha status`. Expect no problem, no `Rejoin` row,
   and the replica as `streaming`.
2. On a node that was held for a timeline collision, expect no hold: `auto
   check` on any node shows the row `timelines` without FAIL.

## etcd is out of space

### When to use it

Use this when etcd's database reached its quota. Symptoms: `auto check` FAILs
with `etcd alarms ... NOSPACE`, or warns or FAILs on the database size.

While the NOSPACE alarm is active, etcd accepts no writes. That means no
failover can happen and no epoch can be claimed. The leader keeps serving:
Patroni keeps its lock through lease keepalives, which etcd still accepts,
and the agent only reads. But if the leader fails now, nothing takes over.
Fix it quickly. `synha status` exits with 1 on every node and names the
alarm.

etcd compacts its history by itself every hour (`ETCD_AUTO_COMPACTION_MODE`
is `periodic`, retention 1 hour) and has a quota of 2 GiB. A healthy cluster
never fills it. If it fills, something writes too much, or compaction did not
reduce the file because the file is not defragmented.

### Before you start

1. Run `../synha auto check` on a node. Note which members report a large
   database and whether the alarm is set.
2. Run the etcdctl commands below inside each etcd container, with `compose
   exec -T etcd`. Run them on a data node in `deploy/compose/auto`, and on the
   witness in `deploy/compose/auto/witness`. These flags are the same for every
   command, so put them in a shell variable on the node:

   ```sh
   E="--cacert=/etc/synha-etcd/ca.crt --cert=/etc/synha-etcd/node.crt --key=/etc/synha-etcd/node.key --endpoints=https://127.0.0.1:2379"
   ```

   The certificate covers `127.0.0.1` and `localhost`, so these endpoints work
   inside the container.

### Steps

1. On a data node, show each member's size and revision:

   ```sh
   compose exec -T etcd etcdctl $E endpoint status -w table
   ```

   Note the highest value in the `RAFT INDEX`
   and, in JSON output (`-w json`), the `revision`. You need the current
   revision for the next step.
2. Compact once, up to the current revision:

   ```sh
   compose exec -T etcd etcdctl $E compact <current revision>
   ```

3. Defragment one member at a time. Defragmentation blocks that member for a
   moment. Run it on a node, wait for it to finish, then run it on the next:

   ```sh
   compose exec -T etcd etcdctl $E defrag
   ```

   Do the witness first, then the standby, then the leader's node.
4. Clear the alarm. Run it once, on any member:

   ```sh
   compose exec -T etcd etcdctl $E alarm disarm
   ```

5. On every node, run `../synha auto check`.

### Verify

1. `auto check` shows no alarm and a small database size on every member.
2. `compose exec -T etcd etcdctl $E alarm list` prints nothing.
3. `../synha status` shows the leader with Synapse running.

### What can go wrong

- **The alarm returns.** Something writes too much, or the quota is too small
  for your history. Find the key prefix that grows (`compose exec -T etcd
  etcdctl $E get / --prefix --keys-only`) and look at the agent and Patroni logs.
- **No failover happened during the outage.** That is expected. With NOSPACE
  nothing could be written. Check `../synha status` for the lock holder after
  you disarm.
- **`synha switchover` fails during the alarm.** It stops Synapse, cannot
  release the leader record, and starts Synapse on the same node again, about
  a second later. Do not switch over before you disarm.
- **Defragmentation of the leader's member stalls Patroni.** A short block is
  normal. Do the leader's node last, and one member at a time.
- **`compact` says the revision was already compacted.** Read the current
  revision again with `compose exec -T etcd etcdctl $E endpoint status -w
  json` and use that.

## Disk full on the leader

### When to use it

Use this when a data node's Postgres data volume is full or almost full
(design D37). Symptoms:

- `status` exits with 1 and says `the Postgres data volume is full: a test
  write of one block failed (... No space left on device)`, or `... is
  almost full: ... free`. Its `Data volume` line shows the free space, and
  on a primary the `Postgres` line says `WRITES FAIL`.
- `auto check` FAILs the `postgres disk` row.
- The homeserver refuses messages; Synapse logs database errors, and the
  Postgres log (`compose logs postgres`) says `could not extend file ...: No
  space left on device`.
- In automatic mode, about 30 seconds after the leader's volume filled, its
  agent logs `handing leadership to the other data node: the Postgres data
  volume is full`, stops Synapse, waits (up to 30 seconds) until the other
  node has flushed and replayed everything this node wrote, then logs
  `KILLING POSTGRES: the data volume is full` and keeps its Postgres
  container stopped. The other node leads. The full node's `status` says
  `the Postgres container was killed at ... and is kept stopped until <the
  other node> holds the leader lock`; once it does, the container starts
  again as a replica. From then on its `status` says `this node gave up
  leadership at ... to <the other node> because its Postgres data volume
  was full`, until a test write works there again. With less than one
  block (8 KiB) free the volume reads `full`, also when the test write
  could not be run because Postgres has not put a database in the
  directory yet. If the leader did not hand over, the warning
  `auto.disk_handover` says why: the other node is not a streaming replica,
  does not answer, its own volume is full too, or it did not catch up in
  time.
- If Postgres crashed instead (its log says `PANIC: could not write to file
  "pg_wal/xlogtemp...` or `... "pg_logical/replorigin_checkpoint.tmp"`),
  Patroni failed over by itself.

A full volume PANICs Postgres at its next checkpoint: every checkpoint
creates a new small file. Checkpoints come at least every
`checkpoint_timeout` (5 minutes), so a primary on a full volume does not
stay up for long even if nothing else needs space.

A warning `postgres.disk_low` (below 10 % free) is the time to act, before
any of this.

### Before you start

Run the commands on the node with the full volume, in `deploy/compose/auto`.

1. Run `../synha status` on both data nodes. Note which node leads, and
   whether the other node's volume has room.
2. Find the volume's path and what fills it:

   ```sh
   engine volume inspect --format '{{.Mountpoint}}' synha_postgres-data
   df -h <mountpoint>
   du -sh <mountpoint>/pg_wal <mountpoint>/base <mountpoint>/log 2>/dev/null
   ```

   A large `pg_wal` usually means a replication slot holds WAL for a standby
   that is gone: `../synha auto check` lists the slots. Never delete files in
   `pg_wal` or `base` by hand.
3. Check the host's other volumes: etcd, the agent's state and Synapse's
   media usually share the file system, and fail too when it is full.

### Steps

1. Free space or grow the volume. Remove what does not belong to Postgres
   (old dumps, logs), drop a slot that holds WAL for a standby that is gone,
   or move the volume to a larger disk.
2. Do not run `../synha switchover` while the leader's volume is full: a
   switchover shuts the leader down with a checkpoint, which PANICs on a
   full volume. With PostgreSQL 17 the shutdown that follows can hang for
   good (Patroni then shows the node `stopping` and keeps the lock); in
   automatic mode the agent kills the container after a minute of that. In
   automatic mode the agent hands over by itself (above); in manual mode,
   free space first, then switch over if you still want to.
3. Wait a minute. The agent looks at the volume every 10 seconds. A node
   that handed over or failed over starts its Postgres as a replica again
   once there is room.
4. If that node stays a replica that does not stream, run `../synha rejoin`
   on it ([A replica cannot catch up](#a-replica-cannot-catch-up)).

### Verify

- `../synha status` exits with 0 on both data nodes, and the `Data volume`
  line shows free space without a failed write.
- `../synha auto check` shows `postgres disk` as ok.

### What can go wrong

- **The other node's volume is full too.** Nothing hands over. Free space on
  the leader first: it serves again as soon as its writes work.
- **The leader did not hand over within a minute.** Read the warning
  `auto.disk_handover`. After one handover attempt, the next comes after 30
  minutes. Free space meanwhile; see step 2 before you switch over by hand.
- **The other node did not take the lock after the kill.** The agent starts
  the killed container again 90 seconds after the kill, so that the cluster
  is not left without a database, and logs it as an error; the node may
  lead again on its full volume. Find out on the other node why its Patroni
  did not take the lock (`../synha status`, `compose logs postgres`).
- **Patroni shows the node `stopping` for minutes.** That is the shutdown
  hang of step 2. The agent kills the container after 60 seconds while the
  volume is full and holds it as after a handover.
- **etcd on the full node stopped.** The other two members keep the quorum.
  It starts again with `compose up -d etcd` once there is room.

## Back up and restore the CA key

### When to use it

Use the backup part once after `auto init`, and again after every
`allow-enroll`, `renew` or other change to the files below. Use the restore
part when the issuing node is lost.

The first data node, the one that ran `auto init`, is the issuing node. Only it
holds `config/auto/ca.key`. Only the issuing node can enroll members and renew
certificates.

### Before you start

Run the commands on the issuing node and on the surviving data node in
`deploy/compose/auto`.

Decide where the copy lives. It must be off the issuing node, and it must be
encrypted. Anyone who has `ca.key` can issue a certificate that every member
trusts.

### Steps: back up

1. On the issuing node, copy these files off the node:
   - `config/auto/ca.key`
   - `config/auto/ca.crt`
   - `config/auto/secrets.yaml`
   - `config/auto/enrolment.yaml`
   - `config/auto/etcd-state.yaml`, which holds the etcd cluster token
   - `config/config.yaml`
2. Encrypt the copy before it leaves the machine. For example:

   ```sh
   tar -C config -cf - auto/ca.key auto/ca.crt auto/secrets.yaml auto/enrolment.yaml auto/etcd-state.yaml config.yaml \
     | age -p > synha-ca-backup.tar.age
   ```

   Use the tool and the key management you already trust. Keep the passphrase
   or key apart from the backup.

### Steps: restore onto the surviving data node

1. Decrypt the backup on a trusted machine and copy `ca.key` and `ca.crt` to
   the surviving data node's `config/auto/`.
2. On that node, set the mode:

   ```sh
   chmod 0600 config/auto/ca.key
   ```

3. Copy `enrolment.yaml` too, mode 0600, so that the node knows past
   enrolments and open tokens. It is optional: without it, mint tokens with
   `allow-enroll`.
4. On that node, check that it works as the issuing node:

   ```sh
   ../synha auto check
   ../synha auto allow-enroll <another node ID>
   ```

   The second command prints a join command. You do not have to use it. If it
   refuses with a message that `ca.key` does not exist, the file is in the
   wrong place.

The node is the issuing node now. It can run `allow-enroll` and `renew`.

### Verify

1. `ls -l config/auto/ca.key` shows mode `-rw-------`.
2. `../synha auto check` shows the CA certificate and no FAIL for the
   certificates.

### What can go wrong

- **You lost `ca.key` and have no backup.** Existing certificates keep working
  until they expire. New members cannot be enrolled, so you cannot replace a
  node. The only way out is [Start over](#start-over). Make the backup now.
- **The backup is not encrypted.** Treat the key as leaked. There is no
  revocation list. The only fix is Start over, with a new CA.
- **The restored `ca.crt` differs from the cluster's.** The pin printed by
  `auto init` is the pin of the original CA. Members check it. Restore the
  same file.

## Restore after losing etcd entirely

### When to use it

Use this when all of etcd's data is gone, or etcd lost its quorum for good.
For example, all three volumes were removed, or two machines were lost
together with their disks.

What happens meanwhile: Postgres data on the data nodes is intact. Patroni
demotes a primary that loses etcd. After a while both data nodes run read-only,
and the serving lease stops Synapse. The start guard in the Patroni image makes
a Patroni that starts wait while etcd holds no cluster and no node is
designated. A Patroni that is still running does not wait: when etcd comes
back empty, the running Patroni processes race, and the winner creates a new cluster
from its own data, whichever node that is. So this runbook stops Patroni on
both data nodes before etcd comes back. After it, one node is designated and
its Patroni creates the cluster again from its data.

If only one etcd member lost its data and the other two run, use
[An etcd member lost its data](#an-etcd-member-lost-its-data).

This runbook sets etcd up empty. Do not restore etcd from a snapshot
instead. If you ever restore a snapshot anyway, run `etcdutl snapshot
restore` with `--bump-revision` set above the number of writes since the
snapshot (for example `--bump-revision 1000000`) and with `--mark-compacted`.
Without it, etcd reuses revisions. The agents' writes of their leader record
compare its value as well as its revision, so a write that an agent sent
before the restore lands after it only on the record it was decided on (a
claim made while no record existed lands on any empty store). A restore that
reuses revisions can still undo writes that were acknowledged, and the agents
see that only in part. They hold a store whose leader record went back, to an
older epoch or an older revision, as lost. Run `../synha auto accept-store` on
both data nodes before Postgres starts, as in step 4.

Warning: writes that reached only the other data node are lost. You pick the
node with the newest data. The other node then rewinds or copies from it.

### Before you start

Run the commands on a data node in `deploy/compose/auto`, and on the witness in
`deploy/compose/auto/witness` with `../../synha`.

Nothing here may start etcd. If an etcd container is restarting by itself
with an empty volume right now, do step 1 of the steps at once, then come
back.

1. Confirm that etcd is really gone. On each node, run `../synha auto check`.
   Quorum is lost, or the cluster ID differs.
2. Stop all use of the data nodes by anything but this runbook. Stop the boot
   helper on both data nodes if you use it, since it would start stopped
   containers again:

   ```sh
   compose --profile boot-helper stop boot-helper
   ```

3. Once step 1 has stopped Postgres, take a copy of both data nodes' Postgres
   volumes if you have the space.
   This runbook does not delete them, but it is the last chance for a
   backup that does not depend on it.
4. Check that `config/auto/` is intact on all three nodes, including the
   certificates.

### Steps

1. First, before anything else and even if etcd is still down, stop the
   Patroni container on both data nodes. A Patroni that is running when etcd
   comes back empty does not wait in the start guard: it takes the lock and
   makes a new cluster from its own data, whichever node that is.

   ```sh
   compose stop postgres
   ```

   Then, on all three nodes, stop and remove etcd and its data. The volume is
   `synha_etcd-data` on the data nodes and `synha-witness_etcd-data` on the
   witness. Put `CONTAINER_PREFIX` in front of the container name if you set
   it:

   ```sh
   compose stop etcd
   engine rm -f synha-etcd
   engine volume rm synha_etcd-data
   ```

   On the witness, remove `synha-witness_etcd-data` instead.
2. On all three nodes, reset etcd to a new cluster. All three must do it:

   ```sh
   ../synha auto member reset --yes
   ```

   On the witness, run `../../synha auto member reset --yes`. The command keeps
   the cluster token and renders `etcd.env` for a new etcd cluster. It refuses
   while this node's own etcd answers and while this node's Patroni container
   runs, so run it after step 1.
3. On all three nodes, start etcd:

   ```sh
   compose up -d --force-recreate etcd
   ```

4. On every node, run `../synha auto check` until the quorum line says `3 of 3
   members` and nothing FAILs. Then acknowledge the new etcd on BOTH data
   nodes, before Postgres starts:

   ```sh
   ../synha auto accept-store
   ```

   Each data node's agent remembers the etcd cluster it confirmed. It holds a
   new one as lost, and keeps Synapse and the Postgres container stopped
   there, until you acknowledge it: an etcd that comes back empty by accident
   must not start a cluster. The command reads the cluster ID etcd reports
   now and takes the epoch floor from the other data node's agent (or
   `--epoch-floor`), so that epochs never go backwards. It refuses while the
   new etcd already holds a Patroni cluster: then a Patroni ran when it came
   up, see "What can go wrong". It does not start Postgres.
5. On both data nodes, start the Patroni container again. Its guard runs
   first:

   ```sh
   compose start postgres
   compose logs --tail 20 postgres
   ```

   Each guard logs a line like:

   ```text
   synha-guard: this data directory: system identifier 7412345678901234567, state in archive recovery, latest checkpoint 0/5000028, timeline 4, minimum recovery end 0/52F1C50, WAL timeline 4 (from timeline 3 at 0/40000A0), last WAL record 0/52F1C28
   ```

   It then logs why it waits. Write down both lines. The first part is what
   `pg_controldata` shows. The part from `WAL timeline` on is how far the
   node's WAL goes: the guard reads the WAL with `pg_waldump`, from the latest
   checkpoint to the last valid record, on the newest timeline the node has
   WAL of. With much WAL since the latest checkpoint this takes a while. If
   the guard cannot read the WAL, the line ends with `WAL unreadable:` and
   the reason.
6. Choose the node with newer data. Use the system identifier, the state,
   and the part from `WAL timeline` on:
   - The two system identifiers must be the same. If they differ, the nodes
     hold unrelated databases. Stop and decide which one is the cluster.
   - The higher `WAL timeline` wins: a failover raises the timeline on the
     node that took over. If the other node's `last WAL record` is at or
     after the point where the winner's timeline branched off its own (`from
     timeline 3 at 0/40000A0` when the other node is on timeline 3), the
     other node wrote WAL that the winner does not have. That is lost, as in
     any failover: Patroni rewinds the other node.
   - On the same `WAL timeline`, the later `last WAL record` wins. Compare a
     location `X/Y` as hexadecimal numbers, first `X`, then `Y`. If both are
     the same, both nodes hold the same WAL: take the one whose state is not
     `in recovery` (see below), or either.
   - On the same `WAL timeline`, the states must agree with that, or stop. A
     state of `in production`, `shut down`, `shutting down` or `in crash
     recovery` means the node was the primary when it stopped; `shut down in
     recovery` and `in archive recovery` mean a standby, or a primary that
     Patroni demoted. A standby only replays what the primary wrote, so stop
     if the node that was the primary is behind the other, or if both were
     primaries. Stop too if both lines say `from timeline` with different
     values: the nodes followed different histories.

   Do not choose by `timeline`, `latest checkpoint` or `minimum recovery end`,
   nor by `synha status`. They come from `pg_control` and the agents' state,
   which lag behind the WAL. After a promotion, until the first checkpoint on
   the new timeline (Patroni asks for one soon after), `timeline` still shows
   the old one. After Patroni demotes a primary, its `latest checkpoint` can
   be as old as the standby's although it has more WAL.

   If a line says `WAL unreadable`, or the rules say stop, do not designate a
   node. Keep both data directories as they are and find out why before you
   go on: designating the wrong node loses the newer data when Patroni
   rewinds the other one.
7. On the chosen node, designate it. Use its system identifier from the log:

   ```sh
   ../synha auto bootstrap restore --sysid <its system identifier>
   ```

   The command asks for confirmation. It refuses while etcd holds a cluster,
   while etcd holds synha's leader record, and while the other data node
   reports a writable Postgres. It also refuses when the other data node's
   agent cannot be asked. Use `--other-node-down` only when that node is down
   for certain.
8. Watch the chosen node:

   ```sh
   compose logs -f postgres
   ```

   Its guard starts Patroni. Patroni takes the lock. Then the other node's
   guard sees the cluster in etcd and starts its Patroni, which rewinds or
   follows. The leader's agent starts Synapse.
   The other node's guard waits until the chosen node holds the leader lock,
   not only until the cluster exists, and logs that it waits. If the chosen
   node never takes the lock, its designation expires and the other node
   starts as usual; or run step 7 on the other node to designate it instead.
9. On one data node remove the designation, then look at the result on both.
   You do not need `finish-migration`.

   ```sh
   ../synha auto bootstrap clear
   ../synha status
   ```

   Start the boot helper again on both data nodes if you use it:

   ```sh
   compose --profile boot-helper up -d boot-helper
   ```

### Verify

1. `../synha status` on both data nodes: three etcd members with quorum, one
   leader with Synapse running, the other node a streaming standby.
2. `../synha auto check --patroni` on both data nodes: no FAIL.
3. A client works through the proxy.

### What can go wrong

- **`restore` refuses because the agent holds the store as lost.** Run
  `../synha auto accept-store` on both data nodes first (step 4).
- **An agent holds the store as lost, and the cluster ID did not change.**
  Its reason says that the leader record is at an older epoch or revision
  than the agent read before: etcd was restored from a snapshot, or lost
  writes it had acknowledged. Check how that happened before you acknowledge
  the store with `../synha auto accept-store` on both data nodes.
- **`restore` refuses because etcd holds a cluster.** A Patroni registered
  itself already. Run `../synha auto bootstrap show` and `../synha status`.
  The cluster may be fine. Check before you do anything else.
- **`restore` refuses because the other node is writable.** That node's
  Postgres still accepts writes. Stop it (`compose stop postgres`) and decide
  again which node has the newer data.
- **The designation expired.** It lasts one hour. Run the command again with
  `--for`.
- **The guard says the system identifiers differ.** The data directory is of
  another database. It will not start.
- **Writes are missing after the restore.** They reached only the other node.
  They are lost by design. The other node rewinds, so its extra changes are
  discarded.
- **etcd came back empty while a Patroni still ran.** A running Patroni does
  not wait in the guard: it races for the lock and makes a new cluster from
  its own data within seconds, a lagging replica included. That is why step 1
  stops Patroni on both data nodes before anything else. If it happened
  anyway (`../synha auto bootstrap show` shows a cluster nobody designated,
  and `../synha status` a leader), check whether that leader is the node with
  the newest data (step 6). If it is not, stop Patroni on both data nodes
  again (`compose stop postgres`), repeat from step 1, and designate the right
  node; the other node's writes since the race are discarded when it rejoins.

## A node frozen longer than the lock

### When to use it

Use this when a data node stood still as a whole for longer than the lock's
ttl (30s): the VM was paused or migrated, the host was suspended, or the
machine was starved. Its agent did not run, so it could not stop its own
database in time, and the other node took over. When it runs again, its
agent keeps its Postgres stopped until the other node leads, so that it
cannot lead with a database that lacks what the other node accepted (design
D36). Usually this ends by itself within seconds.

Symptoms:

- On the node that stood still, `status` exits with 1 and says `this node's
  leader lock ended at ... while the node was gone`. When another node served
  in the meantime it adds `since then <node> has served at epoch <N>`.
- Its agent's log (`compose logs synha`) says `THIS NODE'S LEADER LOCK
  LAPSED WHILE IT WAS GONE` (or, when the agent itself restarted after the
  lock ended, `THIS NODE'S LEADER LOCK ENDED BEFORE THIS AGENT STARTED`),
  and, if its Patroni had taken the lock again, `DELETED PATRONI'S LEADER
  KEY`.
- `../synha auto check` FAILs the row `lock lapse`.
- The Postgres container on that node is stopped, so Patroni there does not
  answer; status says that this is why. Once another node holds the lock,
  the container runs again and Patroni rewinds it.
- While the lapse lasts, status ends the message with `Not resolved yet:`
  and the condition the agent waits for, such as `this node's walreceiver
  does not stream`. The agent logs `the lapse waits (D36):` each time that
  condition changes.

### Before you start

Run the commands in `deploy/compose/auto`.

1. On the other data node, run `../synha status`. If it leads, holds the lock
   and Synapse runs, do nothing: the stopped node starts its Postgres as soon
   as it sees that, Patroni rewinds it and makes it a replica, and the
   warning goes away. Check again after a minute.
2. If no node holds the lock, find out why the other node cannot take it.
   Bring it back if you can: the stopped node then rejoins as above.

### Steps

Only if the other data node cannot come back (its disk or machine is lost):

1. On the stopped node, run `../synha promote`. It asks for confirmation and
   names the node and epoch whose writes are lost. Everything that node's
   Synapse accepted after the takeover is lost.
2. Confirm, or run `../synha promote --yes`. The agent ends the hold and
   starts Postgres. Patroni takes the lock if no other member can.
3. If the node stays a replica, run `../synha promote --yes` again.
4. Replace the lost node ([Replace a dead data node](#replace-a-dead-data-node)).

### Verify

- `../synha status` exits with 0 on the leader, and no longer mentions the
  lapse.
- After a rejoin, `status` on the formerly stopped node shows it as a
  streaming replica on the leader's timeline.

### What can go wrong

- **The agent restarts while it holds Postgres stopped.** The hold is in the
  state file and continues.
- **The node rejoins but does not stream.** Follow [A replica cannot catch
  up](#a-replica-cannot-catch-up).
- **The node streams, but the lapse stays.** If status says `Not resolved
  yet: this node's walreceiver is connected to <A>, not to <B>, where
  Patroni's cluster view lists the lock holder <node>`, the replica follows
  an address other than the one Patroni lists for the leader. The agent
  ends the lapse only when the two match (ignoring case and IPv6 brackets),
  because the stream proves that the database follows the leader's history
  only when it comes from the leader. Check `postgresql.connect_address` in
  the leader's Patroni configuration and the host and port in the replica's
  `primary_conninfo` (`compose exec -T postgres psql -U synapse -d postgres
  -Atc "SHOW primary_conninfo"`; the output contains the replication
  password, so do not share it). Once Patroni has written the listed
  address, the replica reconnects and the lapse ends.
- **`auto.fence_postgres: false`.** The agent then does not watch the lock,
  and this protection is off too. Status warns (`auto.fence_off`) and `auto
  check` warns on the row `lock lapse`.
- **The node rebooted, or its state file was lost.** The agent then knows
  nothing of the lapse and starts like a node without history; Patroni's own
  rules decide.

## The container engine does not answer

### When to use it

Use this when the agent cannot reach the container engine: Docker's or
Podman's API accepts requests but does not answer them (seen on a host whose
disk stalled for minutes), or the socket is gone. The agent then cannot start,
stop or kill a container.

Symptoms:

- `../synha status` shows the warning `engine.unresponsive`: `the container
  engine does not answer: <call> has waited 5s or longer (since <time> UTC)`,
  or `<call> failed at <time>: <error>` when a call ended without an answer.
- On the leader, when its serving lease ended meanwhile, the warning
  `auto.lease` says that Synapse must not run, but that whether it runs or is
  stopped is not known. When the fence would kill Postgres (this node lost
  the leader lock, or its lock is about to end, and its Postgres may still
  accept writes), `auto.fence` says why and that whether it is down is not
  known. When Patroni reports the database a primary, it says that the
  Postgres container was to be killed. When neither Patroni nor the database
  answers (both need a look into a container that the engine does not
  give), it says that the container is due to be killed unless a look finds
  Postgres unable to accept writes once the engine answers: the database may
  be a primary or a replica. When Patroni reports a running replica, it says
  nothing.
- `podman info` or `docker info` hangs or fails on the host.

What still works without the engine (design D39): the agent's `/leader`
endpoint answers 503 from the moment Synapse may not serve, and Synapse's
lease watcher (the start gate, the Synapse container's main process) stops
Synapse when its lease ends, with SIGTERM and, `synapse.stop_timeout` later,
SIGKILL, 2s before the lease runs out. The container then exits with status
78 and its log says `synha-start: the serving lease ended` (or `synha withdrew
the serving lease`, when the agent's own checks still ran and ended it).
Patroni demotes a primary that loses its lock by itself.

### Before you start

Run the commands on the affected node in `deploy/compose/auto`.

1. Find out whether the engine answers: `timeout 10 podman info` (or
   `timeout 10 docker info`). For rootless Podman, as the user that runs the
   stack.
2. Look at the host: `uptime`, free disk space, and the kernel log
   (`journalctl -k --since -30min`) for a disk or file system that hangs.

### Steps

1. Fix the cause on the host first: free the disk, or wait for the storage to
   recover. Do not reboot the host while it is the leader unless the other
   node serves (`../synha status` there): a reboot is a failover. To reboot
   or stop the node that serves on purpose, run `synha switchover` first so
   the other node takes over cleanly. A reboot without it works, but it is an
   unplanned failover (about 80 s of unavailability observed, and a rewind of
   the rebooted node, so the last moments of writes before shutdown can be
   lost).
2. If the engine still does not answer, restart it: `systemctl --user restart
   podman.socket` for rootless Podman, `sudo systemctl restart podman.socket`
   for rootful Podman, or `sudo systemctl restart docker` for Docker. Restarting
   Docker's daemon stops every container unless `live-restore` is on; Podman's
   socket restart leaves the containers running.
3. Wait a minute and run `../synha status`. The agent retries every call; the
   warnings go once the engine answers again.

Never run `synha promote --confirm-old-leader-down` or the like on the other
node because this one looks stuck: the agent there takes over by itself once
the lock moves, and only after this node's Synapse lease has ended.

### Verify

- `../synha status` no longer shows `engine.unresponsive` or `auto.lease`,
  and `auto.fence` no longer says `is not known`. If the fence killed
  Postgres once the engine answered, `auto.fence` says `the Postgres
  container was killed at ...`: that is the record of the kill, and it stays.
- On the node that led before: if its Synapse was stopped by the lease watcher,
  `compose ps synapse` shows it exited (status 78), and the other node leads.
  It stays a standby; nothing needs doing.

### What can go wrong

- **Patroni is stuck as well** (its REST API does not answer and it does not
  demote). The agent's fence kills the Postgres container through the engine,
  which does not answer, so the old primary keeps accepting writes from
  anything still connected to it after the other node promotes. Synapse is not
  connected any more: its lease watcher stopped it. Restore the engine (above)
  and the fence acts at once. A kernel watchdog (`auto.patroni.watchdog` with
  `/dev/watchdog` or `softdog` in the Postgres container) covers this without
  the engine: the kernel resets the node when Patroni stops feeding it.
- **The engine comes back and the stopped Synapse container starts again.** It
  cannot: its start gate refuses a start without a valid start token and lease.

## Renew certificates

### When to use it

Use this before certificates expire. `auto check` and `status` warn 90 days
before expiry and FAIL within 30 days. From 30 days, the serving node's agent
also keeps etcd's leadership off that node's etcd member (design D43). Every
leaf certificate expires with the CA, 10 years after `auto init`.

### Before you start

Run the commands on a data node in `deploy/compose/auto`, and on the witness in
`deploy/compose/auto/witness` with `../../synha`. Step 4 applies to the data
nodes only.

1. On every node, run `../synha auto check`. Note the certificate rows.
2. Find the issuing node (the one with `config/auto/ca.key`). If it is gone,
   restore the CA first; see
   [Back up and restore the CA key](#back-up-and-restore-the-ca-key).

### Steps

1. On the issuing node, issue its own certificate again from the same CA. The
   new certificate keeps the names of the old one. Add a name with `--host`:

   ```sh
   ../synha auto renew
   ```

2. For every other member, on the issuing node, mint a join token:

   ```sh
   ../synha auto allow-enroll <node>
   ```

   On that member, run the printed command: `../synha auto join ...` on the
   other data node, `../../synha witness init ...` on the witness. It
   reinstalls the material. When you enroll a data node again, it also sets up
   file sync again. That is harmless.
3. On every node, restart the agent so it uses the new certificate:

   ```sh
   compose restart synha
   ```

   etcd needs no restart. The `etcd/` directory is mounted, so etcd reads the
   new certificate for new connections by itself.
4. Patroni reads its copy of the certificate when its container starts. Restart
   the standby's Patroni, switch over, then restart the other:

   ```sh
   compose restart postgres      # on the standby
   ../synha switchover           # on the leader
   compose restart postgres      # on the old leader, now the standby
   ```

   Wait for `../synha status` to show the standby as streaming between the
   steps.

### Verify

1. `../synha auto check` on every node: the certificate rows show the new
   expiry and no warning.
2. `../synha status` on a data node: three etcd members with quorum, a
   streaming standby.

### What can go wrong

- **The token is refused.** It works once, for its node, for the time you set.
  Mint a new one.
- **The settings differ at enrolment.** The member's `config.yaml` has another
  cluster-wide value. Enrolment refuses and lists the keys.
- **A certificate expired before the renewal.** That member keeps the
  connections it had but gets no new one. If its etcd member leads etcd,
  `status` on every node exits 1 with the problem `etcd's leader is <node>'s
  member, whose certificate expired at ...`, and Patroni's leader lock may
  lapse. The serving node's agent moves leadership off it when it can, for up
  to 7 days after the expiry. Renew the certificate as above; etcd takes the new file without a restart. If you
  cannot renew it now, stop that member's etcd (`compose stop etcd` on that
  node) so that the other two members elect a leader, and start it again after
  the renewal. Do not restart that etcd with the expired certificate: it then
  cannot rejoin.
- **An old certificate keeps working.** synha has no revocation list. A
  re-issued certificate does not revoke the old one. If a key leaked, you need
  [Start over](#start-over).
- **The CA itself is near its expiry.** The CA cannot be renewed in place. This
  is a known limit. Before it expires, [Start over](#start-over) is the
  documented path. Plan it in advance. The CA lasts 10 years.

## Rolling upgrade

### When to use it

Use this to move to a new synha version, a new Postgres minor version, a new
Patroni version or a new etcd version, without stopping the service for
longer than a switchover.

Do one part at a time. Do not upgrade a node while `auto check` has a FAIL.

### Before you start

Run the commands on a data node in `deploy/compose/auto`, and on the witness in
`deploy/compose/auto/witness` with `../../synha`. The witness has no Postgres.

podman-compose recreates a container only when the service's configuration
changes. A rebuilt `:latest` image does not change it. So every step below that
must pick up a new image uses `compose up -d --force-recreate <service>`.

1. On every node, run `../synha auto check`. Nothing may FAIL, and etcd must
   show `3 of 3 members`.
2. Take a backup of the leader's database that you can restore without synha.
3. Read the release notes of what you upgrade.

### Steps: the synha agent

Every node must run the same version. Upgrade the witness, then the standby,
then the leader, and switch over before the leader's agent:

1. Load or build the new agent image on the node.
2. On the leader only: run `../synha switchover`, so that the node is the
   standby when its agent restarts. Wait until `../synha status` shows it as a
   streaming standby.
3. Recreate only the agent:

   ```sh
   compose up -d --force-recreate synha
   ```

   Never run `compose pull && compose up -d` without service names: it would
   start Synapse.
4. Run `../synha auto check` on the node. It checks the versions on all
   nodes. Wait until the `synha versions` row shows the new version for this
   node. It warns until all three agents run the same version.

Why the switchover: while the agent is away, nothing renews the leader's
serving lease, and Synapse's lease watcher stops Synapse when the lease ends
(design D39). A new agent that comes back and claims again within the lease
keeps Synapse running (D32 rule 5): the restarted agent counts from the last
confirmation it saved, at most 5s old, so it has about 7s to 12s with the
defaults. In the end-to-end tests the recreate took about 1s and the new agent
renewed the lease with 11s to spare, so Synapse kept running. A recreate that
takes longer, for example while the new image is still being pulled or
loaded, stops Synapse, and the new agent starts it again after its claim: a
restart of Synapse, not a failover. Load the image first (step 1), and the
switchover avoids even that.

When you upgrade to the release that adds the lease watcher (D39), recreate
the Synapse container from this release's compose file as well, on each data
node while it is the standby, after its agent:

```sh
compose up --no-start --force-recreate synapse
```

Until then `status` warns that Synapse runs without its lease watcher, `auto
check` FAILs its `synapse start gate` row, and the agent does not start Synapse
in the old container: a node whose container was not recreated cannot take
over. So do both data nodes in one sitting: the standby, then `../synha
switchover`, then the old leader (now the standby).

When you upgrade to the release in which a clone asks the leader for an
immediate checkpoint (`basebackup` with `checkpoint: "fast"` in
`patroni/patroni.yml`; design D16), run `../synha auto render` on each data
node after its agent. It changes only `patroni.yml`; until then `auto check`
warns that the generated files differ. Patroni's container copies
`patroni.yml` when it starts, so the setting applies from that container's
next start: run `compose restart postgres` on the standby, and on the other
node once a switchover has made it the standby. Until then a clone onto that node (a new
replica, `../synha rejoin`) waits for the leader's next checkpoint before it
copies anything, as before: slower, not unsafe.

When you upgrade to the release in which a node takes file pushes only while
it is a standby (design D40), rebuild the sync sidecar's image on each data
node and recreate the sidecar after the node's agent:

```sh
engine build -t localhost/synha-sync-sshd:latest ../../images/sync-sshd
compose up -d --force-recreate sync-sshd
```

The new sidecar refuses every push until its node's agent has written the
marker that allows them (`/etc/synha-sshd/receive`), so recreate it after the
agent, not before. Until both run the new release, the leader's sync cycles to
that node fail, and the leader's `status` shows why: `refusing to write: this
node does not take pushes`. The old sidecar with the new agent syncs as before.

When you upgrade to the release in which automatic mode keeps 1 GB of WAL
(`wal_keep_size`; design D46), your cluster keeps the value it has. Patroni
reads `wal_keep_size` only from the configuration that it stores in etcd and
wrote when it created the cluster: Patroni's `128MB`, unless you set another
value. To use the new default:

1. On each data node, after its agent, run `../synha auto render`. Until then
   `auto check` warns that the generated files differ. The render changes only
   `bootstrap.dcs` in `patroni/patroni.yml`, which Patroni uses only when it
   creates a cluster, so the Patroni restart that it suggests can wait for the
   next one you do anyway.
2. Check that each data node has room for up to about 900 MB more in
   `pg_wal` (see
   [`auto.patroni.parameters`](configuration.md#autopatroniparameters)).
3. On either data node, run once:

   ```sh
   compose exec -T postgres patronictl -c /run/patroni/patroni.yml edit-config --pg wal_keep_size=1GB --force
   ```

   If `auto.patroni.parameters` in `config.yaml` sets `wal_keep_size`, use
   that value instead. Patroni on each data node writes the value into
   `postgresql.conf` and reloads Postgres within `loop_wait` (10 seconds).
   Postgres does not restart, and none is pending.
4. On each data node, check the value:

   ```sh
   compose exec -T postgres psql -U synapse -d postgres -XAtc 'SHOW wal_keep_size'
   ```

   It prints `1GB`, or the value you set, and the `wal_keep_size` row of
   `../synha auto check --patroni` is `ok`.

### Steps: Postgres minor version and Patroni

1. Get the new Patroni image on both data nodes. Pull the published image,
   with the major of your data directory, and set `SYNHA_PATRONI_IMAGE` in
   `.env` to it:

   ```sh
   engine pull ghcr.io/averagenative/matrix-synapse-ha/postgres-patroni:17-0.3.0
   ```

   Or build it yourself with the new base image:

   ```sh
   engine build \
     --build-arg BASE_IMAGE=docker.io/library/postgres:17-alpine \
     -t localhost/synha-postgres-patroni:latest ../../images/postgres-patroni
   ```

   Use the same major version as the data directory.
2. On the standby, recreate Patroni:

   ```sh
   compose up -d --force-recreate postgres
   ```

   Wait until `../synha status` shows the standby as streaming. Run
   `../synha auto check --patroni` and check that the `postgres versions` and
   `patroni versions` rows show the new version for this node.
3. On the leader, switch over to the standby:

   ```sh
   ../synha switchover
   ```

4. On the old leader, which is now the standby, recreate Patroni:

   ```sh
   compose up -d --force-recreate postgres
   ```

5. Run `../synha auto check --patroni` on both data nodes. The `postgres
   versions` and `patroni versions` rows must show the new version on both.

When you upgrade to the release that reserves timeline numbers (design D45),
do both data nodes in one sitting, after the agents. The new image's
`pre_promote` hook reserves each promotion's timeline number in etcd. A node
on the old image promotes without a reservation, so two promotions can still
take the same number while one node runs it. Until both nodes run the new
image, `../synha status` warns that a node `runs a Patroni image without the
timeline hook`, and `auto check` warns in its `timelines` row. After a
promotion on the old image, that node's agent raises the reservation to its
timeline about 15 seconds after it claims the leader record.

The release with libpq keepalives in the Patroni image (design D52) needs
only the steps above: nothing in `config.yaml`, `patroni.yml` or etcd
changes. Each node uses them from the recreate of its Postgres container, and
the nodes can be done apart. The container's log then says `libpq keepalives
on`. To turn them off on a node, set `SYNHA_LIBPQ_KEEPALIVES=off` in the
Postgres container's environment (see
[configuration](configuration.md#libpq-keepalives-in-the-patroni-image)).

A clean stop of the leader's Patroni is also a switchover: Patroni hands over
only to a replica that has the shutdown checkpoint. Still, prefer
`../synha switchover`, because the agent then stops Synapse and syncs files
first.

A major Postgres upgrade is not supported in place.

### Steps: upgrade a running cluster to v0.3.0

This is the order that upgrades a running automatic-mode cluster (a witness
and two data nodes) to v0.3.0 with one switchover for each direction. It
combines the steps above. Read the sections above on the steps that you
repeat here, and the release notes.

Name the services in every `compose` command. Run `compose up -d
--force-recreate --no-deps <service>` for each service that you recreate. A
plain `compose up -d` can want to recreate etcd, and `--no-deps` keeps compose
from recreating the services that this one depends on. Never run `compose
down`.

Before you start, on each node:

- Load or pull the new images: the agent, the sync sidecar and, on data nodes,
  the Patroni image (the published `ghcr.io/averagenative/matrix-synapse-ha/postgres-patroni:<major>-0.3.0`, or one you built).
  Loading an image before you recreate keeps the recreate short.
- Keep the old images: do not remove or overwrite their tags. If you rebuild
  under the same tag (`:latest`), first run `engine tag <old image>
  <old image>-pre-0.3.0` and note the image IDs.
- Copy the compose file, `.env` and `config/` aside, for example
  `cp compose.yaml compose.yaml.pre-0.3.0`.
- Run `../synha auto check` on every node (`../../synha auto check` on the
  witness). Nothing may FAIL.

Steps:

1. **The witness.** On the witness, in `deploy/compose/auto/witness`, load the
   new agent image and recreate only the agent:

   ```sh
   compose up -d --force-recreate --no-deps synha
   ```

   Then run `../../synha auto check`. It must show `3 of 3 members` and no
   FAIL. The `synha versions` row warns until all three agents run the same
   version.
2. **The standby data node.** Find it with `../synha status`. On that node, in
   this order:
   1. Recreate the agent on the new image:

      ```sh
      compose up -d --force-recreate --no-deps synha
      ```

      After the new agent starts, the node reports unhealthy: `../synha
      status` lists the problem "Patroni's settings differ from this
      node's: check_timeline is not set in Patroni's dynamic configuration", and `auto check --patroni` warns on
      the row `check_timeline`. Set it at once, on either data node:

      ```sh
      compose exec -T postgres patronictl -c /run/patroni/patroni.yml edit-config --set check_timeline=true --force
      ```

      The new agent checks this setting itself, but only the leader's agent
      writes it back: it reads the setting when it starts a term as leader and
      every 5 minutes, and sets `check_timeline` to `true` when it differs.
      The leader is still on the old agent, so nothing writes it until a node
      with the new agent leads. Setting it by hand ends the report now.
   2. Render the files again:

      ```sh
      ../synha auto render
      ```

      It prints what changed and what to restart. It changes only the
      generated files. Until you run it, `auto check` warns that they differ.
   3. Recreate the sync sidecar after the agent. The new sidecar refuses
      pushes until its node's agent has written the marker that allows them:

      ```sh
      compose up -d --force-recreate --no-deps sync-sshd
      ```
   4. Recreate Postgres on the new Patroni image:

      ```sh
      compose up -d --force-recreate --no-deps postgres
      ```

      Postgres on this node stops and starts again as a standby, and the
      leader keeps serving.
3. **Wait for the standby.** On the standby, wait until `../synha status`
   shows it as a streaming standby with `0 bytes behind`, and `../synha auto check
   --patroni` shows no FAIL and no WARN. The `postgres versions` and `patroni
   versions` rows show the new version for this node, and the `check_timeline`
   row is `ok`.
4. **The switchover.** On the leader, run:

   ```sh
   ../synha switchover
   ```

   Synapse is unavailable for about 30 seconds while the leadership moves.
   The new leader's agent writes any difference in Patroni's settings back
   when it starts its term.
5. **The other data node,** which is now the standby: repeat steps 2 and 3
   there. Skip the `edit-config` command if the `check_timeline` row is
   already `ok`. Then run `../synha auto check --patroni` on both data nodes.
   Every agent must show the new version.
6. **Optional: switch back.** To return the leadership to the node that led
   before, run `../synha switchover` on the leader once both nodes are
   healthy. It costs another interruption of about 30 seconds. Nothing in the
   cluster needs it.

If a step fails, stop and fix it before the next. Do not upgrade the second
data node while the first is not streaming.

To go back, do the same steps in reverse for the services that you changed:
witness first, then the standby, then switch over and do the other node. On
each node, restore the compose file, `.env` and `config/` that you copied, make
the image tags point at the old images, and recreate the same services with
`compose up -d --force-recreate --no-deps <service>`. Setting
`check_timeline` to `true` stays in etcd; you do not need to undo it.

### Steps: etcd

Do one member at a time, the witness first.

1. Set `SYNHA_ETCD_IMAGE=<new tag>` in `.env` on the node. Both compose files
   read it.
2. Recreate etcd:

   ```sh
   compose up -d --force-recreate etcd
   ```

3. Wait until `../synha auto check --patroni` shows `3 of 3 members` and no
   FAIL. On the witness, run `../../synha auto check`: the `--patroni` flag
   needs a local Patroni. The `etcd versions` row warns until all three members
   run the new version. Then do the next node.

Never recreate two etcd members at once. With two members down the cluster
has no quorum, and no failover can happen.

Before you restart or recreate the member on the serving node, move etcd's
leadership off it, or switch over so that the other data node serves. A
member that leads and goes down costs an etcd election, and the serving
node's Patroni may demote and restart Synapse meanwhile. The normal order
avoids this: do the standby's member first, and switch over before you do the
serving node's. To move leadership by hand, find the leader with `../synha
status` and run `etcdctl move-leader <member ID>` against the leader's client
URL with a member on another node as the target.

`etcd.env` is rendered again after the cluster's first start (the initial
cluster state changes from `new` to `existing`), so a plain `compose up -d`
on a node whose etcd container was created before that wants to recreate it.
Make that recreate on purpose, with the steps above, while the other node
leads. Do not let a general `compose up -d` do it on the serving node.

Recreating the standby's member hands etcd's leadership to another member.
The serving node's agent moves it back within about a minute (design D43).
If the member it keeps leadership on loses it twice in a row, without
keeping it for 10 minutes in between, the agent stops moving leadership for
10 minutes. Recreating the standby's member twice within a few minutes does
that, for example when you go back right after an upgrade. Meanwhile
leadership stays where etcd's elections put it, possibly on the witness's
member, so losing the node whose member leads costs an etcd election, and
the serving node's Patroni may demote and restart Synapse (see [Choose where
etcd's leadership stays](configuration.md#choose-where-etcds-leadership-stays)).
`../synha status` on the serving node shows it in the `leadership:` line:

```text
leadership: node-w's member (term 29); kept on the standby node's member; backing off: leadership left the member it was kept on 2 times in a row; moving again after 2026-12-20T23:04:28Z
```

On the serving node, `../synha auto check` warns in the row `etcd
leadership` with the same text. The row only warns: `auto check` still exits
with 0 when nothing FAILs. On the standby the row says that the serving node
places leadership, and on the witness it names the member that leads. When
the local agent is not running, or does not answer within 5 seconds, the row
is skipped.

The back-off ends by itself at that time, and the agent then moves
leadership back. If you plan to recreate the standby's member twice, avoid
the back-off: after the first time, wait until the `leadership:` line has
shown `placed:` on the standby's member for 10 minutes.

#### Move to etcd v3.5.37

The compose files default to `quay.io/coreos/etcd:v3.5.37` (design D44).
Earlier 3.5 releases leave a peer connection open over a link that drops
packets without a reset, so a member that was cut off can take up to two
minutes after the link is back to hear its leader again. Move an existing
deployment with the steps above, one member at a time, the witness first:

1. Set `SYNHA_ETCD_IMAGE=quay.io/coreos/etcd:v3.5.37` in `.env` on the node.
   This release's compose files have the same default, but a line left in
   `.env` from an earlier upgrade would keep the old image.
2. Recreate etcd with `compose up -d --force-recreate etcd`.
3. Wait until `auto check` shows `3 of 3 members` and no FAIL, as in step 3
   above. Then do the next node.

Until all three members run v3.5.37, `auto check` warns in the `etcd
versions` row. The cluster works normally meanwhile: patch releases of etcd
3.5 share the data format and the peer protocol. Each member gets the fix for
its own connections, so a member still on v3.5.21 can still take minutes to
come back after a silent outage of its link.

After you copy this release's compose files to a node, recreate etcd only
as in these steps. A `compose up -d` that names etcd, or names no service,
recreates it with the new image at once.

To go back, follow the same steps with `quay.io/coreos/etcd:v3.5.21`. If you
go back within 10 minutes of the upgrade, the agent may stop moving etcd's
leadership for 10 minutes, as described in [Steps: etcd](#steps-etcd).

### Verify

`../synha auto check --patroni` on both data nodes, and `../../synha auto check`
on the witness, show one version in each of the `postgres versions`, `patroni
versions` and `synha versions` rows, no `etcd versions` row (it appears only
while the members run different etcd versions), and no FAIL. `../synha status` shows a leader, a streaming standby and three etcd
members.

### What can go wrong

- **The version row warns about skew.** A node has not been upgraded yet. Finish
  the part you are doing.
- **`status` or `auto check` says that the placement of etcd's leadership is
  `backing off`.** The standby's etcd member lost leadership twice in a row,
  usually because you recreated it twice within a few minutes. Nothing is
  broken. The agent moves leadership back at the time the line names. Until
  then, avoid stopping the node whose member leads. After 3 minutes, `status`
  also warns that leadership has not been where the agent keeps it.
- **The standby does not stream after the upgrade.** Read `compose logs
  postgres`. If the replica cannot catch up, use
  [A replica cannot catch up](#a-replica-cannot-catch-up).
- **The switchover is refused.** The standby is not caught up, or etcd has no
  quorum. Read the message, and wait for the lag to drop.
- **Synapse stopped during the agent's recreate** (its container exited with
  status 78, `synha-start: the serving lease ended`). The recreate took longer
  than the lease; the new agent starts Synapse again once it has claimed. Use
  the switchover above next time.
- **You started Synapse on the standby by mistake.** synha's start gate
  refuses it: the container prints `synha did not authorise this start of
  Synapse` and exits with status 77 before Synapse runs (design D33). If it
  runs anyway, the container was created without the gate: stop it at once
  (`compose stop synapse`) and recreate it from this release's compose file
  (`compose up --no-start --force-recreate synapse`). Only the agent may start
  Synapse.

## Repair stream positions after a switchover and back

### When to use it

Use this when the cluster switched over and back, or failed over and back,
with a synha version that did not yet write Synapse's sequences to the WAL
before each start, and clients stop getting to-device messages or new room
keys. Synapse's log on the leader shows `Got to-device.since from the future`
or `Bounding token from the future`. The cause, the sequences that can be
behind, and why the gaps are harmless are in the manual-mode runbook
[Repair stream positions after a switchover and back](runbooks.md#repair-stream-positions-after-a-switchover-and-back).
The current version prevents this but does not repair positions that are
already behind.

### Steps

Run these on the leader (`../synha status` shows which node it is).

1. Raise every sequence of the Synapse database that has handed out a value
   by 64. Synapse can keep running: raising never hands out a value twice,
   because Synapse takes values only through the sequence. The output is the
   number of sequences raised:

   ```sh
   compose exec -T postgres psql -U synapse -d synapse -c "SELECT count(setval(c.oid, pg_sequence_last_value(c.oid) + 64, true)) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind = 'S' AND c.relpersistence = 'p' AND n.nspname NOT IN ('pg_catalog', 'information_schema')"
   ```

2. Stop Synapse, so that it reads the raised positions when it starts again:

   ```sh
   compose stop synapse
   ```

   The agent starts Synapse again within seconds, after its usual checks. Do
   not stop the agent for this: a restarted agent can wait out its serving
   lease before it starts Synapse.

### Verify

1. `../synha status` on the leader shows Synapse running and healthy again.
2. Synapse's log shows no new `from the future` lines, and a client that was
   stuck receives the next to-device message.

### What can go wrong

- **Messages written before the repair stay missed.** See the manual-mode
  runbook. Clients recover room keys from key backup or from the user's other
  devices, and a client whose timeline stays stuck needs a fresh sync.

## Start over

### When to use it

Use this to wipe automatic mode completely and set it up again. For example, you lost the CA
key without a backup, the CA is about to expire, or a key leaked.

This destroys the cluster's etcd state and the certificates. It does not touch
Postgres or Synapse data unless you remove those volumes yourself.

### Before you start

Run the commands on a data node in `deploy/compose/auto`, and on the witness in
`deploy/compose/auto/witness` with `../../synha`. The witness has no Postgres or
Synapse container: skip the steps for them there.

1. Back up the Postgres data and the Synapse volume. Take a database dump,
   such as `pg_dumpall`, off the machine.
2. Copy `config/` of every node to a safe place. The new setup writes new
   files into `config/auto/`.
3. Decide whether to keep the Postgres data. If yes, find the node with the
   newest primary data. See the end of this section.

### Steps

1. On the standby first and then on the leader (`../synha status` shows which
   is which), stop the agent, then Synapse, then Postgres, in this order, so
   that nothing restarts Synapse. Standby first: a leader whose Patroni stops
   while a replica runs hands the lock to that replica, and the newest data
   would then be on the other node. Both Patroni containers must stay stopped
   until the new cluster designates a node: a Patroni that is running when an
   empty etcd comes up makes a new cluster from its own data by itself:

   ```sh
   compose stop synha
   compose stop synapse
   compose stop postgres
   ```

2. On all three nodes, stop etcd and remove it:

   ```sh
   compose stop etcd
   engine rm -f synha-etcd
   ```

   Put `CONTAINER_PREFIX` in front of the container name if you set it.

3. Remove the etcd volume on all three nodes together. Never remove only some
   of them: a cluster with some etcd volumes removed and others kept cannot
   start again. The volume is `synha_etcd-data` on the data nodes and
   `synha-witness_etcd-data` on the witness:

   ```sh
   engine volume rm synha_etcd-data
   ```

   If you keep `config/auto/` (you only want a new etcd cluster), skip step 4.
   Run `../synha auto member reset --yes` on all three nodes (`../../synha` on
   the witness) instead. It keeps the cluster token and renders a new etcd
   cluster. Then start etcd on all three nodes with `compose up -d
   --force-recreate etcd`, wait for `../synha auto check` to show 3 of 3, and
   run `../synha auto accept-store` on both data nodes before any Patroni
   container starts.

4. On all three nodes, keep a copy of `config/auto/` and remove it:

   ```sh
   cp -a config/auto ../auto-backup
   rm -r config/auto
   ```

   `auto init --force` also starts over, but it refuses while any etcd
   answers. With the etcd containers removed, it works. Without `--force`,
   `auto init` works only when `config/auto/` has no material.
5. Follow the README from the beginning, in `deploy/compose/auto/README.md`:
   `auto init` on the first data node, `auto join` on the second, `witness
   init` on the witness, `auto check`, then the designation. One step more on
   both data nodes, after `auto check` shows 3 of 3 and before any Patroni
   container starts: `../synha auto accept-store`. Their agents remember the
   etcd cluster of before (in their state volume) and hold the new one as
   lost, with Postgres kept stopped, until you acknowledge it.

### What to do about the Postgres data

- **New, empty database.** Remove the Postgres volumes on both data nodes with
  `engine volume rm synha_postgres-data`, and use `../synha auto bootstrap new`, as in the README.
- **Keep the data of a primary.** The node with the newest data must have a
  data directory of a primary: no `standby.signal`, `recovery.signal` or
  `recovery.conf`. If Postgres on that node ran as a primary under Patroni and
  was stopped cleanly, this holds. Postgres is stopped after step 1. On that
  node, do the following in place of the Postgres part of step 5, and do
  sub-steps 1 and 2 before the `auto init` or `auto join` of step 5:

  1. If the data ran under Patroni, Patroni renamed `postgresql.conf` to
     `postgresql.base.conf`. When `postgresql.base.conf` exists, restore the
     name:

     ```sh
     compose -f ../compose.yaml run --rm --no-deps --entrypoint sh postgres -c 'cd /var/lib/postgresql/data && mv postgresql.base.conf postgresql.conf && rm -f patroni.dynamic.json'
     ```

  2. Start Postgres as a primary with the manual-mode file:

     ```sh
     compose -f ../compose.yaml up -d --force-recreate postgres
     ```

  3. Run `../synha auto init` (or `../synha auto join` on the second data
     node) on that node, while this Postgres runs, so that the rewind role gets
     the new password. If you missed that, run `../synha auto ensure-roles`
     while the primary runs. Add `--replication` if the replication password
     changed.
  4. Run `../synha auto bootstrap adopt`, as in the migration section of the
     README.
  5. Switch the container to the Patroni image:

     ```sh
     compose stop postgres
     compose up -d --force-recreate postgres synha
     ```

     On adoption, the image sets Patroni's cached `patroni.dynamic.json` aside.

  Remove the Postgres volume on the other data node. It copies the data from
  the new leader. The volume is `synha_postgres-data`.
- **Keep the data, but the directory is a standby's.** Use
  [Restore after losing etcd entirely](#restore-after-losing-etcd-entirely)
  from step 5 on: the guard logs the system identifier, and
  `bootstrap restore` designates the node.

### Verify

Do the verification of the README, section "Check every node" and "Start
Patroni": `../synha auto check` on all three nodes, then `../synha status`.

### What can go wrong

- **`auto init --force` refuses.** An etcd member still answers. Stop and
  remove it on every node.
- **A member still holds the old etcd data.** Its etcd refuses to start with
  the new cluster. Remove its etcd volume.
- **A node still has the old `config/auto/`.** It would present an old
  certificate. Remove the directory and enroll it again.
- **Join tokens printed by the new `auto init` do not work on a node with the
  old pin.** Use the new pin printed by the new `auto init`.
