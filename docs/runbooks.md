# Runbooks

These procedures cover the operations you run in a manual-mode cluster. Each
one says when to use it, the steps, how to verify the result, and what can go
wrong.

Run `synha` commands on the node named in each step. With the reference
Compose stack, run `./synha ...` from the `deploy/compose` directory on that
node. The wrapper runs `synha` inside the agent container.

Operations run inside the agent and block until they finish. Progress goes to
the agent log. Read it with `docker logs -f synha-agent` or
`podman logs -f synha-agent`.

The runbooks for automatic mode are in [auto-runbooks.md](auto-runbooks.md).

Before you rely on any of these, read [Failure modes](failure-modes.md),
especially the [data-loss caveats](failure-modes.md#data-loss-caveats).

Runbooks in this page:

- [Planned switchover](#planned-switchover)
- [Fail over after losing the leader](#fail-over-after-losing-the-leader)
- [Bring the old leader back with rejoin](#bring-the-old-leader-back-with-rejoin)
- [Restore media that a push deleted](#restore-media-that-a-push-deleted)
- [Start a leader that waits for confirmation](#start-a-leader-that-waits-for-confirmation)
- [Recover from a failed switchover](#recover-from-a-failed-switchover)
- [Repair stream positions after a switchover and back](#repair-stream-positions-after-a-switchover-and-back)
- [Roll back to a single node](#roll-back-to-a-single-node)
- [The container engine does not answer](#the-container-engine-does-not-answer)

## Planned switchover

### When to use it

Use a switchover to move leadership to the standby while both nodes are
healthy. For example, use it before you maintain the leader's host, or to
rehearse a failover. A switchover loses no data.

### Steps

1. On the leader, run `synha status`. Check that the standby is streaming and
   that the `Sync` line shows a recent `config` and `media` time. Fix any
   warnings first.
2. On the leader, run:

   ```sh
   synha switchover
   ```

   The command runs on the leader. It does the following:

   1. Checks that the peer is reachable, is a standby at the same epoch, is
      streaming, and is no more than `replication.switchover_max_lag_bytes`
      behind (16 MiB by default). It also checks that file sync is set up.
      If a check fails, the command stops and Synapse keeps running.
   2. Pauses file sync and stops Synapse. Users see an outage from here.
   3. Runs a final file sync. If ssh cannot resolve the standby's name
      because of a temporary DNS failure (`Could not resolve hostname ...:
      Try again`, or `Temporary failure in name resolution`), it tries
      again, up to 3 times, 2 seconds apart, and starts no try more than
      10 seconds after the first. Any other sync failure stops the
      switchover at once.
   4. Records `demoting`, stops Postgres cleanly, and reads the final WAL
      position. This is the point of no return.
   5. Asks the standby to take over. The standby waits until it has replayed
      up to the final position, promotes its Postgres, records `leader` at the
      next epoch, and starts Synapse.
   6. Turns the old leader into a streaming standby of the new leader, without
      a rebuild.

   When it finishes, it prints a line like this:

   ```text
   Switched over: vps is leader at epoch 2; home is a streaming standby (final WAL position 0/5000060).
   ```

### Verify

1. On the new leader, run `synha status`. Expect `leader` at the new epoch,
   `healthy`, Synapse `running, healthy`, and the old leader as a `standby`
   with `Postgres replica streaming`.
2. On the old leader, run `synha status`. Expect `standby`, `healthy`, and
   Synapse `stopped`.
3. From the proxy host, run `curl -i http://<new-leader>:7481/leader`. Expect
   `200`. The old leader answers `503`.
4. Check that a client works through the proxy.

### What can go wrong

- **The preflight refuses.** The message says which check failed and that
  Synapse keeps running. Fix the cause and run the command again.
- **A step fails before the point of no return.** The command restarts
  Synapse on the original leader and reports that the original node is still
  leader. Check `synha status` to confirm.
- **The switchover stops with `switchover aborted at final sync`.** The rest
  of the message is the sync's error. When it says `Could not resolve
  hostname <standby>: Try again` or `Temporary failure in name resolution`,
  usually followed by `(N tries in ...)`, the standby's name did not resolve
  for several seconds: check DNS on the leader (`getent hosts <standby>` in
  the agent container) and run the switchover again. Any other error, such
  as `Permission denied (publickey)` or `Host key verification failed`, is
  not retried: fix the file sync setup first (`synha status` shows the last
  sync error).
- **A step fails after the point of no return, before the standby is asked
  to take over.** For example, the old leader cannot read its own database's
  final position. The standby was never asked, so the old leader resumes by
  itself, exactly as in the next case.
- **The standby refuses to take over after the point of no return.** For
  example, it is not caught up, or it cannot read the old leader's state. It
  has changed nothing, so the old leader resumes by itself: it asks the
  standby to confirm that it stands by, becomes leader again at the next
  epoch, and restarts Synapse. The command reports that the switchover was
  refused and that the original node is leader again. Check `synha status`,
  fix what the error names, and run the switchover again.
- **Any other step fails after the point of no return.** The error says no
  node is leader. This also happens when the old leader cannot get the
  standby's confirmation. Follow
  [Recover from a failed switchover](#recover-from-a-failed-switchover).
- **The new leader takes over but the old one cannot follow.** The error tells
  you to run `synha rejoin` on the old leader.
- **The command takes a long time.** It waits for the standby to replay and
  for Synapse to stop. Read the agent log to see the current step.

## Fail over after losing the leader

### When to use it

Use this when the leader is down or unusable and you cannot wait for it. The
standby holds a copy that is seconds behind. You accept that recent writes can
be lost. Read the [data-loss caveats](failure-modes.md#data-loss-caveats)
first.

If the leader is still reachable and you want to move leadership, use a
[planned switchover](#planned-switchover).

### Steps

1. On the standby, run `synha status`. Check these:
   - The `Peer` line shows the old leader as `UNREACHABLE`, with the time of
     the last contact.
   - Postgres is a `replica`. Note the lag and the time of the last replayed
     transaction.
2. Make sure that the old leader is down. This is the step that protects you
   from two nodes serving. In manual mode, you are the fence. Do one of the
   following, in this order of preference:
   1. Power the old leader off, or stop it from your provider's console. Wait
      until the console shows it stopped.
   2. If you cannot power it off, isolate it from both the other node and the
      users. Cut its private link, for example by disabling the machine in your
      Tailscale admin console or removing its WireGuard peer. Also stop the
      proxy from sending traffic to it, and block its public ports. If you
      cut only the private link, the proxy can still reach the old leader and
      send users to it, and then two nodes serve.
   3. If you cannot do either, do not promote. Restore the link instead.

   A leader that is cut off but alive keeps serving until it can reach the
   other node.
3. On the standby, run:

   ```sh
   synha promote
   ```

   The command shows the time of the last contact with the old leader, how
   far behind the standby was then, the age of the last replayed transaction,
   and the time of the last media sync. It warns that if the old leader is
   running, both nodes serve until it can reach this one. It also says what
   the old leader needs afterwards. A leader that `promote` demotes, or that
   was declared down, does not follow the new leader by itself. It stays out
   of service until you run `synha rejoin` on it. Type `yes` to continue.

   For a script, run `synha promote --confirm-old-leader-down`. That flag is
   the confirmation. The `--yes` flag alone does not confirm that the old
   leader is down.

   After you confirm, `promote` tries to reach the old leader for another 15
   seconds before it takes your word. If the old leader answers in that
   time, it is not down, and `promote` treats it as a reachable leader. This
   protects you from promoting next to a leader that only dropped one
   connection.

   When it finishes, it prints a line like this:

   ```text
   Promoted: vps is leader at epoch 2 (old leader: declared down by the operator).
   ```

   If the old leader answers after all, `promote` demotes it first, and
   allows this only if the standby is an up-to-date streaming replica. After a
   promotion that involved the old leader, `promote` prints a reminder to run
   `synha rejoin` on it.

### Verify

1. On the new leader, run `synha status`. Expect `leader` at the new epoch,
   Synapse `running, healthy`, and Postgres a writable `primary`. The `Peer`
   line shows the old leader as `UNREACHABLE`. That is expected.
2. Check that `curl -i http://<new-leader>:7481/leader` returns `200`, and that
   a client works through the proxy.
3. Tell your users that some clients can need to re-sync or log in again.
   See [stream positions and one-time keys](failure-modes.md#asynchronous-failover-can-lose-the-last-seconds-of-writes).
4. Check for missing media. Files uploaded after the last sync are not on
   the new leader. After you rejoin the old leader, it keeps the files that the first pushes delete. See [Restore media that a push deleted](#restore-media-that-a-push-deleted).

You now have no standby. Until the old leader is back and rejoined, you have
no failover target. The new leader keeps WAL for the old leader's slot, up to
`replication.max_slot_wal_keep_size`.

### What can go wrong

- **`promote` refuses because the peer answered but cannot report its state.**
  The old leader is up, so you cannot declare it down. Fix the old leader or
  isolate it, then try again.
- **`promote` refuses because the leader is reachable and healthy and this node
  is not an up-to-date replica.** Promoting would discard the leader's newer
  data. Run `synha switchover` on the leader, or `synha rejoin` here.
- **Synapse does not start after the promotion.** The command prints that
  Synapse is not running yet. Run `synha status` and read the `Problems` and
  `Warnings` lists.
- **You confirmed and the old leader was running.** Both nodes serve until
  they connect. See
  [the split-brain note](failure-modes.md#split-brain-after-a-wrong-confirmation).
  Stop the old leader's Synapse, then rejoin it.

## Bring the old leader back with rejoin

### When to use it

Use `rejoin` on a node that is not the leader and must become a streaming
standby of the current leader. Typical cases:

- A former leader that returned after a promotion. Its `status` shows the role
  `demoting` and a warning that tells you to run `synha rejoin`.
- A standby whose replication slot was invalidated or whose database cannot
  catch up.
- A node left without a role after a
  [failed switchover](#recover-from-a-failed-switchover).

Rejoin discards database changes on this node that the current leader lacks.
The next file sync deletes media that the leader lacks. If you need those
changes, back up this node's Postgres volume and media first.

### Steps

1. On the current leader, run `synha status`. Check that it is the leader and
   is healthy.
2. Start the old node and its agent container. The agent keeps Synapse and
   Postgres stopped on a `demoting` node. If the agent was not running, start
   it with `compose up -d synha sync-sshd`.
3. Optional: back up the old node's Postgres volume and media store.
4. On the old node, run:

   ```sh
   synha rejoin
   ```

   The command shows what it will discard and asks you to type `yes`. To skip
   the prompt, pass `--yes`. It then stops Synapse, rewinds the database with
   `pg_rewind` or, if the rewind fails, replaces it with a full copy of the
   leader's database. If this node's database is on the leader's current
   timeline, or the command cannot read the leader's, it copies the leader's
   database without a rewind: `pg_rewind` sees no divergence between two
   databases on one timeline. It waits for streaming to start. When it
   finishes, it prints a line like this:

   ```text
   Rejoined as a streaming standby of vps at epoch 2 (method: rewind).
   ```

   The method is `rewind` or `base backup`. A base backup of a large database
   takes a long time.

### Verify

1. On the rejoined node, run `synha status`. Expect `standby` at the leader's
   epoch, `healthy`, Synapse `stopped`, and Postgres `replica, streaming`.
2. On the leader, run `synha status`. Expect the rejoined node as a `standby`
   under `Peer`, and a `replica` line with state `streaming`.
3. If the rejoined node was the leader before, its `synha status` shows the warning `sync.rescued` once a push from the leader has deleted or replaced files on it. The node keeps those files for `sync.rescue_keep`. After an unplanned failover, see [Restore media that a push deleted](#restore-media-that-a-push-deleted).

### What can go wrong

- **The leader is not reachable.** The command refuses and changes nothing.
  Restore the link to the leader.
- **The peer is not the leader, or its epoch is lower than this node's.** The
  command refuses. Check `synha status` on both nodes. If neither is leader,
  use [Fail over after losing the leader](#fail-over-after-losing-the-leader).
- **The rewind fails, or cannot be trusted.** The command falls back to a
  full base backup. This takes longer and needs space for a second copy of the
  database. Its log names the reason.
- **Streaming does not start.** The command reports a timeout after 2 minutes.
  Check the Postgres logs and that the leader's Postgres port is reachable on
  the private link.

## Restore media that a push deleted

### When to use it

Use this after an unplanned failover, once the old leader is rejoined, when media uploaded in the last seconds before the failover does not load. The new leader's database has those uploads, but their files were only on the old leader. The new leader's first pushes deleted them there, and the old leader kept them in its rescue directory: `.synha-rescue` under `sync.root`. Its `synha status` shows the warning `sync.rescued` with the number of kept files and the directory.

The commands use `docker`. With Podman, use `podman` (or `sudo podman`) instead. They assume `sync.root` is `/data`.

### Steps

1. On the rejoined node, list the media files it kept:

   ```sh
   docker exec synha-agent find /data/.synha-rescue -path '*/media_store/local_content/*' -type f
   ```

   Each path ends in `local_content/<2 characters>/<2 characters>/<rest>`. The media ID is the three parts joined: `local_content/ab/cd/efghij` is `abcdefghij`. The directory after `.synha-rescue/` is the push that kept the file, named by its UTC time. The leader's agent log also names the files that each push deleted, in lines that start with `this push deletes files on the other node`.

2. On the leader, check which of these media IDs its database has:

   ```sh
   docker exec synapse-postgres psql -U synapse -d synapse -c "SELECT media_id FROM local_media_repository WHERE media_id IN ('abcdefghij', 'klmnopqrst')"
   ```

   Restore only the media IDs that the query returns. A kept file whose media ID the leader does not have was deleted there on purpose, or its upload never reached the leader's database.

3. On the rejoined node, pack the files to restore, with their thumbnails. Replace `<stamp>` with the push's directory from step 1, and leave out a `local_thumbnails` path that does not exist:

   ```sh
   docker exec synha-agent tar -C /data/.synha-rescue/<stamp> -cf - media_store/local_content/ab/cd/efghij media_store/local_thumbnails/ab/cd/efghij > restore.tar
   ```

4. Copy `restore.tar` to the leader, for example with `scp`.

5. On the leader, unpack it into the sync root:

   ```sh
   docker exec -i synha-agent tar -C /data -xf - < restore.tar
   ```

6. On the leader, give the restored files, and the directories that `tar` created for them, the owner of the media store. `tar` creates a directory that the leader did not have with the owner `root`, and Synapse cannot add media to a directory it does not own. Leave out a `local_thumbnails` path that does not exist:

   ```sh
   docker exec synha-agent sh -c 'chown -R "$(stat -c %u:%g /data/media_store)" /data/media_store/local_content/ab /data/media_store/local_thumbnails/ab'
   docker exec synha-agent ls -lnR /data/media_store/local_content/ab
   ```

   Expect the restored files, and the directories, with the same owner as `/data/media_store`. The next push copies them to the standby.

7. On the rejoined node, remove the kept files you do not need, or leave them: the agent removes each push's kept files `sync.rescue_keep` after the push. See [Deletions on the new leader stay on the old leader for a while](failure-modes.md#deletions-on-the-new-leader-stay-on-the-old-leader-for-a-while).

### Verify

1. In a client, open a message whose media did not load. Expect the media to load.
2. On the standby, run `docker exec synha-agent ls -ln /data/media_store/local_content/ab/cd` after the next sync cycle. Expect the restored files.

### What can go wrong

- **The rescue directory does not have the file.** The rescue window may have ended early at `sync.rescue_max` (`status` shows `sync.rescue.cap`), the old leader's sidecar or agent may predate the rescue window, or the file may never have been written before the failover. Nothing can be restored from this node.
- **`tar` reports a missing path.** Leave that path out. Some uploads have no thumbnails.
- **The media still does not load.** Check that the leader's Synapse can read the file: its owner and mode must match the other media files.

## Start a leader that waits for confirmation

### When to use it

A leader that restarts while its peer is unreachable keeps Synapse down, by
default, until it can confirm that no other node was promoted. Use this
procedure when you know the peer was not promoted and cannot wait for the link.

You see this state in `synha status`: `Fence NOT PASSED (start check)`,
Synapse `stopped`, and a warning that says `Synapse is not started` and names
`synha start --force`.

### Steps

1. Try to restore the link first. The node starts by itself once the peer
   answers and confirms that no higher epoch exists.
2. Make sure that the peer was not promoted. Check the peer by another
   route, such as your provider's console or a login to the machine. On the
   peer, `synha status` must show a `standby` at the same epoch as this node,
   or the peer must be powered off.
3. On the waiting leader, run:

   ```sh
   synha start
   ```

   The command warns that this bypasses the check that no other node holds a
   higher epoch, and asks you to type `yes`. In a script, run
   `synha start --force`, which does not ask. Either way, the command prints
   `Started without confirmation (recorded in the agent log)`, and the agent
   writes a warning to its log.

### Verify

1. Run `synha status`. Expect Synapse `running, healthy`. The `Fence` line
   reads `passed` and says that the operator forced it. A warning reports that
   start confirmation was bypassed.
2. Check `curl -i http://<this-node>:7481/leader` returns `200`.

### What can go wrong

- **The peer was promoted.** If this node can reach the peer, the agent sees
  the higher epoch and demotes this node instead of starting. `--force` never
  overrides evidence of a higher epoch. If this node cannot reach the peer,
  both nodes serve until they can. Check the peer first. If this happens, see
  [the split-brain note](failure-modes.md#split-brain-after-a-wrong-confirmation).
- **The command reports that Synapse was not started.** The reason names the
  failed check, such as a leadership conflict.

To avoid the wait on every reboot, set `fencing.on_unconfirmed_start: start`.
That favors availability and carries the split-brain risk described in
[How it works](how-it-works.md#the-fencingon_unconfirmed_start-setting).

## Recover from a failed switchover

### When to use it

Use this when `synha switchover` fails after the point of no return and the
error says that no node is leader. Before that point, a failure restores
Synapse on the original leader, and you do not need this procedure. You also
do not need it when the error says that the standby refused and the original
node is leader again: the old leader resumed by itself.

After the point of no return, the old leader is `demoting`. Its Postgres is
stopped after a clean shutdown, and it holds every committed transaction.

### Steps

1. On both nodes, run `synha status`. Find which of these cases applies.
2. **Case A: the other node is the leader, but this node did not follow.**
   The standby took over, and the old leader could not become a standby.
   Run `synha rejoin` on the old leader. See
   [Bring the old leader back with rejoin](#bring-the-old-leader-back-with-rejoin).
3. **Case B: neither node is the leader.** The old leader is `demoting` and
   the standby is still a `standby`.
   1. Read the agent log on the old leader to see why the takeover failed.
      Fix the cause if you can, such as the link between the nodes.
   2. On the old leader, run `synha promote`. It holds every committed
      transaction, so the promotion loses nothing. The command starts
      its Postgres as a primary, records `leader` at the next epoch, and
      starts Synapse. Type `yes` to confirm.
   3. On the other node, run `synha status`. If it does not show
      `Postgres replica streaming`, run `synha rejoin` on it.
4. Promote the standby instead only if the old leader's disk is lost. The
   standby can be missing transactions that the old leader committed.

### Verify

1. On the leader, run `synha status`. Expect `leader`, `healthy`, Synapse
   `running, healthy`, and a streaming standby under `Peer`.
2. Check `curl -i http://<leader>:7481/leader` returns `200`, and that a
   client works through the proxy.

### What can go wrong

- **Postgres on the old leader did not shut down cleanly.** The switchover
  stops at that step. `promote` on the old leader starts Postgres, which
  runs crash recovery before it accepts writes.
- **Neither node is reachable from the other.** `promote` on the old leader
  asks the peer for its state. If the peer cannot be reached, it asks you to
  confirm that the peer is down. Be sure before you confirm.

## Repair stream positions after a switchover and back

### When to use it

Use this on a cluster that switched over and back, or failed over and back
after a rejoin, with a synha version that did not yet write Synapse's
sequences to the WAL before each start, when clients stop getting to-device
messages or new room keys. Synapse's log on the
leader shows lines such as:

```text
Got to-device.since from the future. since token: 77 is ahead of our current to_device stream position: 48
Bounding token from the future 'StreamKeyType.TO_DEVICE': token: 77, bound: 48
```

Some of the leader's sequences are below the positions that Synapse on the
other node gave clients. The current version prevents this; see
[Stream positions and sequences](how-it-works.md#stream-positions-and-sequences).
It does not repair positions that are already behind.

A stream is behind when the leader took values from its sequence before the
first switchover, and Synapse on the other node took none while it led. These
are the sequences that Synapse 1.130 reads as stream positions when it starts:

| Sequence | Stream |
| --- | --- |
| `device_inbox_sequence` | to-device messages, which carry room keys |
| `events_stream_seq`, `events_backfill_stream_seq` | room events |
| `account_data_sequence` | account data |
| `receipts_sequence` | read receipts |
| `presence_stream_sequence` | presence |
| `device_lists_sequence` | device list changes |
| `e2e_cross_signing_keys_sequence` | cross-signing keys |
| `push_rules_stream_sequence`, `pushers_sequence` | push rules and pushers |
| `cache_invalidation_stream_seq` | cache invalidation (internal) |
| `un_partial_stated_event_stream_sequence`, `un_partial_stated_room_stream_sequence` | partial-state joins |

In the end-to-end tests, a switchover and back left `device_inbox_sequence`
behind in both modes, and `events_stream_seq` too on a cluster without other
traffic. Other sequences, such as `state_group_id_seq` and
`event_auth_chain_id`, can be behind as well. That is harmless: Synapse takes
values from them only with `nextval` and never gives them to clients. The step
below raises every sequence.

### Steps

Run these on the leader. Synapse is down while they run, usually for less than
a minute. Use `podman` instead of `docker` if that is your engine, and put
`CONTAINER_PREFIX` in front of the container names if you set it.

1. Stop the agent, so that nothing starts Synapse, and then stop Synapse.
   Stopping the agent leaves Postgres running:

   ```sh
   docker stop synha-agent
   docker stop synapse
   ```

2. Raise every sequence of the Synapse database that has handed out a value
   by 64. Use your database name instead of `synapse` after `-d` if it
   differs. The output is the number of sequences raised:

   ```sh
   docker exec synapse-postgres psql -U synapse -d synapse -c "SELECT count(setval(c.oid, pg_sequence_last_value(c.oid) + 64, true)) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind = 'S' AND c.relpersistence = 'p' AND n.nspname NOT IN ('pg_catalog', 'information_schema')"
   ```

3. Start the agent. It starts Synapse, which reads the raised positions:

   ```sh
   docker start synha-agent
   ```

### Verify

1. On the leader, run `synha status`. Expect Synapse `running, healthy`.
2. Synapse's log shows no new `from the future` lines. A client that was stuck
   receives the next to-device message.
3. On the standby, `docker exec synapse-postgres psql -U synapse -d synapse -At
   -c "SELECT last_value FROM device_inbox_sequence"` is at least the
   leader's value.

### Why the gaps are harmless

Synapse's stream positions only need to grow. Synapse already expects gaps: a
transaction that rolls back leaves one, and Postgres skips up to 32 values
after every crash. Clients compare positions and never count them. A sequence
can be behind by at most 32, so 64 is enough, and Synapse's sequences are
64-bit, so the values skipped do not matter.

### What can go wrong

- **Messages written before the repair stay missed.** A message that the
  leader wrote at a position at or below a client's token never reaches that
  client. For room keys, clients fall back to key backup or ask the user's
  other devices; until then, some messages show as unable to decrypt. A
  client whose timeline stays stuck needs a fresh sync: clear its cache.
- **Raising one sequence with Synapse running.** This also works for that
  stream: Synapse takes the raised value at its next write there, and clients
  waiting on that stream continue from then. Stopping Synapse makes it read
  every raised position at once.

## Roll back to a single node

### When to use it

Use this to stop using `synha` and run one Synapse on one node, as before. The
procedure removes the agent and the standby. It leaves your Synapse and
Postgres in place.

You can also keep a standby and stop using `synha` by following only the
steps for the leader. Without the agent, nothing manages failover or fences a
stale node.

### Steps

1. Decide which node keeps running. It must be the leader, because it holds the
   newest data. If the standby is the one you want to keep, run
   `synha switchover` first.
2. If synchronous replication is on, turn it off before you stop the standby,
   or writes stall. Set `replication.synchronous: false` in the leader's
   configuration and restart its agent. The agent then clears the setting. To
   do it by hand instead, run this in Postgres on the leader, using your
   database superuser (the agent turns it on again if the configuration says
   `true` and a standby streams):

   ```sh
   docker exec synapse-postgres psql -U synapse -c "ALTER SYSTEM RESET synchronous_standby_names"
   docker exec synapse-postgres psql -U synapse -c "SELECT pg_reload_conf()"
   ```

   Use `podman` instead of `docker` if that is your engine. Use your
   container name and superuser.
3. On the standby, stop and remove the stack, and delete its volumes if you
   no longer need them:

   ```sh
   compose down
   ```

4. On the leader, drop the standby's replication slot. It keeps WAL on the
   leader's disk until you do. The slot is named `synha_` plus the standby's
   node ID, such as `synha_vps`. `synha status` lists the slots.

   ```sh
   docker exec synapse-postgres psql -U synapse -c "SELECT pg_drop_replication_slot('synha_vps')"
   ```

5. On the leader, stop the agent and the sidecar. Stopping the agent leaves
   Synapse and Postgres running:

   ```sh
   compose stop synha sync-sshd
   ```

6. In your Compose file, remove the `synha` and `sync-sshd` services and
   synha's start gate from the Synapse service (the `entrypoint:` line and the
   two `synapse-start` mounts; without the agent no token is ever written, and
   the gate would refuse every start), and restore the restart policy you used
   before for Synapse and Postgres, such as `restart: unless-stopped`. Then
   recreate the two containers. This restarts them once:

   ```sh
   compose up -d synapse postgres
   ```

7. Point the proxy, or your public DNS record, at the remaining node. Remove
   the other node.
8. Optional: remove the `synha-state` volume and the files in `config/`. The
   agent keeps the node's role and the cluster token there. Do not start the
   agent again with the old state on a node that is no longer part of a
   cluster.

The replication settings that `init` applied to Postgres, such as
`wal_level` and the replication role, are harmless and can stay. Remove the
`synha_repl` role and its `pg_hba.conf` line if you want a clean database.

### Verify

1. Run `docker ps` or `podman ps`. Synapse and Postgres are running, and the
   `synha-agent` and `synha-sshd` containers are not.
2. Run `docker inspect` on the Synapse and Postgres containers. The restart
   policy is the one you set.
3. Check that a client works through the proxy or DNS name.

### What can go wrong

- **Writes stall.** Synchronous replication is still on and the standby is
  gone. Set `replication.synchronous: false` and restart the agent, or run the
  step that clears `synchronous_standby_names`.
- **The leader's disk fills with WAL.** The standby's slot still exists. Drop
  it.
- **You kept the standby's data by mistake.** The standby is behind the leader.
  Do not point users at it unless you accept the loss described in
  [Failure modes](failure-modes.md#data-loss-caveats).

## The container engine does not answer

### When to use it

Use this when the agent cannot reach the container engine: Docker's or
Podman's API accepts requests but does not answer them, or the socket is gone.
`synha status` shows the warning `engine.unresponsive`, which names the call
that waits (`... has waited 5s or longer (since <time> UTC)`) or that ended
without an answer. While it lasts the agent cannot start, stop or restart
Synapse or Postgres. Both keep running as they are.

### Before you start

1. Check the engine on the host, as the user that runs the stack:
   `timeout 10 podman info` or `timeout 10 docker info`.
2. Look for the cause: `uptime`, free disk space, and the kernel log
   (`journalctl -k --since -30min`) for a disk or file system that hangs.

### Steps

1. Fix the cause on the host: free the disk, or wait for the storage to
   recover.
2. If the engine still does not answer, restart its service:
   `systemctl --user restart podman.socket` for rootless Podman,
   `sudo systemctl restart podman.socket` for rootful Podman, or
   `sudo systemctl restart docker` for Docker. Restarting Docker's daemon
   stops every container unless `live-restore` is on.
3. Wait a minute and run `synha status`.

Do not promote the standby because the leader looks stuck. In manual mode
nothing stops the leader's Synapse without its engine: promoting the standby
while it runs gives two writers. If you must fail over, power the leader off
first, then follow [Fail over after losing the leader](#fail-over-after-losing-the-leader).

### Verify

`synha status` no longer shows `engine.unresponsive`.

### What can go wrong

- **The warning stays although the engine answers on the host.** The agent
  reaches the engine through the socket mounted into its container
  (`ENGINE_SOCKET`). A restarted engine may have a new socket file: recreate
  the agent with `compose up -d --force-recreate synha`.
