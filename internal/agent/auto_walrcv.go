package agent

// The hung walreceiver watchdog and the leader's view of each replica's
// stream (D45).
//
// Postgres ends a walreceiver that hears nothing from the primary only once
// it streams (wal_receiver_timeout). While it connects, and while it waits
// for the primary's answers before streaming, nothing ends it: Patroni's
// primary_conninfo sets no connect_timeout or keepalives, libpq ignores
// connect_timeout on the walreceiver's path, and libpq's keepalives begin
// after the kernel's two hours. An attempt whose answers the network drops
// without a reset waits until TCP gives up on its own unanswered data
// (about 15 minutes), and for good when nothing of its own is unanswered
// (d44-deg2: node-a's walreceiver never
// reached the new leader, fetched none of its history, and node-a later
// promoted on the number that leader had taken). On a replica, the agent
// stops such a walreceiver with SIGTERM: Postgres starts a new one within
// wal_retrieve_retry_interval (5 s by default), which connects afresh and
// fetches the history files it lacks.
//
// Since D52 the Patroni image gives every libpq connection in the container,
// the walreceiver's included, keepalives and a 120 s tcp_user_timeout through
// a libpq service. When the answers are dropped, the kernel ends the
// connection 120 s after the walreceiver's first unacknowledged message,
// before this watchdog's first look past walrcvStuckAfter (the end-to-end
// HungWalReceiver shows 120.5 to 120.9 s, and no stop), and with no back-off.
// The watchdog stays for images without the service, for rootless Podman's
// network helper (which answers keepalive probes and acknowledges data
// itself), and for a peer whose TCP answers but whose Postgres never does.
// Both ending the same walreceiver is harmless: Postgres starts one new one.
//
//   - Hung (postgres.Status.WalReceiverHang): a walreceiver process older
//     than walrcvStuckAfter that has not connected, or that says streaming
//     but has heard nothing for longer than the streaming bound.
//   - Only on a replica: Patroni answers that this node is a running
//     replica, its cluster view names another node leader and running, and
//     this node's own Postgres runs in recovery.
//   - Once per walreceiver (its PID and start time), with a back-off: after
//     a stop the next waits 2, 4, 8, 16, then 30 minutes. A walreceiver
//     that streams starts the back-off over. The back-off is in memory: an
//     agent restart starts it over.
//   - One exec in the Postgres container checks that the PID is still a
//     walreceiver (its process title) and sends it SIGTERM.
//   - Each stop is a warning in status, kept until the walreceiver has
//     streamed walrcvBackoffMax after the last stop. A stop that fails (the
//     exec, or a process title it cannot read) is in the warning too, until
//     the walreceiver streams, and is tried again after walrcvStuckAfter.
//
// On the leader, the agent watches every other data node's stream from its
// own Postgres (pg_stat_replication): a node without a replication
// connection, with one not in state streaming, one that has not answered for
// replicaStreamGrace, or one whose flushed WAL has not moved for that long
// while this node wrote more, is a warning once that has lasted
// replicaStreamGrace: a failover to it now loses what it lacks.

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

var (
	// walrcvStuckAfter is how long a walreceiver may connect, or hear
	// nothing before it streams, before the agent stops it. A handshake
	// over a link with a 4 s round trip takes about 10 round trips.
	walrcvStuckAfter = 2 * time.Minute
	// walrcvBackoffMax caps the wait between two stops.
	walrcvBackoffMax = 30 * time.Minute
	// walrcvCheckEvery is how often a replica's agent looks.
	walrcvCheckEvery = 15 * time.Second
	// replicaStreamGrace is how long another data node may not stream from
	// the leader before the leader warns.
	replicaStreamGrace = 30 * time.Second
	// replicaStreamEvery is how often the leader's agent looks.
	replicaStreamEvery = 10 * time.Second
)

// walrcvWatch is the watchdog's memory.
type walrcvWatch struct {
	// next is the next look.
	next time.Time
	// pid and start name the last walreceiver stopped, at, gap the wait
	// after at before another stop, stops the stops since first.
	pid   int
	start time.Time
	at    time.Time
	gap   time.Duration
	stops int
	first time.Time
	// failed is the last stop that failed since the walreceiver last
	// streamed, "" when none: its time, the walreceiver, and the error;
	// retry is when the next attempt may be.
	failed string
	retry  time.Time
	// last is the last stop's walreceiver and the leader then, for the
	// warning.
	last       postgres.WalReceiverHang
	lastLeader string
}

// errNotWalReceiver: the PID was no longer a walreceiver when the exec
// looked.
var errNotWalReceiver = errors.New("the process is no longer a walreceiver")

// walrcvNextGap is the wait after a stop, given the wait after the one
// before (0: none since the walreceiver last streamed).
func walrcvNextGap(gap time.Duration) time.Duration {
	if gap <= 0 {
		return walrcvStuckAfter
	}
	return min(2*gap, walrcvBackoffMax)
}

// walrcvTick stops a hung walreceiver on a replica.
func (a *Agent) walrcvTick(ctx context.Context, pc PatroniClient, v patroniView) {
	am := a.am
	now := a.now()
	am.mu.Lock()
	due := !now.Before(am.walrcv.next)
	if due {
		am.walrcv.next = now.Add(walrcvCheckEvery)
	}
	am.mu.Unlock()
	if !due || pc == nil || !v.asked || v.err != nil {
		return
	}
	if v.leader || v.holdsLock {
		// A leader has no walreceiver; a stop of an earlier term is over.
		am.mu.Lock()
		am.walrcv = walrcvWatch{next: am.walrcv.next}
		am.mu.Unlock()
		a.warn.clear(wAutoWalReceiver)
		return
	}
	if !isReplicaRole(v.status.Role) || v.status.State != "running" {
		return
	}
	cl, err := a.autoRefreshCluster(ctx, pc, false)
	if err != nil || cl.Leader == "" || cl.Leader == a.cfg.NodeID {
		return
	}
	if m, ok := findMember(cl, cl.Leader); !ok || m.State != "running" {
		return
	}
	st, err := a.postgres().Status(ctx)
	if err != nil {
		return
	}
	if st.Streaming {
		a.walrcvStreams(now)
		return
	}
	// Only a running Postgres in recovery has a hung walreceiver.
	h, hung := st.WalReceiverHang(walrcvStuckAfter)
	if !hung {
		return
	}
	am.mu.Lock()
	ww := am.walrcv
	am.mu.Unlock()
	switch {
	case ww.pid == h.PID && ww.start.Equal(h.Start):
		// Stopped once already: once per walreceiver.
		return
	case !ww.at.IsZero() && now.Sub(ww.at) < ww.gap:
		return
	case now.Before(ww.retry):
		return
	}
	err = a.stopWalReceiver(ctx, h.PID)
	switch {
	case errors.Is(err, errNotWalReceiver):
		// It ended meanwhile: the next look sees the next one.
		return
	case err != nil:
		a.log.Warn("could not stop the hung walreceiver; trying again in "+walrcvStuckAfter.String(), "pid", h.PID, "error", err)
		am.mu.Lock()
		am.walrcv.retry = now.Add(walrcvStuckAfter)
		am.walrcv.failed = fmt.Sprintf("At %s the agent could not stop this node's walreceiver (PID %d), which %s: %v. It "+
			"tries again every %s; until then this node does not stream", now.UTC().Format(time.RFC3339), h.PID, h.Describe(),
			err, walrcvStuckAfter)
		ww = am.walrcv
		am.mu.Unlock()
		a.warn.set(wAutoWalReceiver, walrcvWarning(ww))
		return
	}
	am.mu.Lock()
	ww = am.walrcv
	if ww.stops == 0 {
		ww.first = now
	}
	ww.pid, ww.start, ww.at, ww.gap, ww.stops = h.PID, h.Start, now, walrcvNextGap(ww.gap), ww.stops+1
	ww.last, ww.lastLeader, ww.failed = h, cl.Leader, ""
	am.walrcv = ww
	am.mu.Unlock()
	a.log.Warn("stopped the hung walreceiver of this node's Postgres (D45); Postgres starts a new one",
		"pid", h.PID, "hang", h.Describe(), "leader", cl.Leader, "stops", ww.stops, "next_wait", ww.gap)
	a.warn.set(wAutoWalReceiver, walrcvWarning(ww))
}

// walrcvWarning is the warning about the last stop and the last failed
// one, "" when there is neither.
func walrcvWarning(ww walrcvWatch) string {
	var parts []string
	if ww.stops > 0 {
		parts = append(parts, fmt.Sprintf("at %s the agent stopped this node's walreceiver (PID %d), which %s (D45). "+
			"Postgres starts a new one within seconds, and it connects to %s afresh. Stops since %s: %d; the agent waits 2, "+
			"4, 8, 16, then 30 minutes between stops. If they repeat, check the link between the nodes", ww.at.UTC().Format(time.RFC3339),
			ww.last.PID, ww.last.Describe(), ww.lastLeader, ww.first.UTC().Format(time.RFC3339), ww.stops))
	}
	if ww.failed != "" {
		parts = append(parts, ww.failed+" (D45)")
	}
	if len(parts) == 0 {
		return ""
	}
	return strings.Join(parts, ". ") + " (runbook \"A replica cannot catch up\")"
}

// walrcvStreams notes a streaming walreceiver: the back-off starts over, a
// failed stop is over, and the stops leave the warning walrcvBackoffMax
// after the last one.
func (a *Agent) walrcvStreams(now time.Time) {
	am := a.am
	am.mu.Lock()
	had := am.walrcv.stops > 0 || am.walrcv.failed != ""
	am.walrcv.gap, am.walrcv.failed, am.walrcv.retry = 0, "", time.Time{}
	if am.walrcv.stops > 0 && now.Sub(am.walrcv.at) >= walrcvBackoffMax {
		am.walrcv = walrcvWatch{next: am.walrcv.next}
	}
	w := walrcvWarning(am.walrcv)
	am.mu.Unlock()
	switch {
	case !had:
	case w == "":
		a.warn.clear(wAutoWalReceiver)
	default:
		a.warn.set(wAutoWalReceiver, w)
	}
}

// walrcvStopScript checks, in the Postgres container, that the process $1
// is a walreceiver (Postgres's process title) and sends it SIGTERM. Exit 3:
// there is no such process, or another one; exit 4: its title cannot be
// read.
const walrcvStopScript = `[ -e "/proc/$1" ] || exit 3
t=$(tr '\0' ' ' < "/proc/$1/cmdline") || exit 4
case "$t" in
*walreceiver*) exec kill -TERM "$1" ;;
esac
exit 3`

// stopWalReceiver sends SIGTERM to the walreceiver pid through one exec in
// the Postgres container. pg_terminate_backend does not reach auxiliary
// processes. The walreceiver handles SIGTERM while it connects and while it
// waits for an answer.
func (a *Agent) stopWalReceiver(ctx context.Context, pid int) error {
	sctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	ct, err := a.eng.Find(sctx, a.postgresRef)
	if err != nil {
		return fmt.Errorf("find the Postgres container: %w", err)
	}
	res, err := a.eng.Exec(sctx, ct.ID, engine.ExecOptions{Cmd: []string{"sh", "-c", walrcvStopScript, "sh", strconv.Itoa(pid)}})
	switch {
	case err != nil:
		return err
	case res.ExitCode == 3:
		return errNotWalReceiver
	case res.ExitCode == 4:
		return fmt.Errorf("its process title cannot be read in the Postgres container (%s)", orDefault(strings.TrimSpace(res.Stderr), "no message"))
	case res.ExitCode != 0:
		return fmt.Errorf("exit %d: %s", res.ExitCode, strings.TrimSpace(res.Stdout+" "+res.Stderr))
	}
	return nil
}

// replicaWatch is the leader's memory of each other data node's stream.
type replicaWatch struct {
	next time.Time
	// seen is, per node, the last look that showed it streaming (or the
	// first look of this term) and its flushed position then.
	seen map[string]replicaSeen
}

type replicaSeen struct {
	ok    time.Time
	flush postgres.LSN
}

// replicaStreamTick, on the leader, warns about a data node that has not
// streamed from this node for replicaStreamGrace.
func (a *Agent) replicaStreamTick(ctx context.Context, pc PatroniClient, v patroniView) {
	am := a.am
	now := a.now()
	if !v.asked || v.err != nil || !v.leader {
		am.mu.Lock()
		had := am.replicas.seen != nil
		am.replicas = replicaWatch{}
		am.mu.Unlock()
		if had {
			a.warn.clear(wAutoReplicaStream)
		}
		return
	}
	am.mu.Lock()
	due := !now.Before(am.replicas.next)
	if due {
		am.replicas.next = now.Add(replicaStreamEvery)
	}
	am.mu.Unlock()
	if !due {
		return
	}
	st, err := a.postgres().Status(ctx)
	if err != nil || !st.Running || st.InRecovery {
		return
	}
	var cl patroni.Cluster
	if pc != nil {
		cl, _ = a.autoRefreshCluster(ctx, pc, false)
	}
	am.mu.Lock()
	if am.replicas.seen == nil {
		am.replicas.seen = map[string]replicaSeen{}
	}
	var msgs []string
	for _, m := range a.cfg.Auto.Members {
		if m.Role != config.RoleData || m.NodeID == a.cfg.NodeID {
			continue
		}
		prev, known := am.replicas.seen[m.NodeID]
		r, ok := st.Replica(m.NodeID)
		why := replicaStreamWhy(r, ok, prev, known, replicaStreamGrace)
		switch {
		case !known:
			// The first look of this term counts as streaming: the grace
			// starts now.
			am.replicas.seen[m.NodeID] = replicaSeen{ok: now, flush: r.FlushLSN}
		case why == "":
			am.replicas.seen[m.NodeID] = replicaSeen{ok: now, flush: r.FlushLSN}
		case now.Sub(prev.ok) >= replicaStreamGrace:
			msgs = append(msgs, replicaStreamWarning(m.NodeID, why, prev.ok, r, ok, cl))
		}
	}
	am.mu.Unlock()
	if len(msgs) == 0 {
		a.warn.clear(wAutoReplicaStream)
		return
	}
	a.warn.set(wAutoReplicaStream, strings.Join(msgs, "; "))
}

// replicaStreamWhy says why the replica r (ok: connected) does not stream
// from this node, "" when it does: connected, in state streaming, answering
// within grace, and its flushed WAL moved since the last look or nothing is
// missing.
func replicaStreamWhy(r postgres.Replica, ok bool, prev replicaSeen, known bool, grace time.Duration) string {
	switch {
	case !ok:
		return "it has no replication connection to this node"
	case r.State != "streaming":
		return fmt.Sprintf("its replication connection is in state %q", r.State)
	case r.ReplyAge < 0 || r.ReplyAge > grace:
		return "it has not answered on its replication connection for " + durationOrUnknown(r.ReplyAge)
	case known && r.FlushLagBytes > 0 && r.FlushLSN <= prev.flush:
		return "its flushed WAL has not moved although this node wrote more"
	}
	return ""
}

func durationOrUnknown(d time.Duration) string {
	if d < 0 {
		return "an unknown time"
	}
	return d.Round(time.Second).String()
}

// replicaStreamWarning is the leader's warning about node.
func replicaStreamWarning(node, why string, since time.Time, r postgres.Replica, ok bool, cl patroni.Cluster) string {
	lacks := "an unknown amount of WAL"
	switch {
	case ok && r.FlushLagBytes >= 0:
		lacks = fmt.Sprintf("%d bytes of WAL", r.FlushLagBytes)
	default:
		if m, found := findMember(cl, node); found && m.LagBytes >= 0 {
			lacks = fmt.Sprintf("%d bytes of WAL by Patroni's view", m.LagBytes)
		}
	}
	return fmt.Sprintf("%s has not been seen streaming from this node since %s: %s. If this node is lost now, a failover to %s "+
		"loses what it lacks (%s). Its own `synha status` says why (runbook \"A replica cannot catch up\")",
		node, since.UTC().Format(time.RFC3339), why, node, lacks)
}
