package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/synapse"
)

// Exit codes of synha status.
const (
	exitUnhealthy = 1
	exitNoStatus  = 2
)

func (a *app) statusCommand() *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "status",
		Short: "Show the state of this node and its peer",
		Long: "Shows role, epoch, fencing, Synapse, Postgres and replication, file sync, traffic and every active " +
			"warning, for this node and for the peer when it can be reached. Exits 0 when this node is doing " +
			"what its role requires, 1 when it is not, and 2 when the agent could not be asked.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			var rep agent.StatusReport
			if err := a.call(cmd.Context(), http.MethodGet, agent.RouteStatus, statusTimeout, nil, &rep); err != nil {
				return &ExitError{Code: exitNoStatus, Err: err}
			}
			a.addAutoHealth(cmd.Context(), &rep)
			out := cmd.OutOrStdout()
			var err error
			if asJSON {
				enc := json.NewEncoder(out)
				enc.SetIndent("", "  ")
				err = enc.Encode(rep)
			} else {
				err = renderStatus(out, rep)
			}
			if err != nil {
				return err
			}
			if !rep.Healthy {
				return &ExitError{Code: exitUnhealthy}
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "print one JSON document")
	return cmd
}

// renderStatus prints the report as aligned label/value lines.
func renderStatus(w io.Writer, r agent.StatusReport) error {
	if r.Auto != nil {
		return renderAutoStatus(w, r)
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	line := func(label, format string, args ...any) {
		_, _ = fmt.Fprintf(tw, "%s\t%s\n", label, fmt.Sprintf(format, args...))
	}
	n := r.Node
	health := "healthy"
	if !r.Healthy {
		health = "UNHEALTHY"
	}
	line("Node", "%s  %s  epoch %d  %s", n.NodeID, n.Role, n.Epoch, health)
	if n.StateError != "" {
		line("State", "unusable: %s", n.StateError)
	}
	if r.Operation != "" {
		line("Operation", "%s in progress", r.Operation)
	}
	if n.Fence.Check != "" {
		f := "passed"
		if !n.Fence.Passed {
			f = "NOT PASSED"
		}
		extra := ""
		if n.Fence.Forced {
			extra = ", forced by the operator"
		} else if n.Fence.Unconfirmed {
			extra = ", unconfirmed"
		}
		line("Fence", "%s (%s check%s)%s", f, n.Fence.Check, extra, prefixed(": ", n.Fence.Reason))
	}
	line("Synapse", "%s", synapseLine(n.Synapse))
	line("Postgres", "%s", postgresLine(n.Postgres))
	if d := n.Postgres.Disk; d != nil {
		line("Data volume", "%s", diskLine(d))
	}
	for _, rep := range n.Postgres.Replicas {
		line("", "replica %s: %s, %s, %d bytes behind", rep.Name, rep.State, rep.SyncState, rep.LagBytes)
	}
	for _, s := range n.Postgres.Slots {
		act := "inactive"
		if s.Active {
			act = "active"
		}
		line("", "slot %s: %s, retains %d bytes%s", s.Name, act, s.RetainedBytes, prefixed(", wal ", s.WALStatus))
	}
	line("Sync", "%s", syncLine(n.Sync))
	ann := "not announced"
	if n.Traffic.Announced {
		ann = "announced"
	}
	line("Traffic", "%s backend, %s", n.Traffic.Backend, ann)
	root := ""
	if n.Engine.Rootless {
		root = ", rootless"
	}
	line("Engine", "%s %s at %s%s", n.Engine.Kind, n.Engine.Version, n.Engine.Socket, root)
	if r.Peer == nil {
		line("Peer", "none has joined")
	} else {
		line("Peer", "%s", peerLine(r.Peer))
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	var b strings.Builder
	if len(r.Problems) > 0 {
		b.WriteString("\nProblems:\n")
		for _, p := range r.Problems {
			b.WriteString("  - " + p + "\n")
		}
	}
	if len(r.Warnings) > 0 {
		b.WriteString("\nWarnings:\n")
		for _, wn := range r.Warnings {
			fmt.Fprintf(&b, "  - %s (since %s)\n", wn.Message, wn.Since.UTC().Format(time.RFC3339))
		}
	}
	_, err := io.WriteString(w, b.String())
	return err
}

func prefixed(prefix, v string) string {
	if v == "" {
		return ""
	}
	return prefix + v
}

func synapseLine(s agent.SynapseStatus) string {
	switch {
	case !s.Found:
		return "container not found" + prefixed(": ", s.LastError)
	case s.Misconfigured != "":
		return "MISCONFIGURED: " + s.Misconfigured
	case s.Running && s.Healthy:
		return fmt.Sprintf("running, healthy (restarts %d)", s.Restarts)
	case s.Running && s.Routable:
		return fmt.Sprintf("running, last health probe failed (%d of %d before a restart), still routable%s",
			s.FailedProbes, s.FailureLimit, prefixed(": ", s.LastError))
	case s.Running:
		return fmt.Sprintf("running, not healthy (%d failed checks)%s", s.ConsecutiveFailures, prefixed(": ", s.LastError))
	case !s.NextStart.IsZero():
		// D54: the start back-off holds the next start.
		return fmt.Sprintf("stopped, start BACKING OFF after %s (last: %s); next start at %s",
			synapse.FailedStarts(s.StartFailures), s.StartFailure, s.NextStart.UTC().Format(time.RFC3339))
	}
	return "stopped" + prefixed(": ", s.Reason)
}

func postgresLine(p agent.PostgresStatus) string {
	switch {
	case p.Error != "":
		return "status unknown: " + p.Error
	case !p.Running:
		return "stopped"
	case p.InRecovery:
		st := "not streaming"
		if p.Streaming {
			st = "streaming"
		}
		if p.StreamingNote != "" {
			st += " (" + p.StreamingNote + ")"
		}
		return fmt.Sprintf("replica, %s, replayed %s%s", st, p.ReplayLSN, prefixed(", last transaction ", p.ReplayAge)+agoSuffix(p.ReplayAge))
	}
	if d := p.Disk; d != nil && d.WriteError != "" {
		// Postgres still runs as a primary, but cannot grow a table: do not
		// call it writable (D37).
		return fmt.Sprintf("primary, WRITES FAIL (the data volume refuses new blocks), %s, WAL %s", p.Mode, p.CurrentLSN)
	}
	return fmt.Sprintf("primary, writable, %s, WAL %s", p.Mode, p.CurrentLSN)
}

// diskLine is the Postgres data volume as the agent last saw it.
func diskLine(d *api.DataVolume) string {
	s := fmt.Sprintf("%s of %s free", agent.ByteSize(d.AvailBytes), agent.ByteSize(d.SizeBytes))
	if d.WriteError != "" {
		s += ", TEST WRITE FAILED: " + d.WriteError
	}
	if d.AgeSeconds > 60 {
		s += fmt.Sprintf(" (seen %.0fs ago)", d.AgeSeconds)
	}
	return s
}

func agoSuffix(s string) string {
	if s == "" {
		return ""
	}
	return " ago"
}

func syncLine(s agent.SyncStatus) string {
	state := "active"
	if !s.Active {
		state = "inactive" + prefixed(": ", s.Inactive)
	}
	out := state + prefixed(" -> ", s.Target)
	out += "; config " + when(s.LastConfigSuccess) + ", media " + when(s.LastMediaSuccess)
	if s.LastError != "" {
		out += "; last error " + when(s.LastErrorAt) + ": " + s.LastError
	}
	return out
}

func when(t time.Time) string {
	if t.IsZero() {
		return "never"
	}
	return t.UTC().Format(time.RFC3339)
}

func peerLine(p *agent.PeerStatus) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s at %s: ", p.NodeID, p.Address)
	if !p.Reachable {
		b.WriteString("UNREACHABLE (")
		if p.NoAnswerWithin != "" {
			fmt.Fprintf(&b, "no answer within %s; ", p.NoAnswerWithin)
		}
		fmt.Fprintf(&b, "last contact %s)", when(p.LastContact))
		if p.State != nil {
			fmt.Fprintf(&b, "; last known %s at epoch %d", p.State.Role, p.State.Epoch)
		}
		return b.String()
	}
	s := p.State
	fmt.Fprintf(&b, "%s at epoch %d, %s, %s", s.Role, s.Epoch, peerSynapse(s), peerPostgres(s))
	if !s.Healthy {
		b.WriteString(", UNHEALTHY")
	}
	if len(s.Warnings) > 0 {
		fmt.Fprintf(&b, ", %d warning(s): %s", len(s.Warnings), strings.Join(s.Warnings, "; "))
	}
	return b.String()
}

func peerSynapse(s *api.NodeState) string {
	switch {
	case s.SynapseRunning && s.SynapseHealthy:
		return "Synapse running"
	case s.SynapseRunning:
		return "Synapse running but unhealthy"
	}
	return "Synapse stopped"
}

func peerPostgres(s *api.NodeState) string {
	switch {
	case !s.PostgresRunning:
		return "Postgres stopped"
	case s.PostgresInRecovery && s.Streaming:
		return "Postgres replica streaming at " + s.WALPosition
	case s.PostgresInRecovery:
		return "Postgres replica NOT streaming"
	}
	return "Postgres primary at " + s.WALPosition
}

// renderAutoStatus prints the report of a node in auto or witness mode.
func renderAutoStatus(w io.Writer, r agent.StatusReport) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	line := func(label, format string, args ...any) {
		_, _ = fmt.Fprintf(tw, "%s\t%s\n", label, fmt.Sprintf(format, args...))
	}
	n, as := r.Node, r.Auto
	witness := as.Mode == "witness"
	health := "healthy"
	if !r.Healthy {
		health = "UNHEALTHY"
	}
	line("Node", "%s  %s  epoch %d  %s", n.NodeID, n.Role, n.Epoch, health)
	line("Mode", "%s, cluster %s", as.Mode, as.Cluster)
	if r.Operation != "" {
		line("Operation", "%s in progress", r.Operation)
	}
	if as.MaterialError != "" {
		line("Material", "NOT USABLE: %s", as.MaterialError)
	}
	if e := as.Epoch; e != nil {
		if e.Confirmed {
			line("Epoch", "%d, confirmed in the store", e.Epoch)
		} else {
			line("Epoch", "not confirmed%s (a new claim takes epoch %d or higher)", prefixed(": ", e.Reason), e.Floor+1)
		}
	}
	if !witness {
		line("Synapse", "%s", synapseLine(n.Synapse))
		line("Postgres", "%s", postgresLine(n.Postgres))
		if d := n.Postgres.Disk; d != nil {
			line("Data volume", "%s", diskLine(d))
		}
		if p := as.Patroni; p != nil {
			line("Patroni", "%s", patroniLine(p))
			for _, m := range p.Members {
				line("", "%s", patroniMemberLine(m))
			}
			if p.ClusterError != "" {
				line("", "cluster view unavailable: %s", p.ClusterError)
			}
		}
	}
	switch {
	case as.LockHolderError != "":
		line("Lock", "unknown: %s", as.LockHolderError)
	case as.LockHolder != "":
		line("Lock", "held by %s", as.LockHolder)
	case as.Quorum != nil:
		line("Lock", "held by no member")
	}
	switch {
	case as.LeaderRecordError != "":
		line("Record", "unreadable: %s", as.LeaderRecordError)
	case as.LeaderRecord != nil && as.LeaderRecord.Released:
		line("Record", "%s at epoch %d, released (its Synapse is stopped)", as.LeaderRecord.Node, as.LeaderRecord.Epoch)
	case as.LeaderRecord != nil:
		line("Record", "%s at epoch %d", as.LeaderRecord.Node, as.LeaderRecord.Epoch)
	case as.Quorum != nil:
		line("Record", "none yet")
	}
	if l := as.Lease; l != nil && !witness {
		line("Lease", "%s", leaseLine(l))
	}
	if r := as.StoreReads; r != nil && !witness && r.Reads > 0 {
		line("Store reads", "%s", storeReadsLine(r))
	}
	if f := as.Fence; f != nil && !witness {
		line("Fencing", "%s", fenceLine(f))
	}
	if rj := as.Rejoin; rj != nil && !witness {
		line("Rejoin", "%s", rejoinLine(rj))
	}
	if pc := as.PatroniConfig; pc != nil && !witness {
		switch {
		case pc.Error != "":
			line("Patroni cfg", "unreadable: %s", pc.Error)
		case len(pc.Differences) > 0:
			line("Patroni cfg", "DIFFERS from this node's configuration (see problems)")
		default:
			line("Patroni cfg", "matches this node's configuration%s", map[bool]string{true: ", PAUSED"}[pc.Paused])
		}
	}
	if as.PromotionWithheld != "" {
		line("Promotion", "WITHHELD (see warnings)")
	}
	if tl := as.Timeline; tl != nil && tl.Standoff != nil && !witness {
		line("Standoff", "%s", standoffLine(tl.Standoff))
	}
	if q := as.Quorum; q != nil {
		if q.HasQuorum {
			line("etcd", "quorum, %d of %d members healthy, tolerates %d more failure(s)", q.Healthy, q.Total, q.Tolerates)
		} else {
			line("etcd", "NO QUORUM, %d of %d members healthy", q.Healthy, q.Total)
		}
		for _, m := range as.Etcd {
			line("", "%s", etcdMemberLine(m))
		}
		if l := as.EtcdLeader; l != nil {
			line("", "%s", etcdLeaderLine(l))
		}
	}
	if !witness {
		line("Sync", "%s", syncLine(n.Sync))
		ann := "not announced"
		if n.Traffic.Announced {
			ann = "announced"
		}
		line("Traffic", "%s backend, %s", n.Traffic.Backend, ann)
		root := ""
		if n.Engine.Rootless {
			root = ", rootless"
		}
		line("Engine", "%s %s at %s%s", n.Engine.Kind, n.Engine.Version, n.Engine.Socket, root)
		if r.Peer != nil {
			line("Peer", "%s", peerLine(r.Peer))
		}
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	var b strings.Builder
	if len(r.Problems) > 0 {
		b.WriteString("\nProblems:\n")
		for _, p := range r.Problems {
			b.WriteString("  - " + p + "\n")
		}
	}
	if len(r.Warnings) > 0 {
		b.WriteString("\nWarnings:\n")
		for _, wn := range r.Warnings {
			fmt.Fprintf(&b, "  - %s (since %s)\n", wn.Message, wn.Since.UTC().Format(time.RFC3339))
		}
	}
	_, err := io.WriteString(w, b.String())
	return err
}

func leaseLine(l *agent.LeaseStatus) string {
	switch {
	case l.Epoch == 0:
		return "none (this node does not serve)" + prefixed("; ended: ", l.Revoked)
	case l.WaitLeft != "":
		return fmt.Sprintf("epoch %d, WAITING %s more before Synapse may start (the previous leader did not release the record)",
			l.Epoch, l.WaitLeft)
	case l.Valid:
		return fmt.Sprintf("epoch %d, confirmed %s ago; Synapse is stopped in %s unless confirmed again (lease %s)",
			l.Epoch, l.ConfirmedAgo, l.StopIn, l.Length)
	case l.Revoked != "":
		return fmt.Sprintf("epoch %d, ENDED: %s", l.Epoch, l.Revoked)
	}
	return fmt.Sprintf("epoch %d, ENDED: last confirmed %s ago (lease %s)", l.Epoch, l.ConfirmedAgo, l.Length)
}

// rejoinLine is a `synha rejoin` that has not completed.
func rejoinLine(rj *agent.RejoinStatus) string {
	out := "began " + rj.Began.UTC().Format(time.RFC3339)
	switch {
	case rj.Reinitialized.IsZero():
		return out + "; Patroni has not accepted the reinitialization yet"
	case rj.Stalled:
		return out + "; Patroni copies the leader's database since " + rj.Reinitialized.UTC().Format(time.RFC3339) +
			": STALLED (see problems)"
	}
	return out + "; Patroni copies the leader's database since " + rj.Reinitialized.UTC().Format(time.RFC3339)
}

// standoffLine is the agent's watch for the WAL position standoff (D53).
func standoffLine(s *agent.StandoffStatus) string {
	var parts []string
	if !s.Since.IsZero() {
		p := "no member has held the leader lock since " + s.Since.UTC().Format(time.RFC3339) +
			"; the agent asks Patroni for a failover to this node from " + s.Due.UTC().Format(time.RFC3339)
		if s.Blocked != "" {
			p += ", NOT NOW: " + s.Blocked
		}
		parts = append(parts, p)
	}
	if a := s.Asked; a != nil {
		parts = append(parts, fmt.Sprintf("asked Patroni for a failover to this node at %s, after %ds without a leader (D53): %s",
			a.At.UTC().Format(time.RFC3339), a.LeaderlessSeconds, a.Result))
	}
	return strings.Join(parts, "; ")
}

func fenceLine(f *agent.PostgresFenceStatus) string {
	var out string
	switch {
	case !f.Enabled:
		out = "agent watchdog OFF (auto.fence_postgres)"
	case f.Armed:
		out = "agent watchdog armed"
	default:
		out = "agent watchdog on, not armed (this node has not held the lock)"
	}
	if f.LockDeadlineIn != "" {
		out += ", lock ends in " + f.LockDeadlineIn + " unless renewed"
	}
	if f.Kills > 0 {
		out += fmt.Sprintf(", KILLED Postgres %d time(s), last %s: %s", f.Kills, f.LastKill.UTC().Format(time.RFC3339), f.LastKillReason)
	}
	if f.ShutdownCuts > 0 {
		out += fmt.Sprintf(", cut Patroni's shutdown short %d time(s), last %s: %s", f.ShutdownCuts,
			f.LastShutdownCut.UTC().Format(time.RFC3339), f.LastShutdownCutReason)
	}
	out += "; Patroni watchdog " + orUnknown(f.PatroniWatchdog)
	if f.PatroniWatchdogFailed {
		out += " (FAILED: the device is unhealthy)"
	}
	return out
}

func patroniLine(p *agent.PatroniStatus) string {
	if !p.Reachable {
		return "UNREACHABLE at " + p.URL + prefixed(": ", p.Error)
	}
	out := fmt.Sprintf("%s, %s, timeline %d", orUnknown(p.Role), orUnknown(p.State), p.Timeline)
	switch {
	case p.LockHoldingPrimary:
		out += ", holds the leader lock"
	case p.HoldsLock:
		out += ", holds the leader lock but is not a running primary"
	}
	if p.Paused {
		out += ", PAUSED"
	}
	if p.PendingRestart {
		out += ", restart pending"
	}
	return out
}

func patroniMemberLine(m agent.PatroniMemberStatus) string {
	out := fmt.Sprintf("member %s: %s, %s", m.Name, orUnknown(m.Role), orUnknown(m.State))
	if m.Timeline > 0 {
		out += fmt.Sprintf(", timeline %d", m.Timeline)
	}
	if m.Role != "leader" {
		if m.LagBytes >= 0 {
			out += fmt.Sprintf(", %d bytes behind", m.LagBytes)
		} else {
			out += ", lag unknown"
		}
	}
	return out
}

func etcdMemberLine(m agent.EtcdMemberStatus) string {
	name := m.Endpoint
	if m.Member != "" {
		name = m.Member + " " + m.Endpoint
	}
	if !m.Reachable {
		return name + ": UNREACHABLE" + prefixed(": ", m.Error)
	}
	out := name + ": healthy"
	if m.Leader {
		out += ", etcd leader"
	}
	return out + prefixed(", version ", m.Version)
}

// etcdLeaderLine says where etcd's leadership is and what this node's
// placement (D43) makes of it.
func etcdLeaderLine(l *agent.EtcdLeaderStatus) string {
	out := "leadership: no member that answers leads"
	if l.Member != "" {
		out = "leadership: " + l.Member + "'s member"
	}
	if l.Term > 0 {
		out += fmt.Sprintf(" (term %d)", l.Term)
	}
	switch l.Placement {
	case "":
	case "off":
		out += "; placement off (auto.etcd.place_leader)"
	case "not serving":
		out += "; placed by the serving node"
	default:
		if l.Choice != "" {
			out += "; kept on the " + l.Choice + " node's member"
		}
		out += "; " + l.Placement + prefixed(": ", l.Why)
	}
	return out
}

func orUnknown(s string) string {
	if s == "" {
		return "unknown"
	}
	return s
}

// storeReadsLine is the agent's reads of the store in the last minute.
func storeReadsLine(r *agent.StoreReadStatus) string {
	out := fmt.Sprintf("%d in the last minute", r.Reads)
	if r.Max != "" {
		out += fmt.Sprintf(", the longest %s, the last %s", r.Max, r.Last)
	}
	if r.Failed > 0 {
		out += fmt.Sprintf(", %d FAILED", r.Failed)
	}
	out += fmt.Sprintf(" (a read may take %s)", r.Budget)
	if r.LongestGap != "" && r.StopAfter != "" {
		out += fmt.Sprintf("; the lease went up to %s without a renewal (Synapse stops at %s)", r.LongestGap, r.StopAfter)
	}
	if r.Slow {
		out += "; SLOW (see warnings)"
	}
	return out
}
