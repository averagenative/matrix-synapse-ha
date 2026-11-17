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
	case s.Running:
		return fmt.Sprintf("running, not healthy (%d failed checks)%s", s.ConsecutiveFailures, prefixed(": ", s.LastError))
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
		return fmt.Sprintf("replica, %s, replayed %s%s", st, p.ReplayLSN, prefixed(", last transaction ", p.ReplayAge)+agoSuffix(p.ReplayAge))
	}
	return fmt.Sprintf("primary, writable, %s, WAL %s", p.Mode, p.CurrentLSN)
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
		fmt.Fprintf(&b, "UNREACHABLE (last contact %s)", when(p.LastContact))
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
