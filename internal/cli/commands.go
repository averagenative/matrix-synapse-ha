package cli

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
)

func (a *app) agentCommand() *cobra.Command {
	var logFormat, logLevel string
	cmd := &cobra.Command{
		Use:   "agent",
		Short: "Run the synha agent for this node",
		Long: "Run the long-running agent that owns this node: it starts and stops Synapse, drives Postgres " +
			"replication and file sync, and serves the peer API and the local control socket. Stopping the " +
			"agent leaves every container as it is.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := config.Load(a.configPath)
			if err != nil {
				return err
			}
			log, err := newLogger(cmd.ErrOrStderr(), logFormat, logLevel)
			if err != nil {
				return err
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			ag, err := agent.New(ctx, cfg, log)
			if err != nil {
				return err
			}
			return ag.Run(ctx)
		},
	}
	cmd.Flags().StringVar(&logFormat, "log-format", "text", "log format: text or json")
	cmd.Flags().StringVar(&logLevel, "log-level", "info", "log level: debug, info, warn or error")
	return cmd
}

func newLogger(w io.Writer, format, level string) (*slog.Logger, error) {
	var lv slog.Level
	if err := lv.UnmarshalText([]byte(level)); err != nil {
		return nil, fmt.Errorf("--log-level: %w", err)
	}
	opts := &slog.HandlerOptions{Level: lv}
	switch format {
	case "text":
		return slog.New(slog.NewTextHandler(w, opts)), nil
	case "json":
		return slog.New(slog.NewJSONHandler(w, opts)), nil
	}
	return nil, fmt.Errorf("--log-format %q must be text or json", format)
}

func (a *app) initCommand() *cobra.Command {
	var yes bool
	cmd := &cobra.Command{
		Use:   "init",
		Short: "Make this existing Synapse server the first cluster node",
		Long: "Check the containers and Postgres, prepare Postgres for replication, generate the cluster token, " +
			"and make this node the leader at epoch 1. Nothing changes if a check fails. If Postgres needs a " +
			"restart you are asked first, or pass --yes.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			var res agent.InitResult
			err := a.confirmed(cmd, []consent{{"confirm", "--yes", yes}}, func(set map[string]bool) error {
				return a.operation(cmd, agent.RouteInit, agent.InitRequest{Confirm: set["confirm"]}, &res)
			})
			if err != nil {
				return err
			}
			out := &printer{w: cmd.OutOrStdout()}
			out.f("Initialised %s: leader at epoch %d.\n", res.NodeID, res.Epoch)
			if len(res.Applied) > 0 {
				out.f("Applied Postgres settings: %s.\n", strings.Join(res.Applied, ", "))
			}
			if res.PostgresRestarted {
				out.f("Postgres was restarted.\n")
			}
			if res.SynapseRunning {
				out.f("Synapse is running under synha.\n")
			}
			out.warnings(res.Warnings)
			out.f("\nCluster token (keep it secret): %s\n\nOn the second node, run:\n  %s\n", res.Token, res.JoinCommand)
			return out.err
		},
	}
	cmd.Flags().BoolVar(&yes, "yes", false, "allow the Postgres restart without asking")
	return cmd
}

func (a *app) joinCommand() *cobra.Command {
	var peer, token string
	var overwrite bool
	cmd := &cobra.Command{
		Use:   "join",
		Short: "Add this node to a cluster as the standby",
		Long: "Register with the leader, copy its database, set up file sync, and make this node a streaming " +
			"standby. Nothing changes if the leader rejects the token. An existing database on this node is " +
			"replaced only after you confirm, or with --overwrite.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			tok, err := readToken(token)
			if err != nil {
				return err
			}
			if peer == "" {
				if cfg, err := config.Load(a.configPath); err == nil {
					peer = cfg.Peer.Address
				}
			}
			if peer == "" {
				return errors.New("--peer is required (or set peer.address in the configuration)")
			}
			var res agent.JoinResult
			err = a.confirmed(cmd, []consent{{"overwrite", "--overwrite", overwrite}}, func(set map[string]bool) error {
				return a.operation(cmd, agent.RouteJoin, agent.JoinRequest{Peer: peer, Token: tok, Overwrite: set["overwrite"]}, &res)
			})
			if err != nil {
				return err
			}
			out := &printer{w: cmd.OutOrStdout()}
			out.f("Joined: %s is a streaming standby of %s at epoch %d. Synapse is not running here.\n",
				res.NodeID, res.Leader, res.Epoch)
			out.warnings(res.Warnings)
			return out.err
		},
	}
	cmd.Flags().StringVar(&peer, "peer", "", "the leader's peer API address, host:port")
	cmd.Flags().StringVar(&token, "token", "", "the cluster token printed by init, or @file to read it from a file")
	cmd.Flags().BoolVar(&overwrite, "overwrite", false, "replace an existing database in this node's Postgres data directory")
	return cmd
}

// readToken takes a token or "@path".
func readToken(v string) (string, error) {
	if v == "" {
		return "", errors.New("--token is required")
	}
	if path, ok := strings.CutPrefix(v, "@"); ok {
		data, err := os.ReadFile(path)
		if err != nil {
			return "", fmt.Errorf("read token: %w", err)
		}
		v = string(data)
	}
	v = strings.TrimSpace(v)
	if v == "" {
		return "", errors.New("the token is empty")
	}
	return v, nil
}

func (a *app) switchoverCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "switchover",
		Short: "Hand leadership to the standby with no data loss",
		Long: "Run on the leader. Stops Synapse here, runs a final file sync, waits for the standby to replay " +
			"every transaction, and makes the standby the leader. If it fails before this node gives up " +
			"leadership, Synapse is restarted here.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			var res agent.SwitchoverResult
			if err := a.operation(cmd, agent.RouteSwitchover, agent.SwitchoverRequest{}, &res); err != nil {
				return err
			}
			out := &printer{w: cmd.OutOrStdout()}
			out.f("Switched over: %s is leader at epoch %d; %s is a streaming standby (final WAL position %s).\n",
				res.NewLeader, res.Epoch, res.OldLeader, res.FinalLSN)
			out.warnings(res.Warnings)
			return out.err
		},
	}
}

func (a *app) promoteCommand() *cobra.Command {
	var down, yes bool
	cmd := &cobra.Command{
		Use:   "promote",
		Short: "Make this node the leader (manual failover)",
		Long: "Shows the replication lag and asks for confirmation (or pass --yes). If the old leader can be " +
			"reached it is stopped first, and only an up-to-date streaming replica may take over from it; for a " +
			"planned move use `synha switchover`, which also copies the latest files. If the old leader cannot " +
			"be reached you must confirm that it is down (interactively, or with --confirm-old-leader-down, " +
			"which is also the confirmation); if it is in fact running, both nodes serve until it reconnects.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			var res agent.PromoteResult
			consents := []consent{
				{"confirm", "--yes", yes},
				{"confirm_old_leader_down", "--confirm-old-leader-down", down},
			}
			err := a.confirmed(cmd, consents, func(set map[string]bool) error {
				return a.operation(cmd, agent.RoutePromote, agent.PromoteRequest{
					Confirm: set["confirm"], ConfirmOldLeaderDown: set["confirm_old_leader_down"]}, &res)
			})
			if err != nil {
				return err
			}
			out := &printer{w: cmd.OutOrStdout()}
			if res.NothingToDo {
				out.f("%s\n", res.Message)
				return out.err
			}
			out.f("Promoted: %s is leader at epoch %d (old leader: %s).\n", res.NodeID, res.Epoch, res.OldLeader)
			if res.LastContact != nil {
				out.f("Last contact with the old leader: %s.\n", res.LastContact.UTC().Format(time.RFC3339))
			}
			if res.LagBytesAtLastContact >= 0 {
				out.f("Lag at last contact: %d bytes.\n", res.LagBytesAtLastContact)
			}
			if res.ReplayAge != "" {
				out.f("Last replayed transaction was %s old.\n", res.ReplayAge)
			}
			if res.PeerNeedsRejoin {
				out.f("The old leader does not follow by itself: run `synha rejoin` on it to make it a standby.\n")
			}
			if !res.SynapseRunning {
				out.f("Synapse is not running yet; see `synha status`.\n")
			}
			out.warnings(res.Warnings)
			return out.err
		},
	}
	cmd.Flags().BoolVar(&yes, "yes", false, "promote without asking, after the lag check")
	cmd.Flags().BoolVar(&down, "confirm-old-leader-down", false, "state that the old leader is not running, when it cannot be reached")
	return cmd
}

func (a *app) rejoinCommand() *cobra.Command {
	var yes bool
	cmd := &cobra.Command{
		Use:   "rejoin",
		Short: "Bring this former leader back as a standby",
		Long: "Makes this node a streaming standby of the current leader. Database changes here that the leader " +
			"does not have are discarded; you are asked first, or pass --yes.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			var res agent.RejoinResult
			err := a.confirmed(cmd, []consent{{"confirm", "--yes", yes}}, func(set map[string]bool) error {
				return a.operation(cmd, agent.RouteRejoin, agent.RejoinRequest{Confirm: set["confirm"]}, &res)
			})
			if err != nil {
				return err
			}
			out := &printer{w: cmd.OutOrStdout()}
			out.f("Rejoined as a streaming standby of %s at epoch %d (method: %s).\n", res.Leader, res.Epoch, res.Method)
			out.warnings(res.Warnings)
			return out.err
		},
	}
	cmd.Flags().BoolVar(&yes, "yes", false, "discard local changes the leader does not have without asking")
	return cmd
}

func (a *app) startCommand() *cobra.Command {
	var force bool
	cmd := &cobra.Command{
		Use:   "start",
		Short: "Start Synapse on a leader that is waiting for confirmation",
		Long: "A leader that restarts while its peer is unreachable keeps Synapse down until it can confirm no " +
			"other node was promoted. start --force bypasses that check; it is logged. It never overrides " +
			"evidence of a higher epoch.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			var res agent.StartResult
			err := a.confirmed(cmd, []consent{{"force", "--force", force}}, func(set map[string]bool) error {
				return a.operation(cmd, agent.RouteStart, agent.StartRequest{Force: set["force"]}, &res)
			})
			if err != nil {
				return err
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "Started without confirmation (recorded in the agent log): %s.\n", res.Message)
			return err
		},
	}
	cmd.Flags().BoolVar(&force, "force", false, "bypass start confirmation")
	return cmd
}

// printer writes command output and keeps the first write error.
type printer struct {
	w   io.Writer
	err error
}

func (p *printer) f(format string, args ...any) {
	if p.err == nil {
		_, p.err = fmt.Fprintf(p.w, format, args...)
	}
}

func (p *printer) warnings(ws []string) {
	for _, s := range ws {
		p.f("warning: %s\n", s)
	}
}
