package cli

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/spf13/cobra"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
)

// `synha auto ensure-roles` sets the roles Patroni uses in this node's
// running primary to the passwords in secrets.yaml. `auto init` and
// `auto join` do that for the rewind role when Postgres runs while they run;
// this command is for when it did not (Postgres was stopped), and for a
// cluster that is started over with its data kept, where `auto init` made a
// new rewind password.

func (a *app) autoEnsureRolesCommand() *cobra.Command {
	var replication, yes bool
	cmd := &cobra.Command{
		Use:   "ensure-roles",
		Short: "Set the rewind (and replication) role in this node's running primary to synha's passwords",
		Long: "Run on a data node whose Postgres runs as a primary (manual mode, or the plain Postgres image). Creates " +
			"or updates the pg_rewind role with the password in secrets.yaml and the four function grants pg_rewind " +
			"needs. With --replication it also sets the replication role's password, which changes the password a " +
			"standby that streams now uses, so it asks first. Passwords are sent as SCRAM verifiers only. Then it " +
			"checks both roles as `synha auto bootstrap adopt` does.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, _, err := a.loadAuto(config.RoleData)
			if err != nil {
				return err
			}
			secrets, err := auto.LoadSecrets(cfg.Auto.Dir)
			if err != nil {
				return fmt.Errorf("this node has no cluster secrets (%w): run `synha auto init` or `synha auto join` first", err)
			}
			if replication && !yes {
				in := cmd.InOrStdin()
				c := Confirmer{In: in, Out: cmd.ErrOrStderr(), Interactive: a.opts.interactive(in)}
				if err := c.Confirm(fmt.Sprintf("This sets the password of the replication role %s to the one in secrets.yaml. "+
					"A standby that streams with another password loses its connection until it uses the new one. Continue?",
					cfg.Postgres.ReplicationUser), "--yes"); err != nil {
					return err
				}
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), 2*time.Minute)
			defer cancel()
			pg, state, err := agent.OpenLocalPostgres(ctx, cfg, secrets)
			switch {
			case err != nil:
				return err
			case state != agent.LocalPostgresRunning:
				return fmt.Errorf("this node's Postgres container is %s: start the primary first (with the plain Postgres image "+
					"if it is not under Patroni yet)", state)
			}
			defer pg.Close()
			inRecovery, err := pg.InRecovery(ctx)
			if err != nil {
				return fmt.Errorf("ask this node's Postgres: %w", err)
			}
			if inRecovery {
				return errors.New("this node's Postgres is a replica: roles are set on the primary and reach the replica by replication")
			}
			out := &printer{w: cmd.OutOrStdout()}
			if err := pg.EnsureRewindRole(ctx, secrets.RewindUser, secrets.RewindPassword); err != nil {
				return err
			}
			out.f("Set the %s role, with the grants pg_rewind needs.\n", secrets.RewindUser)
			if replication {
				if err := pg.EnsureReplicationRole(ctx); err != nil {
					return err
				}
				out.f("Set the password of the replication role %s.\n", cfg.Postgres.ReplicationUser)
			}
			in, _, err := agent.InspectLocalPostgres(ctx, cfg, secrets)
			if err != nil {
				return fmt.Errorf("check the roles: %w", err)
			}
			if problems := in.Problems(cfg, secrets); len(problems) > 0 {
				out.f("Still not ready for Patroni:\n")
				for _, p := range problems {
					out.f("  - %s\n", p)
				}
				if out.err != nil {
					return out.err
				}
				return &ExitError{Code: 1}
			}
			out.f("Both roles log in with the passwords in %s.\n", auto.FileSecrets)
			return out.err
		},
	}
	cmd.Flags().BoolVar(&replication, "replication", false, "also set the replication role's password (asks first)")
	cmd.Flags().BoolVar(&yes, "yes", false, "do not ask for confirmation")
	return cmd
}
