// Package cli defines the synha command tree.
package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/spf13/cobra"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/version"
)

// DefaultConfigPath is where the node configuration is read from unless
// --config is given.
const DefaultConfigPath = "/etc/synha/config.yaml"

const (
	// operationTimeout bounds waiting for an operation; a base backup of a
	// large database takes hours.
	operationTimeout = 24 * time.Hour
	statusTimeout    = 30 * time.Second
)

// options are what tests replace.
type options struct {
	interactive func(io.Reader) bool
}

// app is the state shared by the commands.
type app struct {
	opts       options
	configPath string
	socket     string
}

// NewRootCommand builds the synha command tree.
func NewRootCommand() *cobra.Command {
	return newRoot(options{interactive: isTerminal})
}

func newRoot(opts options) *cobra.Command {
	a := &app{opts: opts}
	root := &cobra.Command{
		Use:           "synha",
		Short:         "High availability and failover for Matrix Synapse",
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.PersistentFlags().StringVar(&a.configPath, "config", DefaultConfigPath, "path to the node configuration file")
	root.PersistentFlags().StringVar(&a.socket, "socket", "", "control socket of the local agent (default: listen.control from the configuration)")

	root.AddCommand(
		newVersionCommand(),
		a.agentCommand(),
		a.initCommand(),
		a.joinCommand(),
		a.statusCommand(),
		a.switchoverCommand(),
		a.promoteCommand(),
		a.rejoinCommand(),
		a.startCommand(),
		a.autoCommand(),
		a.witnessCommand(),
	)
	return root
}

func newVersionCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print the synha version",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			_, err := fmt.Fprintf(cmd.OutOrStdout(), "synha %s (%s)\n", version.Version, version.Commit)
			return err
		},
	}
}

// --- talking to the agent ----------------------------------------------------------

// confirmationNeeded is the agent asking for consent before acting. field
// is the request field that gives it.
type confirmationNeeded struct{ prompt, field string }

func (e *confirmationNeeded) Error() string { return "confirmation required: " + e.prompt }

func (a *app) socketPath() (string, error) {
	if a.socket != "" {
		return a.socket, nil
	}
	cfg, err := config.Load(a.configPath)
	if err != nil {
		return "", fmt.Errorf("find the agent's control socket: %w (or pass --socket)", err)
	}
	return cfg.Listen.Control, nil
}

// call sends one control request and translates the answer.
func (a *app) call(ctx context.Context, method, route string, timeout time.Duration, in, out any) error {
	path, err := a.socketPath()
	if err != nil {
		return err
	}
	err = api.NewUnixClientTimeout(path, timeout).Do(ctx, method, route, in, out)
	if err == nil {
		return nil
	}
	var he *api.Error
	switch {
	case errors.As(err, &he) && he.Status == agent.StatusConfirmationRequired:
		return &confirmationNeeded{prompt: he.Message, field: he.Code}
	case errors.As(err, &he):
		return errors.New(he.Message)
	case api.IsUnreachable(err):
		return fmt.Errorf("cannot reach the local agent at %s: %w; is `synha agent` running?", path, err)
	}
	return err
}

func (a *app) operation(cmd *cobra.Command, route string, in, out any) error {
	return a.call(cmd.Context(), http.MethodPost, route, operationTimeout, in, out)
}

// consent is one way a command can confirm: a request field and the flag
// that sets it.
type consent struct {
	field string // JSON name of the request field
	flag  string
	given bool
}

// confirmed sends the request with the confirmations the flags gave. Each
// time the agent asks for one more, naming the request field, the operator
// is asked (only on a terminal) and the request is sent again with it. A
// confirmation is never assumed: without a terminal the command fails and
// names the flag.
func (a *app) confirmed(cmd *cobra.Command, consents []consent, send func(set map[string]bool) error) error {
	set := map[string]bool{}
	for _, c := range consents {
		if c.given {
			set[c.field] = true
		}
	}
	for {
		err := send(set)
		var need *confirmationNeeded
		if !errors.As(err, &need) {
			return err
		}
		field := need.field
		if field == "" && len(consents) > 0 {
			field = consents[0].field // an agent that does not say which
		}
		var c *consent
		for i := range consents {
			if consents[i].field == field {
				c = &consents[i]
			}
		}
		switch {
		case c == nil:
			return fmt.Errorf("the agent asks for a confirmation (%q) this command cannot give: %s", field, need.prompt)
		case set[field]:
			return fmt.Errorf("the agent still asks for confirmation: %s", need.prompt)
		}
		in := cmd.InOrStdin()
		if err := (Confirmer{In: in, Out: cmd.ErrOrStderr(), Interactive: a.opts.interactive(in)}).Confirm(need.prompt, c.flag); err != nil {
			return err
		}
		set[field] = true
	}
}
