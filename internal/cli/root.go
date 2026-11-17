// Package cli defines the synha command tree.
package cli

import (
	"fmt"

	"github.com/spf13/cobra"

	"github.com/averagenative/matrix-synapse-ha/internal/version"
)

// DefaultConfigPath is where the node configuration is read from unless
// --config is given.
const DefaultConfigPath = "/etc/synha/config.yaml"

// NewRootCommand builds the synha command tree.
func NewRootCommand() *cobra.Command {
	var configPath string

	root := &cobra.Command{
		Use:           "synha",
		Short:         "High availability and failover for Matrix Synapse",
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.PersistentFlags().StringVar(&configPath, "config", DefaultConfigPath, "path to the node configuration file")

	root.AddCommand(newVersionCommand())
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
