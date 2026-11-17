// Command synha is the matrix-synapse-ha agent and operator CLI.
package main

import (
	"fmt"
	"os"

	"github.com/averagenative/matrix-synapse-ha/internal/cli"
)

func main() {
	if err := cli.NewRootCommand().Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
