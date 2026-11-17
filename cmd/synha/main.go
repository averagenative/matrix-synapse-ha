// Command synha is the matrix-synapse-ha agent and operator CLI.
package main

import (
	"errors"
	"fmt"
	"os"

	"github.com/averagenative/matrix-synapse-ha/internal/cli"
)

func main() {
	err := cli.NewRootCommand().Execute()
	if err == nil {
		return
	}
	code := 1
	var ee *cli.ExitError
	if errors.As(err, &ee) {
		code = ee.Code
		if ee.Err == nil {
			os.Exit(code)
		}
	}
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(code)
}
