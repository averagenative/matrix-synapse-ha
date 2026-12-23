package cli

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

// TestMain keeps the tests off the host's container engine. Without it,
// synapseStartGate (`auto init`, `auto join`, `auto check`) asks whatever
// engine the host runs: on a machine with Docker, such as GitHub's runners,
// it finds no container "synapse" and refuses, and the result depends on the
// machine. With no engine, the commands warn that the gate was not checked,
// which is what the tests expect; a test about the gate itself sets
// discoverEngine to a fake engine (start_gate_test.go).
func TestMain(m *testing.M) {
	discoverEngine = func(context.Context, string, string) (engine.Engine, error) {
		return nil, errors.New("the tests use no container engine (internal/cli TestMain)")
	}
	os.Exit(m.Run())
}
