package cli

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

// startGateTimeout bounds the look at the Synapse container.
const startGateTimeout = 20 * time.Second

// errNoEngine marks a start gate that could not be checked because no
// container engine answers here.
var errNoEngine = errors.New("no container engine reachable from here")

// synapseStartGate inspects the local Synapse container's start gate (design
// D33): "" when it runs synha's gate with the start token directory mounted
// read-only.
func synapseStartGate(ctx context.Context, cfg config.Config) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, startGateTimeout)
	defer cancel()
	eng, err := engine.Discover(ctx, cfg.Runtime.Engine, cfg.Runtime.Socket)
	if err != nil {
		return "", fmt.Errorf("%w: %w", errNoEngine, err)
	}
	return agent.LocalSynapseStartGate(ctx, eng, engine.Ref{Name: cfg.Synapse.Container, Label: cfg.Synapse.Label},
		cfg.Synapse.StartTokenDir)
}

// refuseUngatedSynapse stops `auto init` and `auto join` on a data node whose
// Synapse container does not run synha's start gate: automatic mode needs it
// (D33). Without an engine to ask, it only warns: the agent itself refuses
// to start a Synapse container without the gate.
func refuseUngatedSynapse(ctx context.Context, cfg config.Config, what string) (warning string, err error) {
	problem, err := synapseStartGate(ctx, cfg)
	switch {
	case errors.Is(err, errNoEngine):
		return fmt.Sprintf("the Synapse container's start gate was not checked (%v); the agent does not start Synapse in "+
			"automatic mode unless the container runs it (see `synha auto check`)", err), nil
	case errors.Is(err, engine.ErrNotFound):
		return "", fmt.Errorf("the Synapse container %q does not exist yet; create it first, without starting it "+
			"(`compose up --no-start synapse`), and run %s again; nothing was changed", cfg.Synapse.Container, what)
	case err != nil:
		return "", fmt.Errorf("the Synapse container's start gate could not be checked: %w; nothing was changed", err)
	case problem != "":
		return "", fmt.Errorf("the Synapse container does not run synha's start gate: %s. Automatic mode needs it (a start that "+
			"synha did not make must not run Synapse): recreate the container from this release's compose file "+
			"(`compose up --no-start --force-recreate synapse`) and run %s again; nothing was changed", problem, what)
	}
	return "", nil
}

// startGateRow is `auto check`'s row for the Synapse container's start gate.
func startGateRow(ctx context.Context, cfg config.Config) checkRow {
	const name = "synapse start gate"
	problem, err := synapseStartGate(ctx, cfg)
	switch {
	case errors.Is(err, errNoEngine):
		return checkRow{name, resSkip, err.Error() + ", so the Synapse container was not inspected"}
	case errors.Is(err, engine.ErrNotFound):
		return checkRow{name, resFail, fmt.Sprintf("there is no Synapse container %q; create it with `compose up --no-start synapse`", cfg.Synapse.Container)}
	case err != nil:
		return checkRow{name, resWarn, "the Synapse container could not be inspected: " + err.Error()}
	case problem != "":
		return checkRow{name, resFail, "the Synapse container does not run synha's start gate: " + problem +
			"; recreate it from this release's compose file (`compose up --no-start --force-recreate synapse`)"}
	}
	return checkRow{name, resOK, fmt.Sprintf("the Synapse container runs synha's start gate and mounts %s read-only", cfg.Synapse.StartTokenDir)}
}
