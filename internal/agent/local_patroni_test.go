package agent

import (
	"context"
	"errors"
	"testing"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/engine/enginetest"
)

func TestLocalPatroniRunning(t *testing.T) {
	cfg := autoNodeConfig(t, "home")
	ctx := context.Background()

	// No Postgres container at all.
	f := enginetest.New(engine.KindPodman)
	if got, err := localPatroniRunning(ctx, f, cfg); err != nil || got {
		t.Fatalf("no container: %v, %v", got, err)
	}

	c := f.Add(engine.Container{Name: cfg.Postgres.Container, Running: false})
	if got, err := localPatroniRunning(ctx, f, cfg); err != nil || got {
		t.Fatalf("stopped container: %v, %v", got, err)
	}

	f.SetRunning(c.ID, true)
	var asked []string
	f.ExecFunc = func(_ string, opts engine.ExecOptions) (engine.Result, error) {
		asked = opts.Cmd
		return engine.Result{ExitCode: 0}, nil
	}
	if got, err := localPatroniRunning(ctx, f, cfg); err != nil || !got {
		t.Fatalf("running Patroni image: %v, %v", got, err)
	}
	if len(asked) != 3 || asked[2] != guardPath {
		t.Fatalf("asked %v", asked)
	}

	// A running plain Postgres image has no start guard.
	f.ExecFunc = func(string, engine.ExecOptions) (engine.Result, error) { return engine.Result{ExitCode: 1}, nil }
	if got, err := localPatroniRunning(ctx, f, cfg); err != nil || got {
		t.Fatalf("running plain Postgres: %v, %v", got, err)
	}

	// An exec that fails is an error, not "not running".
	f.ExecFunc = func(string, engine.ExecOptions) (engine.Result, error) {
		return engine.Result{}, errors.New("exec broke")
	}
	if _, err := localPatroniRunning(ctx, f, cfg); err == nil {
		t.Fatal("a failed exec was taken as an answer")
	}

	// The witness has no Postgres container.
	if got, err := LocalPatroniRunning(ctx, autoNodeConfig(t, "witness")); err != nil || got {
		t.Fatalf("witness: %v, %v", got, err)
	}
}
