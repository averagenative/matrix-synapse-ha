package config

import (
	"path/filepath"
	"testing"
)

// The shipped example must keep parsing and validating, and must keep
// naming the containers that deploy/compose/compose.yaml creates.
func TestComposeExampleConfigIsValid(t *testing.T) {
	cfg, err := Load(filepath.Join("..", "..", "deploy", "compose", "config.example.yaml"))
	if err != nil {
		t.Fatalf("example config: %v", err)
	}
	if cfg.Synapse.Container != "synapse" || cfg.Postgres.Container != "synapse-postgres" {
		t.Errorf("containers = %q, %q", cfg.Synapse.Container, cfg.Postgres.Container)
	}
}
