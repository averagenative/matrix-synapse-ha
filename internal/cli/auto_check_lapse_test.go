package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
)

// D36: `auto check` names an unresolved lapse from the agent's state file,
// and warns when the agent does not watch the lock at all.
func TestLapseRow(t *testing.T) {
	cfg := config.Default()
	cfg.Mode, cfg.NodeID, cfg.StateDir = config.ModeAuto, "a", t.TempDir()
	cfg.Auto.FencePostgres = true
	if r := lapseRow(cfg); r.result != resOK {
		t.Fatalf("no state file: %+v", r)
	}
	state := `{"node_id":"a","lapse":{"noticed":"2026-12-11T10:00:05Z","deadline":"2026-12-11T10:00:00Z","seen_epoch":4,` +
		`"stale":"b has served at epoch 5"}}`
	if err := os.WriteFile(filepath.Join(cfg.StateDir, agent.AutoStateFileName), []byte(state), 0o600); err != nil {
		t.Fatal(err)
	}
	r := lapseRow(cfg)
	if r.result != resFail || !strings.Contains(r.detail, "2026-12-11T10:00:00Z") || !strings.Contains(r.detail, "b has served at epoch 5") ||
		!strings.Contains(r.detail, "A node frozen longer than the lock") {
		t.Fatalf("lapse: %+v", r)
	}
	cfg.Auto.FencePostgres = false
	if r := lapseRow(cfg); r.result != resWarn || !strings.Contains(r.detail, "can be lost") {
		t.Fatalf("fence off: %+v", r)
	}
}
