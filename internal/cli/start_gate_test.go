package cli

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/engine/enginetest"
)

// `auto check`'s row for Synapse's start gate and lease watcher (D33, D39),
// through the whole check: a node still in manual mode (a migration before
// its outage, which runChecks checks as an automatic-mode node) only gets a
// warning for a missing lease watcher; a node in automatic mode fails.
func TestAutoCheckStartGateRow(t *testing.T) {
	old, oldP := etcdCheckTimeout, patroniCheckTimeout
	etcdCheckTimeout, patroniCheckTimeout = 500*time.Millisecond, 300*time.Millisecond
	oldD := discoverEngine
	t.Cleanup(func() { etcdCheckTimeout, patroniCheckTimeout, discoverEngine = old, oldP, oldD })

	synapse := func(name string, lease bool) engine.Container {
		c := engine.Container{Name: name, Entrypoint: []string{"/bin/sh", "/synha/synapse-start.sh"},
			Mounts: []engine.Mount{{Type: "volume", Destination: "/synha-start"}}}
		if lease {
			c.Env = []string{"SYNHA_SERVE_LEASE=/synha-lease/lease"}
			c.Mounts = append(c.Mounts, engine.Mount{Type: "volume", Destination: "/synha-lease"})
		}
		return c
	}
	for _, tc := range []struct {
		name          string
		manual, lease bool
		want, says    string
	}{
		{"automatic mode with the lease watcher", false, true, resOK, "watches the serving lease in /synha-lease"},
		{"automatic mode without it", false, false, resFail, "does not run synha's lease watcher"},
		{"manual mode, a migration before its outage, without it", true, false, resWarn, "which the migration's outage does"},
		{"manual mode with it", true, true, resOK, "watches the serving lease"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := healthyNode(t, nil, [3]bool{true, true, true})
			if tc.manual {
				editConfig(t, &n, func(c *config.Config) { c.Mode = config.ModeManual })
			}
			fake := enginetest.New("podman")
			fake.Add(synapse(n.cfg.Synapse.Container, tc.lease))
			discoverEngine = func(context.Context, string, string) (engine.Engine, error) { return fake, nil }
			out, _, _ := run(t, false, "", "--config", n.path, "auto", "check")
			if tc.manual && !strings.Contains(out, "still manual") {
				t.Fatalf("not checked as a manual-mode node:\n%s", out)
			}
			if got := checkRowOf(out, "synapse start gate"); got != tc.want || !strings.Contains(out, tc.says) {
				t.Fatalf("synapse start gate = %q, want %q saying %q:\n%s", got, tc.want, tc.says, out)
			}
		})
	}
}
