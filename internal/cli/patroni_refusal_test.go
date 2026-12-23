package cli

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
)

// Commands that lead to an empty etcd refuse unless this node's Patroni
// container is known to be stopped: a running Patroni would make a new cluster
// from its own data as soon as the empty etcd comes up. Without an engine to
// ask, only --patroni-stopped lets them go on.
func TestEtcdResetsRefuseWhenPatroniStateIsUnknown(t *testing.T) {
	n, _ := initFirst(t, loopbackAddrs)
	editConfig(t, &n, func(c *config.Config) { c.Runtime.Socket = filepath.Join(n.root, "no-engine.sock") })

	for _, args := range [][]string{
		{"auto", "member", "reset", "--yes"},
		{"auto", "init", "--force"},
	} {
		_, _, err := run(t, false, "", append([]string{"--config", n.path}, args...)...)
		if err == nil || !strings.Contains(err.Error(), "--patroni-stopped") || !strings.Contains(err.Error(), "nothing was changed") {
			t.Errorf("%v without --patroni-stopped: %v", args, err)
		}
	}
	if _, _, err := run(t, false, "", "--config", n.path, "auto", "member", "reset", "--yes", "--patroni-stopped"); err != nil {
		t.Errorf("member reset with --patroni-stopped: %v", err)
	}
}
