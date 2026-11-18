package auto

import (
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"strings"
	"testing"
	"time"
)

func TestClusterSettingsContent(t *testing.T) {
	cfg := testConfig(t, "home")
	cfg.Replication.Synchronous = true
	cfg.Auto.Patroni.Parameters = map[string]string{"max_connections": "200"}
	got, err := ClusterSettings(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]string{
		"auto.cluster":                            "testcluster",
		"auto.members.home":                       "100.64.0.1 data",
		"auto.members.vps":                        "100.64.0.2 data",
		"auto.members.witness":                    "100.64.0.3 witness",
		"auto.patroni.ttl":                        "30s",
		"auto.patroni.loop_wait":                  "10s",
		"auto.patroni.parameters.max_connections": "200",
		"auto.serve_lease":                        cfg.Auto.ServeLease.String(),
		"auto.etcd.client_port":                   "2379",
		"auto.etcd.peer_port":                     "2380",
		"replication.synchronous":                 "true",
		"replication.max_slot_wal_keep_size":      "8GB",
	} {
		if v, ok := got[k]; !ok || v != want {
			t.Errorf("%s = %q (present %v), want %q", k, v, ok, want)
		}
	}
	for _, k := range []string{
		"auto.dir", "auto.patroni.url", "auto.patroni.rest_port", "auto.patroni.poll_interval",
		"auto.patroni.watchdog", "auto.fence_postgres", "auto.members",
	} {
		if v, ok := got[k]; ok {
			t.Errorf("per-node key %s is in the cluster settings (%q)", k, v)
		}
	}
}

func TestClusterSettingsPerNodeKeysDoNotMatter(t *testing.T) {
	a, b := testConfig(t, "home"), testConfig(t, "vps")
	b.Auto.Patroni.URL = "http://elsewhere:8008"
	b.Auto.Patroni.RESTPort = 9999
	b.Auto.Patroni.PollInterval = 7 * time.Second
	b.Auto.Patroni.Watchdog = "required"
	b.Auto.FencePostgres = !a.Auto.FencePostgres
	sa, err := ClusterSettings(a)
	if err != nil {
		t.Fatal(err)
	}
	sb, _ := ClusterSettings(b)
	if d := DiffSettings(sa, sb, "home", "vps"); len(d) != 0 {
		t.Errorf("per-node differences are reported: %v", d)
	}
}

func TestDiffSettings(t *testing.T) {
	base := func() map[string]string {
		return map[string]string{"auto.patroni.ttl": "30s", "auto.members.vps": "100.64.0.2 data"}
	}
	t.Run("equal", func(t *testing.T) {
		if d := DiffSettings(base(), base(), "a", "b"); len(d) != 0 {
			t.Errorf("diff = %v", d)
		}
	})
	t.Run("different value, missing keys, sorted", func(t *testing.T) {
		a, b := base(), base()
		b["auto.patroni.ttl"] = "45s"
		a["auto.zzz"] = "1"
		b["auto.aaa"] = "2"
		d := DiffSettings(a, b, "here", "there")
		want := []string{
			`auto.aaa: not set on here, "2" on there`,
			`auto.patroni.ttl: "30s" on here, "45s" on there`,
			`auto.zzz: "1" on here, not set on there`,
		}
		if strings.Join(d, "\n") != strings.Join(want, "\n") {
			t.Errorf("diff =\n%s\nwant\n%s", strings.Join(d, "\n"), strings.Join(want, "\n"))
		}
	})
}

func TestClusterSettingsDetectDifferences(t *testing.T) {
	for _, tt := range []struct {
		name   string
		change func(*config.Config)
		key    string
	}{
		{"ttl", func(c *config.Config) { c.Auto.Patroni.TTL = 60 * time.Second }, "auto.patroni.ttl"},
		{"members", func(c *config.Config) { c.Auto.Members[1].Address = "100.64.9.9" }, "auto.members.vps"},
		{"cluster", func(c *config.Config) { c.Auto.Cluster = "other" }, "auto.cluster"},
		{"serve lease", func(c *config.Config) { c.Auto.ServeLease += 5 * time.Second }, "auto.serve_lease"},
		{"synchronous", func(c *config.Config) { c.Replication.Synchronous = true }, "replication.synchronous"},
		{"parameters", func(c *config.Config) {
			c.Auto.Patroni.Parameters = map[string]string{"work_mem": "8MB"}
		}, "auto.patroni.parameters.work_mem"},
		{"handover", func(c *config.Config) { c.Auto.Patroni.HandoverAfterRestarts = 9 }, "auto.patroni.handover_after_restarts"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			a := testConfig(t, "home")
			b := testConfig(t, "vps")
			tt.change(&b)
			sa, _ := ClusterSettings(a)
			sb, _ := ClusterSettings(b)
			d := DiffSettings(sa, sb, "home", "vps")
			if len(d) == 0 || !strings.Contains(strings.Join(d, "\n"), tt.key) {
				t.Errorf("diff = %v, want it to name %s", d, tt.key)
			}
		})
	}
}
