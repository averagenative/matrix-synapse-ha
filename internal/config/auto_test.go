package config

import (
	"strings"
	"testing"
	"time"
)

const autoBase = `
version: 1
node_id: home
private_address: 100.64.0.1
mode: auto
listen: {peer: "0.0.0.0:7480"}
synapse:
  stop_timeout: 5s
auto:
  members:
    - {node_id: home, address: 100.64.0.1, role: data}
    - {node_id: vps, address: 100.64.0.2, role: data}
    - {node_id: tie, address: 100.64.0.3, role: witness}
`

func TestAutoConfigDefaultsAndHelpers(t *testing.T) {
	c, err := Parse([]byte(autoBase))
	if err != nil {
		t.Fatal(err)
	}
	if c.Auto.Cluster != "synha" || c.Auto.Dir != "/etc/synha/auto" || c.Auto.Etcd.ClientPort != 2379 {
		t.Fatalf("defaults: %+v", c.Auto)
	}
	if got := c.EtcdEndpoints(); len(got) != 3 || got[0] != "https://100.64.0.1:2379" {
		t.Fatalf("endpoints, own first: %v", got)
	}
	if o, ok := c.OtherData(); !ok || o.NodeID != "vps" {
		t.Fatalf("other data member: %+v", o)
	}
	if w, ok := c.Witness(); !ok || w.NodeID != "tie" {
		t.Fatalf("witness: %+v", w)
	}
	if got := c.PatroniURL(); got != "http://synapse-postgres:8008" {
		t.Fatalf("patroni url: %s", got)
	}
	if got := c.SynapseStopMargin(); got != 10*time.Second {
		t.Fatalf("stop margin: %s", got)
	}
}

func TestManualModeIgnoresAuto(t *testing.T) {
	if _, err := Parse([]byte("version: 1\nnode_id: home\nprivate_address: 100.64.0.1\nlisten: {peer: \"0.0.0.0:7480\"}\n")); err != nil {
		t.Fatalf("a manual config needs no auto section: %v", err)
	}
}

func TestAutoConfigValidation(t *testing.T) {
	tests := []struct {
		name, old, new, want string
	}{
		{"unknown mode", "mode: auto", "mode: automatic", `mode "automatic"`},
		{"two members", "    - {node_id: tie, address: 100.64.0.3, role: witness}\n", "", "exactly three"},
		{"no witness", "role: witness", "role: data", "two nodes with role data and one with role witness"},
		{"self missing", "node_id: home\nprivate", "node_id: other\nprivate", "is not listed in auto.members"},
		{"witness in auto mode", "node_id: home\nprivate_address: 100.64.0.1", "node_id: tie\nprivate_address: 100.64.0.3", "mode is auto but"},
		{"address mismatch", "private_address: 100.64.0.1", "private_address: 100.64.0.9", "differs from this node's address"},
		{"duplicate address", "address: 100.64.0.2", "address: 100.64.0.1", "listed twice"},
		{"stop timeout too long", "stop_timeout: 5s", "stop_timeout: 30s", "must be shorter than"},
		{"stop timeout leaves no time to notice", "stop_timeout: 5s", "stop_timeout: 8s", "to ask Patroni must be shorter than"},
		{"ttl too small for the loop", "auto:\n", "auto:\n  patroni: {ttl: 20s, loop_wait: 10s, retry_timeout: 10s}\n", "must not exceed ttl"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !strings.Contains(autoBase, tt.old) {
				t.Fatalf("test bug: %q is not in the base config", tt.old)
			}
			_, err := Parse([]byte(strings.Replace(autoBase, tt.old, tt.new, 1)))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("want an error containing %q, got %v", tt.want, err)
			}
		})
	}
}

func TestWitnessConfig(t *testing.T) {
	y := strings.Replace(strings.Replace(autoBase, "node_id: home\nprivate_address: 100.64.0.1", "node_id: tie\nprivate_address: 100.64.0.3", 1),
		"mode: auto", "mode: witness", 1)
	c, err := Parse([]byte(y))
	if err != nil {
		t.Fatal(err)
	}
	if o, ok := c.OtherData(); !ok || o.Role != RoleData {
		t.Fatalf("a witness should see a data member: %+v", o)
	}
}
