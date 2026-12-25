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
	if c.Auto.ServeLease != 20*time.Second || !c.Auto.FencePostgres || c.Auto.Patroni.Watchdog != WatchdogOff {
		t.Fatalf("lease %s, fence %v, watchdog %q", c.Auto.ServeLease, c.Auto.FencePostgres, c.Auto.Patroni.Watchdog)
	}
	if c.Auto.Etcd.PlaceLeader != PlaceStandby {
		t.Fatalf("place_leader %q", c.Auto.Etcd.PlaceLeader)
	}
	if c.Auto.Patroni.DemoteStopMargin != 8*time.Second {
		t.Fatalf("demote_stop_margin %s", c.Auto.Patroni.DemoteStopMargin)
	}
	for _, v := range []string{"0s", "1s", "29s"} {
		y := strings.Replace(autoBase, "auto:\n", "auto:\n  patroni: {demote_stop_margin: "+v+"}\n", 1)
		if _, err := Parse([]byte(y)); err != nil {
			t.Errorf("demote_stop_margin %s: %v", v, err)
		}
	}
	if got := c.SynapseStopBudget(); got != 7*time.Second {
		t.Fatalf("stop budget: %s", got)
	}
	for in, want := range map[time.Duration]time.Duration{
		0: time.Second, 200 * time.Millisecond: time.Second, 5 * time.Second: 5 * time.Second, 5500 * time.Millisecond: 6 * time.Second,
	} {
		if got := CeilSecond(in); got != want {
			t.Errorf("CeilSecond(%s) = %s, want %s", in, got, want)
		}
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
		{"stop timeout too long", "stop_timeout: 5s", "stop_timeout: 30s", "must be shorter than auto.serve_lease"},
		{"stop timeout rounded up", "stop_timeout: 5s", "stop_timeout: 15100ms", "16s as the engine applies it"},
		{"lease too short for the stop", "auto:\n", "auto:\n  serve_lease: 9s\n", "must be shorter than auto.serve_lease (9s)"},
		{"lease far too short", "auto:\n", "auto:\n  serve_lease: 4s\n", "at least 5s"},
		{"lease not whole seconds", "auto:\n", "auto:\n  serve_lease: 15500ms\n", "whole number of seconds"},
		{"unknown watchdog mode", "auto:\n", "auto:\n  patroni: {watchdog: maybe}\n", `auto.patroni.watchdog "maybe"`},
		{"unknown leader placement", "auto:\n", "auto:\n  etcd: {place_leader: witness}\n", `auto.etcd.place_leader "witness" must be standby, serving or off`},
		{"leader placement as a bool", "auto:\n", "auto:\n  etcd: {place_leader: true}\n", `auto.etcd.place_leader "true"`},
		{"leader placement empty", "auto:\n", "auto:\n  etcd: {place_leader: \"\"}\n", `auto.etcd.place_leader ""`},
		{"ttl too small for the loop", "auto:\n", "auto:\n  patroni: {ttl: 20s, loop_wait: 10s, retry_timeout: 10s}\n", "must not exceed ttl"},
		{"demote stop margin negative", "auto:\n", "auto:\n  patroni: {demote_stop_margin: -1s}\n", "auto.patroni.demote_stop_margin -1s must be 0 (off)"},
		{"demote stop margin not whole seconds", "auto:\n", "auto:\n  patroni: {demote_stop_margin: 7500ms}\n", "demote_stop_margin 7.5s"},
		{"demote stop margin a whole ttl", "auto:\n", "auto:\n  patroni: {demote_stop_margin: 30s}\n", "below auto.patroni.ttl (30s)"},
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
	// No Synapse, so no stop budget: (20s - 2s - 0.5s) / 3 caps at 5s, also
	// without a stop_timeout (whose default, 30s, no lease would leave).
	if got := c.StoreReadBudget(); got != StoreReadBudgetMax {
		t.Fatalf("witness read budget %s", got)
	}
	c, err = Parse([]byte(strings.Replace(y, "synapse:\n  stop_timeout: 5s\n", "", 1)))
	if err != nil {
		t.Fatal(err)
	}
	if got := c.StoreReadBudget(); got != StoreReadBudgetMax {
		t.Fatalf("witness read budget without a stop_timeout %s", got)
	}
}

func TestStoreReadBudget(t *testing.T) {
	for _, tc := range []struct {
		extra string
		want  time.Duration
	}{
		{"", 3500 * time.Millisecond},
		{"  serve_lease: 15s\n", 1830 * time.Millisecond},
		{"  serve_lease: 25s\n", 5 * time.Second},
		{"  serve_lease: 40s\n", 5 * time.Second},
	} {
		c, err := Parse([]byte(autoBase + tc.extra))
		if err != nil {
			t.Fatal(err)
		}
		if got := c.StoreReadBudget(); got != tc.want {
			t.Errorf("%q: budget %s, want %s", tc.extra, got, tc.want)
		}
	}
}

func TestAutoServeLeaseBoundary(t *testing.T) {
	// 15 s + 2 s slack + 2 s still leaves the 20 s lease; 16 s does not.
	if _, err := Parse([]byte(strings.Replace(autoBase, "stop_timeout: 5s", "stop_timeout: 15s", 1))); err != nil {
		t.Fatalf("stop_timeout 15s with the default lease: %v", err)
	}
	if _, err := Parse([]byte(strings.Replace(autoBase, "stop_timeout: 5s", "stop_timeout: 16s", 1))); err == nil {
		t.Fatal("stop_timeout 16s with the default lease must be refused")
	}
	// The Patroni timings no longer bound the stop timeout.
	c, err := Parse([]byte(strings.Replace(autoBase, "auto:\n", "auto:\n  serve_lease: 40s\n  patroni: {ttl: 20s, loop_wait: 5s, retry_timeout: 5s}\n", 1)))
	if err != nil || c.Auto.ServeLease != 40*time.Second {
		t.Fatalf("%+v %v", c.Auto, err)
	}
	if _, err := Parse([]byte(strings.Replace(autoBase, "stop_timeout: 5s", "stop_timeout: 30s", 1) +
		"  serve_lease: 40s\n")); err != nil {
		t.Fatalf("stop_timeout 30s with a 40s lease: %v", err)
	}
}

func TestLeaderPlacementChoices(t *testing.T) {
	for _, v := range []string{PlaceStandby, PlaceServing, PlaceOff} {
		c, err := Parse([]byte(strings.Replace(autoBase, "auto:\n", "auto:\n  etcd: {place_leader: "+v+"}\n", 1)))
		if err != nil {
			t.Fatalf("%s: %v", v, err)
		}
		if c.Auto.Etcd.PlaceLeader != v {
			t.Fatalf("%s: got %q", v, c.Auto.Etcd.PlaceLeader)
		}
	}
}
