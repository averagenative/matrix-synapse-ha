package config

import (
	"strings"
	"testing"
	"time"
)

const minimal = `
node_id: home
listen:
  peer: 100.64.0.1:7480
postgres:
  advertise_address: 100.64.0.1:5432
`

func TestParseMinimalAppliesDefaults(t *testing.T) {
	cfg, err := Parse([]byte(minimal))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if cfg.NodeID != "home" {
		t.Errorf("NodeID = %q", cfg.NodeID)
	}
	if cfg.Synapse.Container != "synapse" {
		t.Errorf("Synapse.Container = %q, want default", cfg.Synapse.Container)
	}
	if cfg.Synapse.StopTimeout != 30*time.Second {
		t.Errorf("StopTimeout = %v", cfg.Synapse.StopTimeout)
	}
	if cfg.Fencing.OnUnconfirmedStart != UnconfirmedStayDown {
		t.Errorf("OnUnconfirmedStart = %q, want stay-down by default", cfg.Fencing.OnUnconfirmedStart)
	}
	if cfg.Replication.Synchronous {
		t.Error("replication must be asynchronous by default")
	}
	if cfg.Runtime.Engine != EngineAuto {
		t.Errorf("Engine = %q", cfg.Runtime.Engine)
	}
}

func TestParseOverridesAndDurations(t *testing.T) {
	cfg, err := Parse([]byte(minimal + `
synapse:
  stop_timeout: 45s
runtime:
  engine: podman
fencing:
  on_unconfirmed_start: start
replication:
  synchronous: true
`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if cfg.Synapse.StopTimeout != 45*time.Second {
		t.Errorf("StopTimeout = %v", cfg.Synapse.StopTimeout)
	}
	if cfg.Synapse.HealthFailures != 3 {
		t.Errorf("unset fields in an overridden section must keep defaults, got %d", cfg.Synapse.HealthFailures)
	}
	if cfg.Runtime.Engine != EnginePodman || cfg.Fencing.OnUnconfirmedStart != UnconfirmedStart || !cfg.Replication.Synchronous {
		t.Errorf("overrides not applied: %+v", cfg)
	}
}

func TestLabelReplacesDefaultContainerName(t *testing.T) {
	cfg, err := Parse([]byte(minimal + `
synapse:
  label: app=synapse
`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if cfg.Synapse.Container != "" || cfg.Synapse.Label != "app=synapse" {
		t.Errorf("ref = %+v, want label only", cfg.Synapse.ContainerRef)
	}
}

func TestUnknownKeyIsRejected(t *testing.T) {
	_, err := Parse([]byte(minimal + "fencing:\n  on_unconfirmed_strat: start\n"))
	if err == nil {
		t.Fatal("a misspelt key must be an error, not a silent default")
	}
}

func TestValidateErrors(t *testing.T) {
	tests := []struct {
		name string
		yaml string
		want string
	}{
		{"missing node id", "listen:\n  peer: 1.2.3.4:1\npostgres:\n  advertise_address: 1.2.3.4:5432\n", "node_id is required"},
		{"bad node id", strings.Replace(minimal, "home", "\"my node\"", 1), "node_id"},
		{"missing listen", "node_id: a\npostgres:\n  advertise_address: 1.2.3.4:5432\n", "listen.peer"},
		{"bad engine", minimal + "runtime:\n  engine: lxc\n", "runtime.engine"},
		{"bad fencing", minimal + "fencing:\n  on_unconfirmed_start: maybe\n", "on_unconfirmed_start"},
		{"container and label", minimal + "synapse:\n  container: s\n  label: a=b\n", "not both"},
		{"bad label", "node_id: a\nlisten:\n  peer: 1.2.3.4:1\npostgres:\n  label: nolabel\n  advertise_address: 1.2.3.4:5432\n", "key=value"},
		{"bad backend", minimal + "traffic:\n  backend: carrier-pigeon\n", "traffic.backend"},
		{"bad peer address", minimal + "peer:\n  address: nohostport\n", "peer.address"},
		{"zero stop timeout", minimal + "synapse:\n  stop_timeout: 0s\n", "stop_timeout"},
		{"newer version", minimal + "version: 99\n", "newer than this build"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse([]byte(tt.yaml))
			if err == nil {
				t.Fatalf("expected an error containing %q", tt.want)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error %q does not contain %q", err, tt.want)
			}
		})
	}
}

func TestValidateReportsAllProblems(t *testing.T) {
	_, err := Parse([]byte("runtime:\n  engine: lxc\n"))
	if err == nil {
		t.Fatal("expected errors")
	}
	for _, want := range []string{"node_id", "listen.peer", "runtime.engine", "advertise_address"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error should mention %q:\n%v", want, err)
		}
	}
}

func TestMarshalRoundTrip(t *testing.T) {
	cfg, err := Parse([]byte(minimal))
	if err != nil {
		t.Fatal(err)
	}
	out, err := cfg.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	again, err := Parse(out)
	if err != nil {
		t.Fatalf("re-parse of marshalled config: %v\n%s", err, out)
	}
	if again.NodeID != cfg.NodeID || again.Synapse != cfg.Synapse || again.Sync.Interval != cfg.Sync.Interval {
		t.Errorf("round trip changed the config:\n%+v\n%+v", cfg, again)
	}
}
