package config

import (
	"fmt"
	"os"
	"path/filepath"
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
	_, err := Parse([]byte(minimal + "fencing:\n  on_unconfirmed_sart: start\n"))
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

func TestPrivateAddressDerivesAdvertiseAddresses(t *testing.T) {
	base := "node_id: a\nprivate_address: %s\nlisten:\n  peer: 0.0.0.0:7480\n"
	tests := []struct {
		name                string
		yaml                string
		api, postgres, sync string
		wantErr             string
	}{
		{"all derived", fmt.Sprintf(base, "100.64.0.1"), "100.64.0.1:7480", "100.64.0.1:5432", "100.64.0.1:2222", ""},
		{"ipv6", fmt.Sprintf(base, "fd00::1"), "[fd00::1]:7480", "[fd00::1]:5432", "[fd00::1]:2222", ""},
		{"host name", fmt.Sprintf(base, "node-a.internal"), "node-a.internal:7480", "node-a.internal:5432", "node-a.internal:2222", ""},
		{"api port follows listen.peer", "node_id: a\nprivate_address: 10.0.0.1\nlisten:\n  peer: 0.0.0.0:9000\n",
			"10.0.0.1:9000", "10.0.0.1:5432", "10.0.0.1:2222", ""},
		{"explicit settings win", fmt.Sprintf(base, "100.64.0.1") +
			"  advertise: 9.9.9.9:1\npostgres:\n  advertise_address: 9.9.9.9:2\nsync:\n  advertise_address: 9.9.9.9:3\n",
			"9.9.9.9:1", "9.9.9.9:2", "9.9.9.9:3", ""},
		{"one explicit, others derived", fmt.Sprintf(base, "100.64.0.1") + "postgres:\n  advertise_address: 100.64.0.1:6000\n",
			"100.64.0.1:7480", "100.64.0.1:6000", "100.64.0.1:2222", ""},
		{"with a port", fmt.Sprintf(base, "100.64.0.1:7480"), "", "", "", "private_address"},
		{"wildcard", fmt.Sprintf(base, "0.0.0.0"), "", "", "", "private_address"},
		{"with a path", fmt.Sprintf(base, "a/b"), "", "", "", "private_address"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := Parse([]byte(tt.yaml))
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("want an error naming %q, got %v", tt.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Listen.Advertise != tt.api || cfg.Postgres.AdvertiseAddress != tt.postgres || cfg.Sync.AdvertiseAddress != tt.sync {
				t.Errorf("advertise = %q, %q, %q; want %q, %q, %q", cfg.Listen.Advertise, cfg.Postgres.AdvertiseAddress,
					cfg.Sync.AdvertiseAddress, tt.api, tt.postgres, tt.sync)
			}
		})
	}
	t.Run("without it postgres.advertise_address is still required", func(t *testing.T) {
		_, err := Parse([]byte("node_id: a\nlisten:\n  peer: 1.2.3.4:1\n"))
		if err == nil || !strings.Contains(err.Error(), "postgres.advertise_address") {
			t.Fatalf("err = %v", err)
		}
	})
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

func TestAgentFieldsDefaultsAndValidation(t *testing.T) {
	cfg, err := Parse([]byte(minimal))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Peer.OperationTimeout != 5*time.Minute || cfg.Sync.Root != "/data" || cfg.Listen.Advertise != "" {
		t.Fatalf("defaults: %+v %+v", cfg.Peer, cfg.Sync)
	}
	cfg, err = Parse([]byte(`
node_id: home
listen:
  peer: 0.0.0.0:7480
  advertise: 100.64.0.1:7480
postgres:
  advertise_address: 100.64.0.1:5432
peer:
  operation_timeout: 10m
sync:
  root: /srv/synapse
  advertise_address: 100.64.0.1:2222
  host_key_file: /etc/synha-sshd/ssh_host_ed25519_key.pub
`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Peer.OperationTimeout != 10*time.Minute || cfg.Listen.Advertise != "100.64.0.1:7480" || cfg.Listen.Peer != "0.0.0.0:7480" {
		t.Fatalf("parsed: %+v %+v", cfg.Peer, cfg.Sync)
	}
	for _, bad := range []string{
		"peer:\n  operation_timeout: 0s\n",
		"sync:\n  root: relative\n",
		"sync:\n  advertise_address: nope\n",
		"sync:\n  advertise_address: 0.0.0.0:2222\n",
	} {
		if _, err := Parse([]byte(minimal + bad)); err == nil {
			t.Errorf("accepted:\n%s", bad)
		}
	}
	for _, bad := range []string{"nope", "0.0.0.0:7480", ":7480", "[::]:7480"} {
		yml := "node_id: home\npostgres:\n  advertise_address: 100.64.0.1:5432\nlisten:\n  peer: 0.0.0.0:7480\n  advertise: " + bad + "\n"
		if _, err := Parse([]byte(yml)); err == nil {
			t.Errorf("accepted:\n%s", bad)
		}
	}
}

// The example config's agent paths must be ones compose.yaml mounts into the
// agent container, and its advertised addresses must be connectable.
func TestComposeExampleMatchesComposeMounts(t *testing.T) {
	dir := filepath.Join("..", "..", "deploy", "compose")
	cfg, err := Load(filepath.Join(dir, "config.example.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	compose, err := os.ReadFile(filepath.Join(dir, "compose.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	mounts := map[string]string{ // agent mount point -> compose volume line
		"/data":           "synapse-data:/data",
		"/etc/synha":      "${SYNHA_CONFIG_DIR:-./config}:/etc/synha",
		"/var/lib/synha":  "synha-state:/var/lib/synha",
		"/etc/synha-sshd": "sshd-keys:/etc/synha-sshd",
	}
	for mount, line := range mounts {
		if !strings.Contains(string(compose), line) {
			t.Errorf("compose.yaml no longer mounts %s at %s", line, mount)
		}
	}
	under := func(name, path, mount string) {
		if !strings.HasPrefix(path, mount+"/") && path != mount {
			t.Errorf("%s = %q, want a path under %s", name, path, mount)
		}
	}
	under("sync.root", cfg.Sync.Root, "/data")
	under("sync.media_path", cfg.Sync.MediaPath, "/data")
	under("state_dir", cfg.StateDir, "/var/lib/synha")
	under("cluster_token_file", cfg.ClusterTokenFile, "/etc/synha")
	under("sync.key_file", cfg.Sync.KeyFile, "/etc/synha")
	under("sync.known_hosts_file", cfg.Sync.KnownHostsFile, "/var/lib/synha")
	if cfg.Sync.HostKeyFile != "/etc/synha-sshd/ssh_host_ed25519_key.pub" {
		t.Errorf("sync.host_key_file = %q; the sidecar writes ssh_host_ed25519_key.pub in /etc/synha-sshd", cfg.Sync.HostKeyFile)
	}
	if cfg.Sync.AuthorizedKeysFile != "/etc/synha-sshd/authorized_keys" {
		t.Errorf("sync.authorized_keys_file = %q; the sidecar reads /etc/synha-sshd/authorized_keys", cfg.Sync.AuthorizedKeysFile)
	}
	if !IsWildcardHost(cfg.Listen.Peer) {
		t.Errorf("listen.peer = %q; inside the container it must bind every interface", cfg.Listen.Peer)
	}
	for name, addr := range map[string]string{"listen.advertise": cfg.Listen.Advertise,
		"postgres.advertise_address": cfg.Postgres.AdvertiseAddress, "sync.advertise_address": cfg.Sync.AdvertiseAddress} {
		if addr == "" || IsWildcardHost(addr) {
			t.Errorf("%s = %q, want this node's private address", name, addr)
		}
	}
}

// D42: the rescue window's keys.
func TestSyncRescue(t *testing.T) {
	cfg, err := Parse([]byte(minimal))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Sync.RescueWindow != 24*time.Hour || cfg.Sync.RescueKeep != 14*24*time.Hour || cfg.Sync.RescueMax != 2<<30 {
		t.Fatalf("defaults: %v %v %v", cfg.Sync.RescueWindow, cfg.Sync.RescueKeep, cfg.Sync.RescueMax)
	}
	cfg, err = Parse([]byte(minimal + "sync:\n  rescue_window: 6h\n  rescue_keep: 72h\n  rescue_max: 512MiB\n"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Sync.RescueWindow != 6*time.Hour || cfg.Sync.RescueKeep != 72*time.Hour || cfg.Sync.RescueMax != 512<<20 {
		t.Fatalf("parsed: %v %v %v", cfg.Sync.RescueWindow, cfg.Sync.RescueKeep, cfg.Sync.RescueMax)
	}
	if _, err := Parse([]byte(minimal + "sync:\n  rescue_window: 0s\n  rescue_keep: 0s\n  rescue_max: 0\n")); err != nil {
		t.Fatalf("rescue off: %v", err)
	}
	out, err := cfg.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "rescue_max: 512MiB") {
		t.Fatalf("marshalled:\n%s", out)
	}
	if again, err := Parse(out); err != nil || again.Sync.RescueMax != cfg.Sync.RescueMax {
		t.Fatalf("round trip: %v %v", again.Sync.RescueMax, err)
	}
	for _, tt := range []struct{ yaml, want string }{
		{"sync:\n  rescue_window: -1h\n", "sync.rescue_window"},
		{"sync:\n  rescue_keep: 0s\n", "sync.rescue_keep"},
		{"sync:\n  rescue_max: 0\n", "sync.rescue_max"},
		{"sync:\n  rescue_max: 2GB\n", "KiB, MiB, GiB or TiB"},
		{"sync:\n  rescue_max: -5\n", "whole number"},
		{"sync:\n  rescue_max: [1]\n", "a size"},
	} {
		if _, err := Parse([]byte(minimal + tt.yaml)); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%q: %v, want %q", tt.yaml, err, tt.want)
		}
	}
}

func TestParseByteSize(t *testing.T) {
	for in, want := range map[string]ByteSize{"0": 0, "1": 1, "1024": 1024, "1KiB": 1024, "2 GiB": 2 << 30, "3TiB": 3 << 40} {
		if got, err := ParseByteSize(in); err != nil || got != want {
			t.Errorf("%q: %v %v, want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"", "x", "1.5GiB", "1GB", "1 gib", "-1", "9999999999TiB"} {
		if _, err := ParseByteSize(in); err == nil {
			t.Errorf("%q parsed", in)
		}
	}
	for b, want := range map[ByteSize]string{2 << 30: "2GiB", 1536: "1536", 3 << 20: "3MiB", 0: "0"} {
		if b.String() != want {
			t.Errorf("%d: %q, want %q", int64(b), b.String(), want)
		}
	}
	if got := ByteSize(1536 << 20).Human(); got != "1.5 GiB" {
		t.Errorf("Human: %q", got)
	}
}
