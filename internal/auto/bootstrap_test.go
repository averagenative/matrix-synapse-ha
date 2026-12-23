package auto

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

func TestDesignation(t *testing.T) {
	d := NewDesignation("home", DesignateAdopt, "7000000000000000001", "operator@home", testNow, time.Hour)
	if d.Node != "home" || d.Mode != DesignateAdopt || d.SysID != "7000000000000000001" || d.By != "operator@home" {
		t.Errorf("designation = %+v", d)
	}
	if d.ExpiresUnix != testNow.Add(time.Hour).Unix() || d.Expires != "2026-01-01T01:00:00Z" || d.Created != "2026-01-01T00:00:00Z" {
		t.Errorf("times = %d %s %s", d.ExpiresUnix, d.Expires, d.Created)
	}
	back, err := ParseDesignation(d.Marshal())
	if err != nil {
		t.Fatal(err)
	}
	if back != d {
		t.Errorf("round trip = %+v, want %+v", back, d)
	}
	// The guard in the Patroni image reads these field names.
	for _, field := range []string{`"node":`, `"mode":`, `"sysid":`, `"expires_unix":`} {
		if !strings.Contains(string(d.Marshal()), field) {
			t.Errorf("the JSON lacks %s: %s", field, d.Marshal())
		}
	}
	if strings.Contains(string(NewDesignation("home", DesignateNew, "", "x", testNow, time.Hour).Marshal()), "sysid") {
		t.Error("a new-database designation carries a sysid")
	}
}

func TestDesignationExpired(t *testing.T) {
	d := NewDesignation("home", DesignateNew, "", "x", testNow, time.Hour)
	for _, tt := range []struct {
		at   time.Time
		want bool
	}{
		{testNow, false},
		{testNow.Add(time.Hour - time.Second), false},
		{testNow.Add(time.Hour), true},
		{testNow.Add(2 * time.Hour), true},
	} {
		if got := d.Expired(tt.at); got != tt.want {
			t.Errorf("Expired(%s) = %v, want %v", tt.at.Format(time.RFC3339), got, tt.want)
		}
	}
}

func TestParseDesignationErrors(t *testing.T) {
	for _, in := range []string{"", "not json", "[1]"} {
		if _, err := ParseDesignation([]byte(in)); err == nil || !strings.Contains(err.Error(), "unreadable") {
			t.Errorf("ParseDesignation(%q) error = %v", in, err)
		}
	}
}

func TestKeys(t *testing.T) {
	if got := BootstrapKey("c1"); got != "/synha/c1/bootstrap" {
		t.Errorf("BootstrapKey = %q", got)
	}
	if got := InitializeKey("c1"); got != "/service/c1/initialize" {
		t.Errorf("InitializeKey = %q", got)
	}
	if got := PatroniLeaderKey("c1"); got != "/service/c1/leader" {
		t.Errorf("PatroniLeaderKey = %q", got)
	}
}

func TestValidSysID(t *testing.T) {
	for in, want := range map[string]bool{
		"7000000000000000001": true,
		"1234567890":          true,
		"123456789":           false,
		"":                    false,
		"12345678901a":        false,
		"1234 567890":         false,
		"-123456789012":       false,
		"１２３４５６７８９０":          false,
	} {
		if got := ValidSysID(in); got != want {
			t.Errorf("ValidSysID(%q) = %v, want %v", in, got, want)
		}
	}
}

func TestAdoptedRoundTrip(t *testing.T) {
	dir := t.TempDir()
	if a, err := LoadAdopted(dir); err != nil || a.Node != "" || len(a.Parameters) != 0 {
		t.Fatalf("missing file = %+v, %v", a, err)
	}
	want := Adopted{Node: "home", SysID: "7000000000000000001", Read: testNow, Parameters: map[string]string{"max_connections": "300"}}
	if err := SaveAdopted(dir, want); err != nil {
		t.Fatal(err)
	}
	got, err := LoadAdopted(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got.Node != want.Node || got.SysID != want.SysID || !got.Read.Equal(want.Read) || got.Parameters["max_connections"] != "300" {
		t.Errorf("round trip = %+v", got)
	}
	if err := os.WriteFile(Path(dir, FileAdopted), []byte("parameters: ["), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadAdopted(dir); err == nil {
		t.Error("a broken file was accepted")
	}
}

func TestCarry(t *testing.T) {
	cfg := testConfig(t, "home")
	cfg.Auto.Patroni.Parameters = map[string]string{"max_connections": "200", "max_worker_processes": "16"}
	running := map[string]string{
		"max_connections":           "300", // explicit setting differs: overridden, not carried
		"max_worker_processes":      "16",  // explicit and equal: neither
		"max_wal_senders":           "20",  // differs from the default: carried
		"max_replication_slots":     "10",  // the default: skipped
		"max_prepared_transactions": "5",
		"wal_level":                 "logical",
		"track_commit_timestamp":    "off",
		"shared_buffers":            "4GB", // not a carried parameter
	}
	carry, overridden := Carry(cfg, running)
	wantCarry := map[string]string{"max_wal_senders": "20", "max_prepared_transactions": "5", "wal_level": "logical"}
	if len(carry) != len(wantCarry) {
		t.Errorf("carry = %v, want %v", carry, wantCarry)
	}
	for k, v := range wantCarry {
		if carry[k] != v {
			t.Errorf("carry[%s] = %q, want %q", k, carry[k], v)
		}
	}
	if want := []string{"max_connections: running 300, auto.patroni.parameters sets 200"}; !slices.Equal(overridden, want) {
		t.Errorf("overridden = %v, want %v", overridden, want)
	}
}

func TestCarryIgnoresMissingValues(t *testing.T) {
	carry, overridden := Carry(testConfig(t, "home"), map[string]string{})
	if len(carry) != 0 || len(overridden) != 0 {
		t.Errorf("carry = %v, overridden = %v", carry, overridden)
	}
}

func TestClusterParametersPrecedence(t *testing.T) {
	cfg := testConfig(t, "home")
	// replication.max_slot_wal_keep_size is the lowest.
	got, err := ClusterParameters(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if got["max_slot_wal_keep_size"] != "8GB" || got["wal_keep_size"] != "1GB" || len(got) != 2 {
		t.Errorf("defaults = %v, want max_slot_wal_keep_size 8GB and wal_keep_size 1GB only", got)
	}
	if err := SaveAdopted(cfg.Auto.Dir, Adopted{Parameters: map[string]string{
		"max_slot_wal_keep_size": "4GB", "max_connections": "300", "wal_level": "logical",
	}}); err != nil {
		t.Fatal(err)
	}
	got, _ = ClusterParameters(cfg)
	if got["max_slot_wal_keep_size"] != "4GB" || got["max_connections"] != "300" || got["wal_level"] != "logical" {
		t.Errorf("adopted over replication: %v", got)
	}
	cfg.Auto.Patroni.Parameters = map[string]string{"max_connections": "200", "work_mem": "8MB"}
	got, _ = ClusterParameters(cfg)
	if got["max_connections"] != "200" || got["work_mem"] != "8MB" || got["wal_level"] != "logical" || got["max_slot_wal_keep_size"] != "4GB" {
		t.Errorf("config over adopted: %v", got)
	}
	cfg.Replication.MaxSlotWALKeepSize = ""
	os.Remove(Path(cfg.Auto.Dir, FileAdopted))
	if got, _ = ClusterParameters(cfg); got["max_slot_wal_keep_size"] != "" {
		t.Errorf("an empty replication setting is rendered: %v", got)
	}
}

// TestClusterParametersWALKeepSize pins automatic mode's wal_keep_size
// (D46): 1GB unless adopted-parameters.yaml or auto.patroni.parameters sets
// it, the latter winning, and no default beside a configured
// wal_keep_segments, from which Patroni derives wal_keep_size itself.
func TestClusterParametersWALKeepSize(t *testing.T) {
	cfg := testConfig(t, "home")
	walKeep := func(what string) (string, bool) {
		t.Helper()
		got, err := ClusterParameters(cfg)
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		v, ok := got["wal_keep_size"]
		return v, ok
	}
	if DefaultWALKeepSize != "1GB" {
		t.Errorf("DefaultWALKeepSize = %q, want 1GB", DefaultWALKeepSize)
	}
	if v, _ := walKeep("default"); v != "1GB" {
		t.Errorf("default wal_keep_size = %q, want 1GB", v)
	}

	// The suites' small values, from auto.patroni.parameters.
	for _, want := range []string{"16MB", "64MB", "4GB"} {
		cfg.Auto.Patroni.Parameters = map[string]string{"wal_keep_size": want}
		if v, _ := walKeep("config"); v != want {
			t.Errorf("auto.patroni.parameters.wal_keep_size %s gave %q", want, v)
		}
	}

	// adopted-parameters.yaml over the default, auto.patroni.parameters over both.
	if err := SaveAdopted(cfg.Auto.Dir, Adopted{Parameters: map[string]string{"wal_keep_size": "2GB"}}); err != nil {
		t.Fatal(err)
	}
	cfg.Auto.Patroni.Parameters = nil
	if v, _ := walKeep("adopted"); v != "2GB" {
		t.Errorf("adopted wal_keep_size 2GB gave %q", v)
	}
	cfg.Auto.Patroni.Parameters = map[string]string{"wal_keep_size": "64MB"}
	if v, _ := walKeep("config over adopted"); v != "64MB" {
		t.Errorf("auto.patroni.parameters 64MB over adopted 2GB gave %q", v)
	}

	// wal_keep_segments, from either layer, leaves wal_keep_size to Patroni.
	if err := os.Remove(Path(cfg.Auto.Dir, FileAdopted)); err != nil {
		t.Fatal(err)
	}
	cfg.Auto.Patroni.Parameters = map[string]string{"wal_keep_segments": "64"}
	if v, ok := walKeep("config segments"); ok {
		t.Errorf("wal_keep_size %q rendered beside auto.patroni.parameters.wal_keep_segments", v)
	}
	cfg.Auto.Patroni.Parameters = nil
	if err := SaveAdopted(cfg.Auto.Dir, Adopted{Parameters: map[string]string{"wal_keep_segments": "32"}}); err != nil {
		t.Fatal(err)
	}
	if v, ok := walKeep("adopted segments"); ok {
		t.Errorf("wal_keep_size %q rendered beside an adopted wal_keep_segments", v)
	}
	// Both set: both stay as configured.
	cfg.Auto.Patroni.Parameters = map[string]string{"wal_keep_size": "512MB"}
	if v, _ := walKeep("both"); v != "512MB" {
		t.Errorf("wal_keep_size 512MB beside wal_keep_segments gave %q", v)
	}
}

// TestRenderPatroniWALKeepSize checks where wal_keep_size lands in
// patroni.yml: in bootstrap.dcs, which Patroni writes to etcd when it
// creates the cluster, and never in the local parameters, where Patroni
// discards a command-line option.
func TestRenderPatroniWALKeepSize(t *testing.T) {
	cfg := testConfig(t, "home")
	secrets, err := NewSecrets("")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		params map[string]string
		want   string
	}{
		{nil, "1GB"},
		{map[string]string{"wal_keep_size": "64MB"}, "64MB"},
		{map[string]string{"work_mem": "8MB"}, "1GB"},
	} {
		cfg.Auto.Patroni.Parameters = tc.params
		b, err := RenderPatroni(cfg, secrets)
		if err != nil {
			t.Fatal(err)
		}
		var y struct {
			Bootstrap struct {
				DCS struct {
					Postgresql struct {
						Parameters map[string]any `yaml:"parameters"`
					} `yaml:"postgresql"`
				} `yaml:"dcs"`
			} `yaml:"bootstrap"`
			Postgresql struct {
				Parameters map[string]any `yaml:"parameters"`
			} `yaml:"postgresql"`
		}
		if err := yaml.Unmarshal(b, &y); err != nil {
			t.Fatal(err)
		}
		if got, ok := y.Bootstrap.DCS.Postgresql.Parameters["wal_keep_size"]; !ok || got != tc.want {
			t.Errorf("parameters %v: bootstrap.dcs.postgresql.parameters.wal_keep_size = %#v, want %q", tc.params, got, tc.want)
		}
		if got, ok := y.Postgresql.Parameters["wal_keep_size"]; ok {
			t.Errorf("parameters %v: postgresql.parameters.wal_keep_size = %#v; Patroni discards it there", tc.params, got)
		}
		if tc.params["work_mem"] != "" && y.Postgresql.Parameters["work_mem"] != "8MB" {
			t.Errorf("work_mem is missing from the local parameters: %v", y.Postgresql.Parameters)
		}
	}
}

// TestCarryLeavesWALKeepSize: adoption never carries the manual-mode
// primary's wal_keep_size (Postgres's 0 there), which would undo the
// default.
func TestCarryLeavesWALKeepSize(t *testing.T) {
	carry, overridden := Carry(testConfig(t, "home"), map[string]string{"wal_keep_size": "0", "max_connections": "300"})
	if _, ok := carry["wal_keep_size"]; ok || carry["max_connections"] != "300" || len(overridden) != 0 {
		t.Errorf("carry = %v, overridden = %v; want max_connections only", carry, overridden)
	}
}

func TestClusterParametersBrokenAdopted(t *testing.T) {
	cfg := testConfig(t, "home")
	if err := os.MkdirAll(cfg.Auto.Dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(Path(cfg.Auto.Dir, FileAdopted), []byte("parameters: ["), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ClusterParameters(cfg); err == nil {
		t.Fatal("a broken adopted-parameters.yaml was ignored")
	}
}

func TestRenderPatroniParametersAndIgnoreSlots(t *testing.T) {
	cfg := testConfig(t, "home")
	cfg.Auto.Patroni.Parameters = map[string]string{"max_connections": "200"}
	if err := SaveAdopted(cfg.Auto.Dir, Adopted{Parameters: map[string]string{"max_connections": "300", "max_wal_senders": "20"}}); err != nil {
		t.Fatal(err)
	}
	secrets, err := NewSecrets("")
	if err != nil {
		t.Fatal(err)
	}
	b, err := RenderPatroni(cfg, secrets)
	if err != nil {
		t.Fatal(err)
	}
	var y struct {
		Bootstrap struct {
			DCS struct {
				Postgresql struct {
					Parameters map[string]any `yaml:"parameters"`
				} `yaml:"postgresql"`
				IgnoreSlots []struct {
					Name string `yaml:"name"`
					Type string `yaml:"type"`
				} `yaml:"ignore_slots"`
			} `yaml:"dcs"`
		} `yaml:"bootstrap"`
	}
	if err := yaml.Unmarshal(b, &y); err != nil {
		t.Fatal(err)
	}
	params := y.Bootstrap.DCS.Postgresql.Parameters
	for k, want := range map[string]string{"max_connections": "200", "max_wal_senders": "20", "max_slot_wal_keep_size": "8GB"} {
		if got := fmt.Sprint(params[k]); got != want {
			t.Errorf("bootstrap.dcs.postgresql.parameters.%s = %q, want %q", k, got, want)
		}
	}
	var names []string
	for _, s := range y.Bootstrap.DCS.IgnoreSlots {
		if s.Type != "physical" {
			t.Errorf("ignored slot %s has type %q", s.Name, s.Type)
		}
		names = append(names, s.Name)
	}
	slices.Sort(names)
	if want := []string{"synha_home", "synha_vps"}; !slices.Equal(names, want) {
		t.Errorf("ignore_slots = %v, want %v", names, want)
	}
}

func TestPatroniConfigRefusesWitness(t *testing.T) {
	cfg := testConfig(t, "witness")
	if _, err := PatroniConfig(cfg, Secrets{}); err == nil {
		t.Fatal("rendered Patroni for a witness")
	}
	cfg = testConfig(t, "home")
	if _, err := PatroniConfig(cfg, Secrets{}); err == nil {
		t.Fatal("rendered Patroni with empty secrets")
	}
}
