package patroni

import (
	"strings"
	"testing"
)

func TestRenderParameters(t *testing.T) {
	c := goodConfig()
	c.Parameters = map[string]string{
		"max_connections":        "200",
		"max_wal_senders":        "16",
		"shared_buffers":         "1GB",
		"max_slot_wal_keep_size": "8GB",
		"wal_keep_size":          "1GB",
	}
	m := parse(t, mustRender(t, c))

	dcs := sub(t, m, "bootstrap", "dcs", "postgresql", "parameters")
	for k, want := range map[string]any{
		"max_connections": "200", "max_wal_senders": "16", "shared_buffers": "1GB",
		"max_slot_wal_keep_size": "8GB", "wal_level": "replica", "max_replication_slots": 10,
		"wal_keep_size": "1GB",
	} {
		if dcs[k] != want {
			t.Errorf("bootstrap.dcs parameter %s = %#v, want %#v", k, dcs[k], want)
		}
	}

	local := sub(t, m, "postgresql", "parameters")
	for _, k := range []string{"max_connections", "wal_keep_size"} {
		if _, ok := local[k]; ok {
			t.Errorf("local parameters carry the command-line option %s, which Patroni discards there: %v", k, local)
		}
	}
	if local["max_wal_senders"] != 10 {
		t.Errorf("local max_wal_senders = %#v; a command-line option from Parameters belongs in the DCS only", local["max_wal_senders"])
	}
	for _, k := range []string{"shared_buffers", "max_slot_wal_keep_size"} {
		if local[k] != c.Parameters[k] {
			t.Errorf("local parameter %s = %#v, want %q", k, local[k], c.Parameters[k])
		}
	}
}

func TestRenderParametersOrderIsStable(t *testing.T) {
	c := goodConfig()
	c.Parameters = map[string]string{"work_mem": "8MB", "a_param": "1", "shared_buffers": "1GB", "max_connections": "150"}
	first := string(mustRender(t, c))
	for range 20 {
		if got := string(mustRender(t, c)); got != first {
			t.Fatal("rendering the same parameters twice gave different files")
		}
	}
	if i, j := strings.Index(first, "a_param"), strings.Index(first, "work_mem"); i < 0 || j < 0 || i > j {
		t.Errorf("parameters are not in name order:\n%s", first)
	}
}

func TestRenderIgnoreSlots(t *testing.T) {
	c := goodConfig()
	c.IgnoreSlots = []string{"synha_vps", "synha_home"}
	m := parse(t, mustRender(t, c))
	dcs := sub(t, m, "bootstrap", "dcs")
	got, ok := dcs["ignore_slots"].([]any)
	if !ok || len(got) != 2 {
		t.Fatalf("ignore_slots = %#v", dcs["ignore_slots"])
	}
	for i, name := range c.IgnoreSlots {
		e, _ := got[i].(map[string]any)
		if e["name"] != name || e["type"] != "physical" {
			t.Errorf("ignore_slots[%d] = %#v, want name %s type physical", i, got[i], name)
		}
	}

	c.IgnoreSlots = nil
	if _, ok := sub(t, parse(t, mustRender(t, c)), "bootstrap", "dcs")["ignore_slots"]; ok {
		t.Error("ignore_slots rendered although none were configured")
	}
}

func TestValidateParameters(t *testing.T) {
	for _, tc := range []struct {
		params map[string]string
		want   string
	}{
		{map[string]string{"Max_Connections": "1"}, "not a Postgres parameter name"},
		{map[string]string{"hot_standby": "off"}, "set by Patroni or synha"},
		{map[string]string{"synchronous_standby_names": "*"}, "set by Patroni or synha"},
		{map[string]string{"work_mem": ""}, "non-empty line"},
		{map[string]string{"work_mem": "1\nfoo = 2"}, "non-empty line"},
		{map[string]string{"wal_level": "minimal"}, "replica or logical"},
	} {
		c := goodConfig()
		c.Parameters = tc.params
		err := c.Validate()
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("Parameters %v: error %v, want one containing %q", tc.params, err, tc.want)
		}
	}
	c := goodConfig()
	c.Parameters = map[string]string{"wal_level": "logical", "pg_stat_statements.max": "5000"}
	if err := c.Validate(); err != nil {
		t.Errorf("valid parameters rejected: %v", err)
	}
	c.IgnoreSlots = []string{"Bad-Slot"}
	if err := c.Validate(); err == nil {
		t.Error("an invalid slot name in IgnoreSlots was accepted")
	}
}

func TestCommandLineOptions(t *testing.T) {
	for _, name := range []string{"max_connections", "MAX_CONNECTIONS", "wal_keep_size", "max_worker_processes"} {
		if !IsCommandLineOption(name) {
			t.Errorf("%s is a Patroni command-line option", name)
		}
	}
	if IsCommandLineOption("shared_buffers") {
		t.Error("shared_buffers is not a Patroni command-line option")
	}
}
