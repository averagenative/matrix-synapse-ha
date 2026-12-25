package patroni

import (
	"os"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func goodConfig() Config {
	return Config{
		Scope: "synha", Name: "node-a", DataDir: "/var/lib/postgresql/data",
		RESTListen: "0.0.0.0:8008", RESTConnect: "100.64.0.1:8009", RESTUsername: "synha", RESTPassword: "rest-secret",
		PGListen: "0.0.0.0:5432", PGConnect: "100.64.0.1:5432",
		EtcdHosts:  []string{"100.64.0.1:2379", "100.64.0.2:2379", "100.64.0.3:2379"},
		EtcdCAFile: "/etc/patroni/ca.pem", EtcdCertFile: "/etc/patroni/etcd.pem", EtcdKeyFile: "/etc/patroni/etcd-key.pem",
		Superuser: "synapse", ReplicationUser: "replicator", ReplicationPassword: "repl-secret",
		RewindUser: "rewinder", RewindPassword: "rew-secret",
		TTL: 30, LoopWait: 10, RetryTimeout: 10, MaximumLagOnFailover: 1048576, SynchronousMode: true, Watchdog: true,
	}
}

func parse(t *testing.T, b []byte) map[string]any {
	t.Helper()
	var m map[string]any
	if err := yaml.Unmarshal(b, &m); err != nil {
		t.Fatalf("not valid YAML: %v\n%s", err, b)
	}
	return m
}

func sub(t *testing.T, m map[string]any, keys ...string) map[string]any {
	t.Helper()
	for _, k := range keys {
		v, ok := m[k].(map[string]any)
		if !ok {
			t.Fatalf("%q is not a mapping in %v", k, m)
		}
		m = v
	}
	return m
}

func TestRenderKeys(t *testing.T) {
	out, err := Render(goodConfig())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(out), "#") || !strings.Contains(strings.SplitN(string(out), "\n\n", 2)[0], "0600") {
		t.Errorf("header comment missing the 0600 note:\n%s", out)
	}
	// PyYAML (YAML 1.1) reads unquoted on/off as booleans, so string values must stay quoted.
	for _, want := range []string{`hot_standby: "on"`, `wal_log_hints: "on"`, `mode: "automatic"`} {
		if !strings.Contains(string(out), want) {
			t.Errorf("output lacks %s", want)
		}
	}
	m := parse(t, out)
	if m["scope"] != "synha" || m["name"] != "node-a" {
		t.Errorf("scope/name: %v %v", m["scope"], m["name"])
	}
	if _, ok := m["etcd"]; ok {
		t.Error("etcd (v2) section present")
	}
	etcd := sub(t, m, "etcd3")
	if etcd["protocol"] != "https" || etcd["cacert"] != "/etc/patroni/ca.pem" ||
		etcd["cert"] != "/etc/patroni/etcd.pem" || etcd["key"] != "/etc/patroni/etcd-key.pem" {
		t.Errorf("etcd3: %v", etcd)
	}
	hosts := etcd["hosts"].([]any)
	if len(hosts) != 3 || hosts[0] != "100.64.0.1:2379" {
		t.Errorf("hosts: %v", hosts)
	}
	rest := sub(t, m, "restapi")
	if rest["listen"] != "0.0.0.0:8008" || rest["connect_address"] != "100.64.0.1:8009" {
		t.Errorf("restapi: %v", rest)
	}
	auth := sub(t, rest, "authentication")
	if auth["username"] != "synha" || auth["password"] != "rest-secret" {
		t.Errorf("restapi.authentication: %v", auth)
	}

	pg := sub(t, m, "postgresql")
	if pg["data_dir"] != "/var/lib/postgresql/data" || pg["listen"] != "0.0.0.0:5432" || pg["connect_address"] != "100.64.0.1:5432" {
		t.Errorf("postgresql: %v", pg)
	}
	if pg["use_unix_socket"] != true || pg["use_pg_rewind"] != true || pg["use_slots"] != true {
		t.Errorf("postgresql flags: %v", pg)
	}
	if _, ok := pg["use_unix_socket_repl"]; ok {
		t.Error("use_unix_socket_repl must not be set")
	}
	// The clone asks for a fast checkpoint and nothing else: Patroni passes
	// each key as --key=value to pg_basebackup, and it keeps its own
	// replica method (basebackup) and wal-method.
	if bb := sub(t, pg, "basebackup"); len(bb) != 1 || bb["checkpoint"] != "fast" {
		t.Errorf("postgresql.basebackup: %v, want only checkpoint: fast", bb)
	}
	if _, ok := pg["create_replica_methods"]; ok {
		t.Error("create_replica_methods must not be set")
	}
	if _, ok := sub(t, m, "bootstrap", "dcs", "postgresql")["basebackup"]; ok {
		t.Error("basebackup belongs in the local postgresql section, not bootstrap.dcs")
	}
	su := sub(t, pg, "authentication", "superuser")
	if su["username"] != "synapse" {
		t.Errorf("superuser: %v", su)
	}
	if _, ok := su["password"]; ok {
		t.Error("superuser has a password")
	}
	repl := sub(t, pg, "authentication", "replication")
	rew := sub(t, pg, "authentication", "rewind")
	if repl["username"] != "replicator" || repl["password"] != "repl-secret" || rew["username"] != "rewinder" || rew["password"] != "rew-secret" {
		t.Errorf("auth: %v %v", repl, rew)
	}
	params := sub(t, pg, "parameters")
	want := map[string]any{"wal_level": "replica", "hot_standby": "on", "wal_log_hints": "on", "max_wal_senders": 10, "max_replication_slots": 10}
	for k, v := range want {
		if params[k] != v {
			t.Errorf("parameters[%s] = %#v, want %#v", k, params[k], v)
		}
	}
	var hba []string
	for _, l := range pg["pg_hba"].([]any) {
		hba = append(hba, l.(string))
	}
	wantHBA := []string{
		"local all all trust",
		"host replication replicator 0.0.0.0/0 scram-sha-256",
		"host replication replicator ::/0 scram-sha-256",
		"host postgres rewinder 0.0.0.0/0 scram-sha-256",
		"host postgres rewinder ::/0 scram-sha-256",
	}
	if strings.Join(hba, "|") != strings.Join(wantHBA, "|") {
		t.Errorf("pg_hba = %v", hba)
	}

	dcs := sub(t, m, "bootstrap", "dcs")
	if dcs["ttl"] != 30 || dcs["loop_wait"] != 10 || dcs["retry_timeout"] != 10 ||
		dcs["maximum_lag_on_failover"] != 1048576 || dcs["synchronous_mode"] != true || dcs["check_timeline"] != true {
		t.Errorf("bootstrap.dcs: %v", dcs)
	}
	dpg := sub(t, dcs, "postgresql")
	if dpg["use_pg_rewind"] != true || dpg["use_slots"] != true || sub(t, dpg, "parameters")["wal_log_hints"] != "on" {
		t.Errorf("bootstrap.dcs.postgresql: %v", dpg)
	}
	initdb := sub(t, m, "bootstrap")["initdb"].([]any)
	var enc, loc string
	for _, e := range initdb {
		if mm, ok := e.(map[string]any); ok {
			if v, ok := mm["encoding"].(string); ok {
				enc = v
			}
			if v, ok := mm["locale"].(string); ok {
				loc = v
			}
		}
	}
	if enc != "UTF8" || loc != "C" {
		t.Errorf("initdb encoding %q locale %q: %v", enc, loc, initdb)
	}
	if _, ok := m["tags"]; ok {
		t.Error("tags must be left at defaults")
	}
	wd := sub(t, m, "watchdog")
	if wd["mode"] != "automatic" || wd["device"] != "/dev/watchdog" {
		t.Errorf("watchdog: %v", wd)
	}
}

func TestRenderOptions(t *testing.T) {
	c := goodConfig()
	c.Watchdog, c.SynchronousMode = false, false
	c.ExtraHBA = []string{"host synapse synapse 10.0.0.0/8 scram-sha-256"}
	out := mustRender(t, c)
	if !strings.Contains(string(out), `mode: "off"`) {
		t.Error("watchdog off must be a quoted string, not a YAML 1.1 boolean")
	}
	m := parse(t, out)
	if sub(t, m, "watchdog")["mode"] != "off" {
		t.Error("watchdog mode should be off")
	}
	if sub(t, m, "bootstrap", "dcs")["synchronous_mode"] != false {
		t.Error("synchronous_mode should be false")
	}
	hba := sub(t, m, "postgresql")["pg_hba"].([]any)
	if hba[len(hba)-1] != "host synapse synapse 10.0.0.0/8 scram-sha-256" {
		t.Errorf("ExtraHBA not appended: %v", hba)
	}
}

func TestRenderPlainEtcdAndDefaults(t *testing.T) {
	c := goodConfig()
	c.EtcdCAFile, c.EtcdCertFile, c.EtcdKeyFile = "", "", ""
	c.RESTUsername, c.RESTPassword = "", ""
	c.TTL, c.LoopWait, c.RetryTimeout, c.MaximumLagOnFailover = 0, 0, 0, 0
	m := parse(t, mustRender(t, c))
	etcd := sub(t, m, "etcd3")
	for _, k := range []string{"protocol", "cacert", "cert", "key"} {
		if _, ok := etcd[k]; ok {
			t.Errorf("etcd3.%s present for plain HTTP", k)
		}
	}
	if _, ok := sub(t, m, "restapi")["authentication"]; ok {
		t.Error("restapi.authentication present without credentials")
	}
	dcs := sub(t, m, "bootstrap", "dcs")
	if dcs["ttl"] != 30 || dcs["loop_wait"] != 10 || dcs["retry_timeout"] != 10 || dcs["maximum_lag_on_failover"] != 1048576 ||
		dcs["check_timeline"] != true {
		t.Errorf("defaults: %v", dcs)
	}
}

func mustRender(t *testing.T, c Config) []byte {
	t.Helper()
	b, err := Render(c)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestRenderSecretsRoundTrip(t *testing.T) {
	secrets := []string{
		`*star:colon # hash "dq" 'sq'`,
		`*`, `yes`, `on`, `123`, `null`, `-`, `a: b`, `#c`, `p@ss'w"rd\n`, `{x: [y]}`, `! tag`, `& anchor`,
		`  lead and trail  `, `%percent`, `é€ünï`, "tab\there", `a\b`,
	}
	for _, s := range secrets {
		c := goodConfig()
		c.RESTPassword, c.ReplicationPassword, c.RewindPassword = s, s+"1", "2"+s
		m := parse(t, mustRender(t, c))
		pg := sub(t, m, "postgresql", "authentication")
		if got := sub(t, m, "restapi", "authentication")["password"]; got != s {
			t.Errorf("rest password %q -> %#v", s, got)
		}
		if got := sub(t, pg, "replication")["password"]; got != s+"1" {
			t.Errorf("replication password %q -> %#v", s+"1", got)
		}
		if got := sub(t, pg, "rewind")["password"]; got != "2"+s {
			t.Errorf("rewind password %q -> %#v", "2"+s, got)
		}
	}
}

func TestRenderRejectsInvalid(t *testing.T) {
	c := goodConfig()
	c.Name = ""
	if _, err := Render(c); err == nil {
		t.Fatal("Render accepted an invalid config")
	}
}

func TestValidate(t *testing.T) {
	cases := []struct {
		name string
		mut  func(*Config)
		want string // substring of the error, "" for valid
	}{
		{"good", func(*Config) {}, ""},
		{"example 20/5/5", func(c *Config) { c.TTL, c.LoopWait, c.RetryTimeout = 20, 5, 5 }, ""},
		{"no scope", func(c *Config) { c.Scope = "" }, "Scope"},
		{"bad scope", func(c *Config) { c.Scope = "a b" }, "Scope"},
		{"no name", func(c *Config) { c.Name = "" }, "Name"},
		{"bad name", func(c *Config) { c.Name = "a/b" }, "Name"},
		{"no datadir", func(c *Config) { c.DataDir = "" }, "DataDir"},
		{"relative datadir", func(c *Config) { c.DataDir = "data" }, "absolute"},
		{"no rest listen", func(c *Config) { c.RESTListen = "" }, "RESTListen"},
		{"rest connect no port", func(c *Config) { c.RESTConnect = "host" }, "RESTConnect"},
		{"rest connect bad port", func(c *Config) { c.RESTConnect = "h:99999" }, "bad port"},
		{"pg listen bad", func(c *Config) { c.PGListen = "0.0.0.0:abc" }, "PGListen"},
		{"pg connect no host", func(c *Config) { c.PGConnect = ":5432" }, "host is empty"},
		{"rest user without password", func(c *Config) { c.RESTPassword = "" }, "together"},
		{"rest user with colon", func(c *Config) { c.RESTUsername = "a:b" }, "':'"},
		{"no etcd", func(c *Config) { c.EtcdHosts = nil }, "EtcdHosts"},
		{"bad etcd host", func(c *Config) { c.EtcdHosts = []string{"a:2379", "b"} }, "EtcdHosts[1]"},
		{"partial tls", func(c *Config) { c.EtcdKeyFile = "" }, "together"},
		{"no tls", func(c *Config) { c.EtcdCAFile, c.EtcdCertFile, c.EtcdKeyFile = "", "", "" }, ""},
		{"no superuser", func(c *Config) { c.Superuser = "" }, "Superuser"},
		{"role with space", func(c *Config) { c.ReplicationUser = "a b" }, "ReplicationUser"},
		{"no repl password", func(c *Config) { c.ReplicationPassword = "" }, "ReplicationPassword"},
		{"newline in password", func(c *Config) { c.RewindPassword = "a\nb" }, "newline"},
		{"no rewind user", func(c *Config) { c.RewindUser = "" }, "RewindUser"},
		{"multi-line hba", func(c *Config) { c.ExtraHBA = []string{"a\nb"} }, "ExtraHBA"},
		{"ttl too small", func(c *Config) { c.TTL, c.LoopWait, c.RetryTimeout = 20, 10, 10 }, "too small"},
		{"ttl below minimum", func(c *Config) { c.TTL = 10; c.LoopWait = 1; c.RetryTimeout = 3 }, "minimum is 20"},
		{"retry below minimum", func(c *Config) { c.RetryTimeout = 2 }, "RetryTimeout"},
		{"negative lag", func(c *Config) { c.MaximumLagOnFailover = -1 }, "MaximumLag"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := goodConfig()
			tc.mut(&c)
			err := c.Validate()
			switch {
			case tc.want == "" && err != nil:
				t.Fatalf("unexpected error: %v", err)
			case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
				t.Fatalf("error %v, want substring %q", err, tc.want)
			}
		})
	}
}

func TestRenderWritesToFileMode(t *testing.T) {
	// The caller owns the file mode; make sure the output is plain text it can write with 0600.
	p := t.TempDir() + "/patroni.yml"
	if err := os.WriteFile(p, mustRender(t, goodConfig()), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestRenderWatchdogMode(t *testing.T) {
	for _, mode := range []string{WatchdogOff, WatchdogAutomatic, WatchdogRequired} {
		c := goodConfig()
		c.Watchdog, c.WatchdogMode = false, mode
		out, err := Render(c)
		if err != nil {
			t.Fatal(err)
		}
		var m map[string]any
		if err := yaml.Unmarshal(out, &m); err != nil {
			t.Fatal(err)
		}
		if got := sub(t, m, "watchdog")["mode"]; got != mode {
			t.Errorf("mode %s rendered as %v", mode, got)
		}
	}
	c := goodConfig()
	c.WatchdogMode = "sometimes"
	if err := c.Validate(); err == nil {
		t.Error("an unknown watchdog mode must be refused")
	}
}
