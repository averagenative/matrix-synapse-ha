package auto

import (
	"crypto/tls"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/pki"
)

var testNow = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// testConfig returns the configuration of one of three nodes ("home", "vps"
// or "witness") with its own directories under root.
func testConfig(t *testing.T, node string) config.Config {
	t.Helper()
	root := t.TempDir()
	c := config.Default()
	c.NodeID = node
	c.Mode = config.ModeAuto
	if node == "witness" {
		c.Mode = config.ModeWitness
	}
	c.Auto.Cluster = "testcluster"
	c.Auto.Dir = filepath.Join(root, "auto")
	c.Auto.Members = []config.Member{
		{NodeID: "home", Address: "100.64.0.1", Role: config.RoleData},
		{NodeID: "vps", Address: "100.64.0.2", Role: config.RoleData},
		{NodeID: "witness", Address: "100.64.0.3", Role: config.RoleWitness},
	}
	for _, m := range c.Auto.Members {
		if m.NodeID == node {
			c.PrivateAddress = m.Address
			c.Postgres.AdvertiseAddress = net.JoinHostPort(m.Address, "5432")
		}
	}
	c.StateDir = filepath.Join(root, "state")
	c.ClusterTokenFile = filepath.Join(root, "token")
	c.Postgres.ReplicationPasswordFile = filepath.Join(root, "replication-password")
	c.Postgres.Superuser = "synapse"
	c.Listen.Peer = "0.0.0.0:7480"
	c.Synapse.StopTimeout = 5 * time.Second // must fit inside ttl - loop_wait - retry_timeout
	if err := c.Validate(); err != nil {
		t.Fatalf("test configuration: %v", err)
	}
	if node == "home" {
		// The issuing node's cluster token, which `synha auto init` creates
		// and data bundles carry.
		if err := WriteSecretFile(c.ClusterTokenFile, "test-cluster-token"); err != nil {
			t.Fatal(err)
		}
	}
	return c
}

func mode(t *testing.T, path string) os.FileMode {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Mode().Perm()
}

func TestInitWritesLayout(t *testing.T) {
	cfg := testConfig(t, "home")
	if err := Init(cfg, testNow); err != nil {
		t.Fatal(err)
	}
	d := cfg.Auto.Dir
	for f, want := range map[string]os.FileMode{
		FileCACert: 0o644, FileCAKey: 0o600, FileCert: 0o644, FileKey: 0o600, FileSecrets: 0o600, FileEtcdEnv: 0o644,
		"patroni/patroni.yml": 0o600, "patroni/tls/ca.crt": 0o644, "patroni/tls/node.crt": 0o644, "patroni/tls/node.key": 0o600,
		"../replication-password": 0o600,
	} {
		if got := mode(t, filepath.Join(d, f)); got != want {
			t.Errorf("%s mode = %04o, want %04o", f, got, want)
		}
	}
	rt, err := LoadRuntime(d)
	if err != nil {
		t.Fatal(err)
	}
	for name, v := range map[string]string{
		"rest": rt.Secrets.PatroniRESTPassword, "rewind": rt.Secrets.RewindPassword, "replication": rt.Secrets.ReplicationPassword,
	} {
		if len(v) < 32 || strings.Trim(v, passwordAlphabet) != "" {
			t.Errorf("%s password %q: want at least 32 characters from the safe alphabet", name, v)
		}
	}
	if rt.Secrets.PatroniRESTUser != "synha" || rt.Secrets.RewindUser != "synha_rewind" {
		t.Errorf("users = %q, %q", rt.Secrets.PatroniRESTUser, rt.Secrets.RewindUser)
	}
	if pw, _ := ReadSecretFile(cfg.Postgres.ReplicationPasswordFile); pw != rt.Secrets.ReplicationPassword {
		t.Error("the replication password file does not hold the generated password")
	}
}

func TestInitRefusesToOverwrite(t *testing.T) {
	cfg := testConfig(t, "home")
	if err := Init(cfg, testNow); err != nil {
		t.Fatal(err)
	}
	before, _ := os.ReadFile(Path(cfg.Auto.Dir, FileCAKey))
	if err := Init(cfg, testNow); err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("second Init: %v", err)
	}
	after, _ := os.ReadFile(Path(cfg.Auto.Dir, FileCAKey))
	if string(before) != string(after) {
		t.Fatal("a refused Init changed the CA key")
	}
	if err := Init(cfg, testNow, WithForce()); err != nil {
		t.Fatalf("forced Init: %v", err)
	}
	after, _ = os.ReadFile(Path(cfg.Auto.Dir, FileCAKey))
	if string(before) == string(after) {
		t.Fatal("a forced Init kept the old CA")
	}
}

func TestInitRefusesWrongNodes(t *testing.T) {
	if err := Init(testConfig(t, "witness"), testNow); err == nil {
		t.Fatal("Init ran on a witness")
	}
	cfg := testConfig(t, "home")
	cfg.Mode = config.ModeManual
	if err := Init(cfg, testNow); err == nil {
		t.Fatal("Init ran in manual mode")
	}
}

func TestInitKeepsExistingReplicationPassword(t *testing.T) {
	cfg := testConfig(t, "home")
	if err := WriteSecretFile(cfg.Postgres.ReplicationPasswordFile, "already-in-use-by-the-standby"); err != nil {
		t.Fatal(err)
	}
	if err := Init(cfg, testNow); err != nil {
		t.Fatal(err)
	}
	s, err := LoadSecrets(cfg.Auto.Dir)
	if err != nil {
		t.Fatal(err)
	}
	if s.ReplicationPassword != "already-in-use-by-the-standby" {
		t.Fatalf("replication password = %q", s.ReplicationPassword)
	}
	yml, _ := os.ReadFile(Path(cfg.Auto.Dir, DirPatroni, FilePatroniConfig))
	if !strings.Contains(string(yml), "already-in-use-by-the-standby") {
		t.Fatal("patroni.yml does not use the existing replication password")
	}
}

func TestEtcdEnv(t *testing.T) {
	cfg := testConfig(t, "vps")
	b, err := EtcdEnv(cfg)
	if err != nil {
		t.Fatal(err)
	}
	env := map[string]string{}
	for _, l := range strings.Split(string(b), "\n") {
		if l == "" || strings.HasPrefix(l, "#") {
			continue
		}
		k, v, ok := strings.Cut(l, "=")
		if !ok {
			t.Fatalf("bad line %q", l)
		}
		env[k] = v
	}
	want := map[string]string{
		"ETCD_NAME":                        "vps",
		"ETCD_DATA_DIR":                    "/etcd-data",
		"ETCD_LISTEN_PEER_URLS":            "https://0.0.0.0:2380",
		"ETCD_LISTEN_CLIENT_URLS":          "https://0.0.0.0:2379",
		"ETCD_INITIAL_ADVERTISE_PEER_URLS": "https://100.64.0.2:2380",
		"ETCD_ADVERTISE_CLIENT_URLS":       "https://100.64.0.2:2379",
		"ETCD_INITIAL_CLUSTER":             "home=https://100.64.0.1:2380,vps=https://100.64.0.2:2380,witness=https://100.64.0.3:2380",
		"ETCD_INITIAL_CLUSTER_STATE":       "new",
		"ETCD_INITIAL_CLUSTER_TOKEN":       "testcluster",
		"ETCD_CLIENT_CERT_AUTH":            "true",
		"ETCD_PEER_CLIENT_CERT_AUTH":       "true",
		"ETCD_TRUSTED_CA_FILE":             "/etc/synha-etcd/ca.crt",
		"ETCD_PEER_TRUSTED_CA_FILE":        "/etc/synha-etcd/ca.crt",
		"ETCD_CERT_FILE":                   "/etc/synha-etcd/node.crt",
		"ETCD_PEER_CERT_FILE":              "/etc/synha-etcd/node.crt",
		"ETCD_KEY_FILE":                    "/etc/synha-etcd/node.key",
		"ETCD_PEER_KEY_FILE":               "/etc/synha-etcd/node.key",
		"ETCD_HEARTBEAT_INTERVAL":          "500",
		"ETCD_ELECTION_TIMEOUT":            "5000",
		"ETCD_AUTO_COMPACTION_MODE":        "periodic",
		"ETCD_AUTO_COMPACTION_RETENTION":   "1h",
		"ETCD_QUOTA_BACKEND_BYTES":         "2147483648",
		"ETCD_SNAPSHOT_COUNT":              "10000",
	}
	for k, v := range want {
		if env[k] != v {
			t.Errorf("%s = %q, want %q", k, env[k], v)
		}
	}
	if len(env) != len(want) {
		t.Errorf("%d variables, want %d: %v", len(env), len(want), env)
	}
}

func TestPatroniConfigRendersAndParses(t *testing.T) {
	cfg := testConfig(t, "home")
	cfg.Replication.Synchronous = true
	if err := Init(cfg, testNow); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(Path(cfg.Auto.Dir, DirPatroni, FilePatroniConfig))
	if err != nil {
		t.Fatal(err)
	}
	var y struct {
		Scope string `yaml:"scope"`
		Name  string `yaml:"name"`
		Etcd3 struct {
			Hosts    []string `yaml:"hosts"`
			Protocol string   `yaml:"protocol"`
			CACert   string   `yaml:"cacert"`
			Cert     string   `yaml:"cert"`
			Key      string   `yaml:"key"`
		} `yaml:"etcd3"`
		RestAPI struct {
			Listen  string                    `yaml:"listen"`
			Connect string                    `yaml:"connect_address"`
			Auth    struct{ Username string } `yaml:"authentication"`
		} `yaml:"restapi"`
		Bootstrap struct {
			DCS struct {
				TTL  int  `yaml:"ttl"`
				Sync bool `yaml:"synchronous_mode"`
			} `yaml:"dcs"`
		} `yaml:"bootstrap"`
		Postgres struct {
			DataDir string   `yaml:"data_dir"`
			Connect string   `yaml:"connect_address"`
			HBA     []string `yaml:"pg_hba"`
			Auth    struct {
				Superuser struct{ Username string } `yaml:"superuser"`
				Repl      struct{ Username string } `yaml:"replication"`
				Rewind    struct{ Username string } `yaml:"rewind"`
			} `yaml:"authentication"`
		} `yaml:"postgresql"`
		Watchdog struct{ Mode string } `yaml:"watchdog"`
	}
	if err := yaml.Unmarshal(b, &y); err != nil {
		t.Fatal(err)
	}
	if y.Scope != "testcluster" || y.Name != "home" {
		t.Errorf("scope/name = %q/%q", y.Scope, y.Name)
	}
	if got := strings.Join(y.Etcd3.Hosts, ","); got != "100.64.0.1:2379,100.64.0.2:2379,100.64.0.3:2379" {
		t.Errorf("etcd hosts = %s", got)
	}
	if y.Etcd3.Protocol != "https" || y.Etcd3.CACert != "/run/patroni/tls/ca.crt" ||
		y.Etcd3.Cert != "/run/patroni/tls/node.crt" || y.Etcd3.Key != "/run/patroni/tls/node.key" {
		t.Errorf("etcd tls = %+v", y.Etcd3)
	}
	if y.RestAPI.Listen != "0.0.0.0:8008" || y.RestAPI.Connect != "100.64.0.1:8009" || y.RestAPI.Auth.Username != "synha" {
		t.Errorf("restapi = %+v", y.RestAPI)
	}
	if y.Postgres.Connect != "100.64.0.1:5432" || y.Postgres.DataDir != "/var/lib/postgresql/data" {
		t.Errorf("postgresql = %+v", y.Postgres)
	}
	if y.Postgres.Auth.Superuser.Username != "synapse" || y.Postgres.Auth.Repl.Username != "synha_repl" || y.Postgres.Auth.Rewind.Username != "synha_rewind" {
		t.Errorf("users = %+v", y.Postgres.Auth)
	}
	if !y.Bootstrap.DCS.Sync || y.Bootstrap.DCS.TTL != 30 || y.Watchdog.Mode != "off" {
		t.Errorf("dcs/watchdog = %+v %+v", y.Bootstrap.DCS, y.Watchdog)
	}
	if !strings.Contains(strings.Join(y.Postgres.HBA, "\n"), ClientHBALine) {
		t.Errorf("pg_hba lacks %q: %v", ClientHBALine, y.Postgres.HBA)
	}
}

func TestWitnessBundleHoldsNoSecrets(t *testing.T) {
	first := testConfig(t, "home")
	if err := Init(first, testNow); err != nil {
		t.Fatal(err)
	}
	b, err := IssueBundle(first, "witness", testNow)
	if err != nil {
		t.Fatal(err)
	}
	if b.Secrets != nil || b.Role != config.RoleWitness {
		t.Fatalf("witness bundle: %+v", b)
	}
	s, _ := LoadSecrets(first.Auto.Dir)
	blob := b.CACert + b.Cert + b.Key + b.NodeID + b.Cluster
	for _, secret := range []string{s.ReplicationPassword, s.RewindPassword, s.PatroniRESTPassword} {
		if strings.Contains(blob, secret) {
			t.Fatal("the witness bundle contains a secret")
		}
	}
	if strings.Contains(b.CACert, "PRIVATE KEY") {
		t.Fatal("the bundle contains the CA key")
	}

	w := testConfig(t, "witness")
	if err := b.Install(w); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{FileSecrets, FileCAKey, "patroni"} {
		if exists(Path(w.Auto.Dir, f)) {
			t.Errorf("the witness has %s", f)
		}
	}
	for _, f := range []string{FileCACert, FileCert, FileKey, FileEtcdEnv} {
		if !exists(Path(w.Auto.Dir, f)) {
			t.Errorf("the witness lacks %s", f)
		}
	}
	if mode(t, Path(w.Auto.Dir, FileKey)) != 0o600 {
		t.Error("witness key is not 0600")
	}
	if exists(w.Postgres.ReplicationPasswordFile) {
		t.Error("the witness got a replication password")
	}
}

func TestIssueBundleRefusals(t *testing.T) {
	first := testConfig(t, "home")
	if _, err := IssueBundle(first, "vps", testNow); err == nil || !strings.Contains(err.Error(), "did not run") {
		t.Fatalf("issuing without a CA: %v", err)
	}
	if err := Init(first, testNow); err != nil {
		t.Fatal(err)
	}
	if _, err := IssueBundle(first, "stranger", testNow); err == nil || !strings.Contains(err.Error(), "not listed") {
		t.Fatalf("unknown member: %v", err)
	}
	if _, err := IssueBundle(first, "home", testNow); err == nil {
		t.Fatal("issued a bundle to itself")
	}
}

func TestInstallRefusesMismatches(t *testing.T) {
	first := testConfig(t, "home")
	if err := Init(first, testNow); err != nil {
		t.Fatal(err)
	}
	b, err := IssueBundle(first, "vps", testNow)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Install(testConfig(t, "witness")); err == nil {
		t.Fatal("installed a vps bundle on the witness")
	}
	other := testConfig(t, "vps")
	other.Auto.Cluster = "another"
	if err := b.Install(other); err == nil {
		t.Fatal("installed a bundle for another cluster")
	}
	if err := b.Install(first); err == nil {
		t.Fatal("installed a bundle on the issuing node")
	}
	noSecrets := b
	noSecrets.Secrets = nil
	if err := noSecrets.Install(testConfig(t, "vps")); err == nil {
		t.Fatal("installed a data bundle without secrets")
	}
}

// The installed material of a second data node works for mutual TLS against a
// server that uses the first node's material.
func TestInstalledBundleCompletesMutualTLS(t *testing.T) {
	first := testConfig(t, "home")
	if err := Init(first, testNow); err != nil {
		t.Fatal(err)
	}
	b, err := IssueBundle(first, "vps", testNow)
	if err != nil {
		t.Fatal(err)
	}
	second := testConfig(t, "vps")
	if err := b.Install(second); err != nil {
		t.Fatal(err)
	}
	rt, err := LoadRuntime(second.Auto.Dir)
	if err != nil {
		t.Fatalf("LoadRuntime on the second node: %v", err)
	}
	s1, _ := LoadSecrets(first.Auto.Dir)
	if rt.Secrets != s1 {
		t.Error("the second node's secrets differ from the first's")
	}
	if pw, _ := ReadSecretFile(second.Postgres.ReplicationPasswordFile); pw != s1.ReplicationPassword {
		t.Error("the second node's replication password file is not the shared password")
	}
	yml1, _ := os.ReadFile(Path(first.Auto.Dir, DirPatroni, FilePatroniConfig))
	yml2, _ := os.ReadFile(Path(second.Auto.Dir, DirPatroni, FilePatroniConfig))
	if !strings.Contains(string(yml2), `name: "vps"`) || strings.Contains(string(yml2), `name: "home"`) || len(yml1) == 0 {
		t.Error("the second node's patroni.yml does not name the second node")
	}

	ca, _ := os.ReadFile(Path(first.Auto.Dir, FileCACert))
	cert, _ := os.ReadFile(Path(first.Auto.Dir, FileCert))
	key, _ := os.ReadFile(Path(first.Auto.Dir, FileKey))
	srvCfg, err := pki.ServerTLSConfig(ca, cert, key)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := tls.Listen("tcp", "127.0.0.1:0", srvCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				buf := make([]byte, 1)
				if _, err := c.Read(buf); err == nil {
					_, _ = c.Write(buf)
				}
			}()
		}
	}()
	cc := rt.TLS.Clone()
	cc.ServerName = "100.64.0.1" // the first node's address, which its certificate covers
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", ln.Addr().String(), cc)
	if err != nil {
		t.Fatalf("mutual TLS handshake: %v", err)
	}
	if _, err := conn.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Read(make([]byte, 1)); err != nil {
		t.Fatalf("server rejected the second node's certificate: %v", err)
	}
	conn.Close()
}

func TestCheckMaterial(t *testing.T) {
	cfg := testConfig(t, "home")
	if f := CheckMaterial(cfg, testNow); len(f) != 1 || f[0].OK {
		t.Fatalf("before init: %+v", f)
	}
	if err := Init(cfg, testNow); err != nil {
		t.Fatal(err)
	}
	all := func(fs []Finding) bool {
		for _, f := range fs {
			if !f.OK {
				return false
			}
		}
		return true
	}
	if fs := CheckMaterial(cfg, testNow.Add(time.Hour)); !all(fs) {
		t.Fatalf("fresh material: %+v", fs)
	}
	// Eleven months before expiry is fine; 20 days before is not.
	exp, _ := os.ReadFile(Path(cfg.Auto.Dir, FileCert))
	na, _ := pki.Expiry(exp)
	fs := CheckMaterial(cfg, na.Add(-20*24*time.Hour))
	if all(fs) {
		t.Fatalf("a certificate expiring in 20 days passed: %+v", fs)
	}
	// A certificate that is not this node's.
	other := cfg
	other.NodeID = "vps"
	other.PrivateAddress = "100.64.0.2"
	if fs := CheckMaterial(other, testNow.Add(time.Hour)); all(fs) {
		t.Fatalf("another node's certificate passed: %+v", fs)
	}
	// Loose key mode.
	if err := os.Chmod(Path(cfg.Auto.Dir, FileKey), 0o644); err != nil {
		t.Fatal(err)
	}
	if fs := CheckMaterial(cfg, testNow.Add(time.Hour)); all(fs) {
		t.Fatalf("a world-readable key passed: %+v", fs)
	}
}

func TestEnsureClusterToken(t *testing.T) {
	p := filepath.Join(t.TempDir(), "sub", "token")
	tok, created, err := EnsureClusterToken(p)
	if err != nil || !created || len(tok) != 64 {
		t.Fatalf("first: %q %v %v", tok, created, err)
	}
	again, created, err := EnsureClusterToken(p)
	if err != nil || created || again != tok {
		t.Fatalf("second: %q %v %v", again, created, err)
	}
	if mode(t, p) != 0o600 {
		t.Error("token is not 0600")
	}
}

func TestExampleConfigsLoad(t *testing.T) {
	for _, tt := range []struct{ path, mode, role string }{
		{"../../deploy/compose/auto/config.example.yaml", config.ModeAuto, config.RoleData},
		{"../../deploy/compose/auto/witness/config.example.yaml", config.ModeWitness, config.RoleWitness},
	} {
		cfg, err := config.Load(tt.path)
		if err != nil {
			t.Errorf("%s: %v", tt.path, err)
			continue
		}
		self, _ := cfg.Self()
		if cfg.Mode != tt.mode || self.Role != tt.role {
			t.Errorf("%s: mode %s role %s", tt.path, cfg.Mode, self.Role)
		}
		if tt.mode == config.ModeAuto {
			if _, err := EtcdEnv(cfg); err != nil {
				t.Errorf("%s: etcd env: %v", tt.path, err)
			}
			if _, err := PatroniConfig(cfg, Secrets{PatroniRESTUser: "a", PatroniRESTPassword: "b", ReplicationPassword: "c", RewindUser: "d", RewindPassword: "e"}); err != nil {
				t.Errorf("%s: patroni: %v", tt.path, err)
			}
		}
	}
}

// The reference compose files mount what the generated files name.
func TestComposeFilesMatchLayout(t *testing.T) {
	read := func(p string) string {
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	for _, p := range []string{"../../deploy/compose/auto/compose.yaml", "../../deploy/compose/auto/witness/compose.yaml"} {
		c := read(p)
		// The etcd container sees the copies directory, not the files, so a
		// renewed certificate reaches it.
		if want := "/auto/" + DirEtcd + ":" + EtcdMount + ":ro,z"; !strings.Contains(c, want) {
			t.Errorf("%s does not mount %s", p, want)
		}
		if want := "/auto/" + FileEtcdEnv; !strings.Contains(c, want) {
			t.Errorf("%s: etcd env_file is not %s", p, want)
		}
		if !strings.Contains(c, "etcd-data:"+EtcdDataDir) {
			t.Errorf("%s does not mount the etcd data volume at %s", p, EtcdDataDir)
		}
		// D44: v3.5.37 applies the read and write deadlines of the peer
		// streams, so a member cut off by a silent link hears its leader soon
		// after the link is back, on every engine; earlier 3.5 releases do not.
		if want := "image: ${SYNHA_ETCD_IMAGE:-quay.io/coreos/etcd:v3.5.37}\n"; !strings.Contains(c, want) {
			t.Errorf("%s: the etcd image default is not %q (D44)", p, strings.TrimSpace(want))
		}
		// D44 considered net.ipv4.tcp_retries2 and chose the release: one
		// mechanism, and none that can keep etcd from starting.
		if strings.Contains(c, "sysctls") {
			t.Errorf("%s sets sysctls (D44 uses the etcd release instead)", p)
		}
	}
	data := read("../../deploy/compose/auto/compose.yaml")
	if want := "/auto/" + DirPatroni + ":" + PatroniMount + ":ro,z"; !strings.Contains(data, want) {
		t.Errorf("the data node compose file does not mount %s", want)
	}
	cfg, err := config.Load("../../deploy/compose/auto/config.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for want, ok := range map[string]bool{
		"${ETCD_CLIENT_PORT:-" + strconv.Itoa(cfg.Auto.Etcd.ClientPort) + "}":        true,
		"${ETCD_PEER_PORT:-" + strconv.Itoa(cfg.Auto.Etcd.PeerPort) + "}":            true,
		"${PATRONI_REST_PORT:-" + strconv.Itoa(cfg.Auto.Patroni.RESTPort) + "}:8008": true,
		":/etc/synha:z": true,
		// Synapse's lease watcher (D39): the agent writes synapse.lease_dir,
		// Synapse mounts it read-only and names the file, on a tmpfs.
		"synha-lease:" + cfg.Synapse.LeaseDir + "\n":            true,
		"synha-lease:" + cfg.Synapse.LeaseDir + ":ro,z":         true,
		"SYNHA_SERVE_LEASE: " + cfg.Synapse.LeaseDir + "/lease": true,
		"init: false": true,
		"synha-lease:\n    driver_opts:\n      type: tmpfs\n      device: tmpfs": true,
	} {
		if ok && !strings.Contains(data, want) {
			t.Errorf("the data node compose file lacks %s", want)
		}
	}
	if cfg.Postgres.Container != "synapse-postgres" || cfg.PatroniURL() != "http://synapse-postgres:8008" {
		t.Errorf("postgres container %q, patroni url %q", cfg.Postgres.Container, cfg.PatroniURL())
	}
}
