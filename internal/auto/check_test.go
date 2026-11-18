package auto

import (
	"crypto/x509"
	"os"
	"strings"
	"testing"
	"time"
)

func finding(fs []Finding, check string) (Finding, bool) {
	for _, f := range fs {
		if f.Check == check {
			return f, true
		}
	}
	return Finding{}, false
}

// witnessNode returns the configuration of a witness with installed material.
func witnessNode(t *testing.T) (cfgDir string, check func() []Finding, cfgTok string) {
	t.Helper()
	first := testConfig(t, "home")
	if err := Init(first, testNow); err != nil {
		t.Fatal(err)
	}
	b, err := IssueBundle(first, "witness", testNow)
	if err != nil {
		t.Fatal(err)
	}
	w := testConfig(t, "witness")
	if err := b.Install(w); err != nil {
		t.Fatal(err)
	}
	return w.Auto.Dir, func() []Finding { return CheckMaterial(w, testNow.Add(time.Hour)) }, w.ClusterTokenFile
}

func TestCheckMaterialWitnessHoldsNoSecrets(t *testing.T) {
	dir, check, tokenFile := witnessNode(t)
	fs := check()
	if f, ok := finding(fs, "witness secrets"); !ok || !f.OK {
		t.Fatalf("a clean witness: %+v (found %v)", f, ok)
	}
	for _, f := range fs {
		if !f.OK {
			t.Errorf("clean witness: %s failed: %s", f.Check, f.Detail)
		}
	}

	if err := os.WriteFile(Path(dir, FileSecrets), []byte("x: y\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if f, _ := finding(check(), "witness secrets"); f.OK || !strings.Contains(f.Detail, FileSecrets) {
		t.Errorf("a witness with secrets.yaml: %+v", f)
	}
	if err := os.Remove(Path(dir, FileSecrets)); err != nil {
		t.Fatal(err)
	}
	if err := WriteSecretFile(tokenFile, "leaked"); err != nil {
		t.Fatal(err)
	}
	if f, _ := finding(check(), "witness secrets"); f.OK || !strings.Contains(f.Detail, tokenFile) {
		t.Errorf("a witness with a cluster token: %+v", f)
	}
	// An empty token file is no token.
	if err := WriteSecretFile(tokenFile, ""); err != nil {
		t.Fatal(err)
	}
	if f, _ := finding(check(), "witness secrets"); !f.OK {
		t.Errorf("a witness with an empty token file: %+v", f)
	}
}

func TestCheckMaterialDataNodeHasNoWitnessFinding(t *testing.T) {
	cfg := testConfig(t, "home")
	if err := Init(cfg, testNow); err != nil {
		t.Fatal(err)
	}
	if _, ok := finding(CheckMaterial(cfg, testNow.Add(time.Hour)), "witness secrets"); ok {
		t.Error("a data node is checked for witness secrets")
	}
}

func TestCheckMaterialStaleEtcdCopies(t *testing.T) {
	cfg := testConfig(t, "home")
	if err := Init(cfg, testNow); err != nil {
		t.Fatal(err)
	}
	if f, ok := finding(CheckMaterial(cfg, testNow.Add(time.Hour)), "certificate copies"); !ok || !f.OK {
		t.Fatalf("fresh copies: %+v", f)
	}
	for _, file := range []string{FileCACert, FileCert, FileKey} {
		t.Run(file, func(t *testing.T) {
			p := Path(cfg.Auto.Dir, DirEtcd, file)
			orig := mustRead(t, p)
			if err := os.WriteFile(p, append(append([]byte{}, orig...), '\n'), 0o600); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = os.WriteFile(p, orig, 0o600) }()
			f, _ := finding(CheckMaterial(cfg, testNow.Add(time.Hour)), "certificate copies")
			if f.OK || !strings.Contains(f.Detail, "etcd/"+file) || !strings.Contains(f.Detail, "synha auto render") {
				t.Errorf("a stale %s: %+v", file, f)
			}
		})
	}
	// A missing copy fails the file check, with the render hint.
	if err := os.RemoveAll(Path(cfg.Auto.Dir, DirEtcd)); err != nil {
		t.Fatal(err)
	}
	f, ok := finding(CheckMaterial(cfg, testNow.Add(time.Hour)), "files")
	if !ok || f.OK || !strings.Contains(f.Detail, "synha auto render") {
		t.Errorf("missing etcd copies: %+v", f)
	}
}

func TestCheckMaterialLooseEnrolmentFile(t *testing.T) {
	cfg := testConfig(t, "home")
	if err := Init(cfg, testNow); err != nil {
		t.Fatal(err)
	}
	if _, _, err := MintJoinToken(cfg, "vps", time.Hour, testNow); err != nil {
		t.Fatal(err)
	}
	if f, _ := finding(CheckMaterial(cfg, testNow.Add(time.Hour)), "file modes"); !f.OK {
		t.Fatalf("file modes: %+v", f)
	}
	if err := os.Chmod(Path(cfg.Auto.Dir, FileEnrolment), 0o644); err != nil {
		t.Fatal(err)
	}
	if f, _ := finding(CheckMaterial(cfg, testNow.Add(time.Hour)), "file modes"); f.OK || !strings.Contains(f.Detail, FileEnrolment) {
		t.Errorf("a world-readable enrolment.yaml: %+v", f)
	}
}

func TestExpiring(t *testing.T) {
	const day = 24 * time.Hour
	cert := func(left time.Duration) *x509.Certificate { return &x509.Certificate{NotAfter: testNow.Add(left)} }
	for _, tt := range []struct {
		name         string
		left         time.Duration
		ok, warn     bool
		detailSubstr string
	}{
		{"expired a day ago", -day, false, false, "EXPIRED"},
		{"expires right now", 0, false, false, "EXPIRED"},
		{"one day left", day, false, false, "renew it now"},
		{"29 days left", 29 * day, false, false, "renew it now"},
		{"exactly 30 days", 30 * day, true, true, "plan the renewal"},
		{"60 days left", 60 * day, true, true, "plan the renewal"},
		{"89 days left", 89 * day, true, true, "plan the renewal"},
		{"exactly 90 days", 90 * day, true, false, "(90 days)"},
		{"a year left", 365 * day, true, false, "(365 days)"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := Expiring("node.crt", cert(tt.left), testNow)
			if f.OK != tt.ok || f.Warn != tt.warn || !strings.Contains(f.Detail, tt.detailSubstr) {
				t.Errorf("Expiring = %+v, want ok=%v warn=%v detail containing %q", f, tt.ok, tt.warn, tt.detailSubstr)
			}
		})
	}
}

func TestCheckMaterialReportsExpiryThresholds(t *testing.T) {
	cfg := testConfig(t, "home")
	if err := Init(cfg, testNow); err != nil {
		t.Fatal(err)
	}
	cert, _ := ParseCert(mustRead(t, Path(cfg.Auto.Dir, FileCert)))
	at := func(left time.Duration) Finding {
		f, ok := finding(CheckMaterial(cfg, cert.NotAfter.Add(-left)), "certificate validity")
		if !ok {
			t.Fatal("no validity finding")
		}
		return f
	}
	if f := at(100 * 24 * time.Hour); !f.OK || f.Warn {
		t.Errorf("100 days: %+v", f)
	}
	if f := at(60 * 24 * time.Hour); !f.OK || !f.Warn {
		t.Errorf("60 days: %+v", f)
	}
	if f := at(10 * 24 * time.Hour); f.OK {
		t.Errorf("10 days: %+v", f)
	}
}
