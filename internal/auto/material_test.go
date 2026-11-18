package auto

import (
	"bytes"
	"crypto/x509"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
)

func TestInitForceKeepsSecretsAndRotatesCAAndToken(t *testing.T) {
	cfg := testConfig(t, "home")
	if err := Init(cfg, testNow); err != nil {
		t.Fatal(err)
	}
	s1, _ := LoadSecrets(cfg.Auto.Dir)
	st1, _ := LoadEtcdState(cfg.Auto.Dir)
	ca1 := mustRead(t, Path(cfg.Auto.Dir, FileCACert))
	// The agent has recorded the member in a running cluster; a new cluster
	// starts over.
	st1.ClusterState, st1.ClusterID = EtcdStateExisting, "old"
	if err := SaveEtcdState(cfg.Auto.Dir, st1); err != nil {
		t.Fatal(err)
	}
	if err := Init(cfg, testNow, WithForce()); err != nil {
		t.Fatal(err)
	}
	s2, _ := LoadSecrets(cfg.Auto.Dir)
	if s1 != s2 {
		t.Error("a forced init changed the secrets behind a running Postgres")
	}
	st2, _ := LoadEtcdState(cfg.Auto.Dir)
	if st2.Token == st1.Token || st2.ClusterState != EtcdStateNew || st2.ClusterID != "" {
		t.Errorf("etcd state after force = %+v, was %+v: want a new token and a fresh state", st2, st1)
	}
	if bytes.Equal(ca1, mustRead(t, Path(cfg.Auto.Dir, FileCACert))) {
		t.Error("a forced init kept the CA")
	}
}

func TestInitForceNewSecrets(t *testing.T) {
	cfg := testConfig(t, "home")
	if err := Init(cfg, testNow); err != nil {
		t.Fatal(err)
	}
	s1, _ := LoadSecrets(cfg.Auto.Dir)
	if err := Init(cfg, testNow, WithForce(), WithNewSecrets()); err != nil {
		t.Fatal(err)
	}
	s2, _ := LoadSecrets(cfg.Auto.Dir)
	if s2.RewindPassword == s1.RewindPassword || s2.PatroniRESTPassword == s1.PatroniRESTPassword {
		t.Error("--new-secrets kept the rewind or REST password")
	}
	// The replication password file already exists, so that password stays.
	if s2.ReplicationPassword != s1.ReplicationPassword {
		t.Error("--new-secrets changed the replication password that a running standby uses")
	}
}

func TestInitForceRefusesDifferingReplicationPassword(t *testing.T) {
	cfg := testConfig(t, "home")
	if err := Init(cfg, testNow); err != nil {
		t.Fatal(err)
	}
	if err := WriteSecretFile(cfg.Postgres.ReplicationPasswordFile, "someone-changed-it"); err != nil {
		t.Fatal(err)
	}
	ca := mustRead(t, Path(cfg.Auto.Dir, FileCACert))
	err := Init(cfg, testNow, WithForce())
	if err == nil || !strings.Contains(err.Error(), "differs") {
		t.Fatalf("err = %v, want a refusal about the replication password", err)
	}
	if !bytes.Equal(ca, mustRead(t, Path(cfg.Auto.Dir, FileCACert))) {
		t.Error("a refused init changed the CA")
	}
}

func TestInitNeverWritesClusterToken(t *testing.T) {
	cfg := testConfig(t, "home")
	if err := os.Remove(cfg.ClusterTokenFile); err != nil {
		t.Fatal(err)
	}
	if err := Init(cfg, testNow); err != nil {
		t.Fatal(err)
	}
	// The cluster token belongs to the agent and the CLI, not to the layout.
	if exists(cfg.ClusterTokenFile) {
		t.Error("Init wrote the cluster token")
	}
}

func TestRerenderIsANoOpAfterInit(t *testing.T) {
	cfg := testConfig(t, "home")
	if err := Init(cfg, testNow); err != nil {
		t.Fatal(err)
	}
	changed, err := Rerender(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(changed) != 0 {
		t.Errorf("Rerender changed %v right after init", changed)
	}
}

func TestRerenderReportsChangedFiles(t *testing.T) {
	cfg := testConfig(t, "home")
	if err := Init(cfg, testNow); err != nil {
		t.Fatal(err)
	}
	caKey := mustRead(t, Path(cfg.Auto.Dir, FileCAKey))
	secrets := mustRead(t, Path(cfg.Auto.Dir, FileSecrets))

	cfg.Auto.Patroni.TTL = 60 * time.Second
	changed, err := Rerender(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"patroni/patroni.yml"}; !slices.Equal(changed, want) {
		t.Errorf("changed = %v, want %v", changed, want)
	}
	if !strings.Contains(string(mustRead(t, Path(cfg.Auto.Dir, DirPatroni, FilePatroniConfig))), "ttl: 60") {
		t.Error("patroni.yml does not carry the new ttl")
	}
	if !bytes.Equal(caKey, mustRead(t, Path(cfg.Auto.Dir, FileCAKey))) || !bytes.Equal(secrets, mustRead(t, Path(cfg.Auto.Dir, FileSecrets))) {
		t.Error("Rerender changed ca.key or secrets.yaml")
	}

	cfg.Auto.Etcd.PeerPort = 12380
	changed, err = Rerender(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"etcd.env"}; !slices.Equal(changed, want) {
		t.Errorf("changed = %v, want %v", changed, want)
	}
}

func TestRerenderRestoresEtcdCopies(t *testing.T) {
	cfg := testConfig(t, "home")
	if err := Init(cfg, testNow); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(Path(cfg.Auto.Dir, DirEtcd)); err != nil {
		t.Fatal(err)
	}
	changed, err := Rerender(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"etcd/ca.crt", "etcd/node.crt", "etcd/node.key"} {
		if !slices.Contains(changed, f) {
			t.Errorf("%s not reported as changed: %v", f, changed)
		}
	}
	if got := mode(t, Path(cfg.Auto.Dir, DirEtcd, FileKey)); got != 0o600 {
		t.Errorf("etcd/node.key mode = %04o", got)
	}
}

func TestRerenderWithoutMaterialFails(t *testing.T) {
	if _, err := Rerender(testConfig(t, "home")); err == nil || !strings.Contains(err.Error(), "no cluster material") {
		t.Fatalf("err = %v", err)
	}
}

func TestRerenderWithReissueKeepsCAAndNames(t *testing.T) {
	cfg := testConfig(t, "home")
	if err := Init(cfg, testNow, WithExtraHosts("home.example")); err != nil {
		t.Fatal(err)
	}
	oldCert, _ := ParseCert(mustRead(t, Path(cfg.Auto.Dir, FileCert)))
	ca := mustRead(t, Path(cfg.Auto.Dir, FileCACert))
	caKey := mustRead(t, Path(cfg.Auto.Dir, FileCAKey))

	changed, err := Rerender(cfg, WithReissue(testNow.Add(24*time.Hour)))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{FileCert, FileKey, "etcd/node.crt", "etcd/node.key", "patroni/tls/node.crt", "patroni/tls/node.key"} {
		if !slices.Contains(changed, f) {
			t.Errorf("%s not reported as changed: %v", f, changed)
		}
	}
	if !bytes.Equal(ca, mustRead(t, Path(cfg.Auto.Dir, FileCACert))) || !bytes.Equal(caKey, mustRead(t, Path(cfg.Auto.Dir, FileCAKey))) {
		t.Error("reissuing changed the CA")
	}
	newCert, err := ParseCert(mustRead(t, Path(cfg.Auto.Dir, FileCert)))
	if err != nil {
		t.Fatal(err)
	}
	if newCert.SerialNumber.Cmp(oldCert.SerialNumber) == 0 {
		t.Error("the certificate was not reissued")
	}
	if !slices.Equal(newCert.DNSNames, oldCert.DNSNames) || len(newCert.IPAddresses) != len(oldCert.IPAddresses) {
		t.Errorf("names changed: %v %v -> %v %v", oldCert.DNSNames, oldCert.IPAddresses, newCert.DNSNames, newCert.IPAddresses)
	}
	if !slices.Contains(newCert.DNSNames, "home.example") {
		t.Errorf("the extra name was dropped: %v", newCert.DNSNames)
	}
	caCert, _ := ParseCert(ca)
	roots := x509.NewCertPool()
	roots.AddCert(caCert)
	if _, err := newCert.Verify(x509.VerifyOptions{Roots: roots, CurrentTime: testNow.Add(25 * time.Hour), KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageAny}}); err != nil {
		t.Errorf("the new certificate does not verify under the old CA: %v", err)
	}
	// A further extra name is added.
	if _, err := Rerender(cfg, WithReissue(testNow.Add(24*time.Hour), "other.example")); err != nil {
		t.Fatal(err)
	}
	third, _ := ParseCert(mustRead(t, Path(cfg.Auto.Dir, FileCert)))
	if !slices.Contains(third.DNSNames, "other.example") || !slices.Contains(third.DNSNames, "home.example") {
		t.Errorf("names after a second reissue: %v", third.DNSNames)
	}
}

func TestRerenderReissueOnNonIssuerFails(t *testing.T) {
	first := testConfig(t, "home")
	if err := Init(first, testNow); err != nil {
		t.Fatal(err)
	}
	b, _ := IssueBundle(first, "vps", testNow)
	second := testConfig(t, "vps")
	if err := b.Install(second); err != nil {
		t.Fatal(err)
	}
	cert := mustRead(t, Path(second.Auto.Dir, FileCert))
	_, err := Rerender(second, WithReissue(testNow))
	if err == nil || !strings.Contains(err.Error(), "cannot issue") {
		t.Fatalf("err = %v, want a refusal because there is no CA key", err)
	}
	if !bytes.Equal(cert, mustRead(t, Path(second.Auto.Dir, FileCert))) {
		t.Error("a refused reissue changed the certificate")
	}
	// A plain render works on a member.
	if changed, err := Rerender(second); err != nil || len(changed) != 0 {
		t.Errorf("plain Rerender on a member = %v, %v", changed, err)
	}
}

func TestRerenderWitnessHasNoPatroniFiles(t *testing.T) {
	first := testConfig(t, "home")
	if err := Init(first, testNow); err != nil {
		t.Fatal(err)
	}
	b, _ := IssueBundle(first, "witness", testNow)
	w := testConfig(t, "witness")
	if err := b.Install(w); err != nil {
		t.Fatal(err)
	}
	changed, err := Rerender(w)
	if err != nil || len(changed) != 0 {
		t.Fatalf("Rerender = %v, %v", changed, err)
	}
	if exists(Path(w.Auto.Dir, DirPatroni)) || exists(Path(w.Auto.Dir, FileSecrets)) {
		t.Error("Rerender wrote Patroni files or secrets on the witness")
	}
}

func TestBundleCarriesClusterTokenForDataOnly(t *testing.T) {
	first := testConfig(t, "home")
	if err := Init(first, testNow); err != nil {
		t.Fatal(err)
	}
	data, err := IssueBundle(first, "vps", testNow)
	if err != nil {
		t.Fatal(err)
	}
	if data.ClusterToken != "test-cluster-token" || data.Secrets == nil {
		t.Errorf("data bundle: token %q, secrets %v", data.ClusterToken, data.Secrets)
	}
	wit, _ := IssueBundle(first, "witness", testNow)
	if wit.ClusterToken != "" || wit.Secrets != nil {
		t.Errorf("witness bundle: %+v", wit)
	}
	second := testConfig(t, "vps")
	if err := data.Install(second); err != nil {
		t.Fatal(err)
	}
	if tok, _ := ReadSecretFile(second.ClusterTokenFile); tok != "test-cluster-token" {
		t.Errorf("installed cluster token = %q", tok)
	}
	if got := mode(t, second.ClusterTokenFile); got != 0o600 {
		t.Errorf("cluster token mode = %04o", got)
	}
}

func TestIssueBundleNeedsClusterToken(t *testing.T) {
	first := testConfig(t, "home")
	if err := Init(first, testNow); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(first.ClusterTokenFile); err != nil {
		t.Fatal(err)
	}
	if _, err := IssueBundle(first, "vps", testNow); err == nil || !strings.Contains(err.Error(), "cluster token") {
		t.Errorf("data bundle without a cluster token: %v", err)
	}
	// A witness needs none.
	if _, err := IssueBundle(first, "witness", testNow); err != nil {
		t.Errorf("witness bundle: %v", err)
	}
}

func TestInstallRefusesBadBundles(t *testing.T) {
	first := testConfig(t, "home")
	if err := Init(first, testNow); err != nil {
		t.Fatal(err)
	}
	data, _ := IssueBundle(first, "vps", testNow)
	wit, _ := IssueBundle(first, "witness", testNow)

	t.Run("witness bundle with a cluster token", func(t *testing.T) {
		b := wit
		b.ClusterToken = "leak"
		w := testConfig(t, "witness")
		if err := b.Install(w); err == nil || !strings.Contains(err.Error(), "holds secrets") {
			t.Fatalf("err = %v", err)
		}
		if exists(Path(w.Auto.Dir, FileCert)) {
			t.Error("a refused bundle left files behind")
		}
	})
	t.Run("witness bundle with secrets", func(t *testing.T) {
		b := wit
		b.Secrets = data.Secrets
		if err := b.Install(testConfig(t, "witness")); err == nil {
			t.Fatal("installed a witness bundle with secrets")
		}
	})
	t.Run("data bundle without a cluster token", func(t *testing.T) {
		b := data
		b.ClusterToken = ""
		v := testConfig(t, "vps")
		if err := b.Install(v); err == nil || !strings.Contains(err.Error(), "lacks") {
			t.Fatalf("err = %v", err)
		}
		if exists(Path(v.Auto.Dir, FileCert)) {
			t.Error("a refused bundle left files behind")
		}
	})
	t.Run("other format version", func(t *testing.T) {
		b := data
		b.Version = BundleVersion - 1
		if err := b.Install(testConfig(t, "vps")); err == nil || !strings.Contains(err.Error(), "format version") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("wrong role", func(t *testing.T) {
		b := data
		b.Role = config.RoleWitness
		if err := b.Install(testConfig(t, "vps")); err == nil || !strings.Contains(err.Error(), "role") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("broken certificate", func(t *testing.T) {
		b := data
		b.Cert = "garbage"
		if err := b.Install(testConfig(t, "vps")); err == nil {
			t.Fatal("installed a bundle with a broken certificate")
		}
	})
}

func TestBundleVersionIsTwo(t *testing.T) {
	if BundleVersion != 2 {
		t.Fatalf("BundleVersion = %d; a change needs a deliberate update of this test and of the wire format", BundleVersion)
	}
}
