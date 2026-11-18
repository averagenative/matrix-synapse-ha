package auto

import (
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/pki"
)

// EtcdServiceName is the name the etcd container answers to on the
// container network of the reference compose files (the service name, which
// is a network alias whatever CONTAINER_PREFIX is). Local clients that reach
// etcd directly, without the private link, use it, so every certificate
// covers it.
const EtcdServiceName = "etcd"

// BundleVersion is the format version of Bundle.
const BundleVersion = 1

// ErrExists means cluster material is already present.
var ErrExists = errors.New("cluster material already exists")

// InitOption changes how Init works.
type InitOption func(*initOptions)

type initOptions struct {
	force      bool
	extraHosts []string
}

// WithForce replaces existing cluster material. It creates a new CA, so
// every other member has to be enrolled again.
func WithForce() InitOption { return func(o *initOptions) { o.force = true } }

// WithExtraHosts adds names to this node's certificate, for example another
// container name that reaches etcd.
func WithExtraHosts(hosts ...string) InitOption {
	return func(o *initOptions) { o.extraHosts = append(o.extraHosts, hosts...) }
}

// CertHosts are the names and addresses a member's certificate covers: its
// address on the private link (how the other members reach it), its node ID,
// and the container network name of its etcd.
func CertHosts(m config.Member, extra ...string) []string {
	hosts := []string{m.Address, m.NodeID, EtcdServiceName}
	for _, h := range extra {
		if h != "" && !slices.Contains(hosts, h) {
			hosts = append(hosts, h)
		}
	}
	return hosts
}

func requireMode(cfg config.Config, want string) (config.Member, error) {
	self, ok := cfg.Self()
	if !ok {
		return self, fmt.Errorf("node_id %q is not listed in auto.members", cfg.NodeID)
	}
	if cfg.Mode != want {
		return self, fmt.Errorf("mode is %q, but this command needs mode %q in the configuration", cfg.Mode, want)
	}
	return self, nil
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// Present reports which cluster files already exist in auto.dir.
func Present(cfg config.Config) []string {
	var found []string
	for _, f := range []string{FileCACert, FileCAKey, FileCert, FileKey, FileSecrets, FileEtcdEnv} {
		if exists(Path(cfg.Auto.Dir, f)) {
			found = append(found, f)
		}
	}
	return found
}

// HasCAKey reports whether this node is the issuing node.
func HasCAKey(cfg config.Config) bool { return exists(Path(cfg.Auto.Dir, FileCAKey)) }

// Init creates the cluster material on the first data node: the CA, this
// node's certificate, the secrets, etcd.env and patroni.yml. It refuses when
// material exists, unless WithForce is given.
func Init(cfg config.Config, now time.Time, opts ...InitOption) error {
	var o initOptions
	for _, f := range opts {
		f(&o)
	}
	self, err := requireMode(cfg, config.ModeAuto)
	if err != nil {
		return err
	}
	if self.Role != config.RoleData {
		return fmt.Errorf("node %s has role %s; `synha auto init` runs on a data node", self.NodeID, self.Role)
	}
	if found := Present(cfg); len(found) > 0 && !o.force {
		return fmt.Errorf("%w in %s (%v); another init would replace the CA and break every enrolled member; "+
			"use --force only to start the cluster over", ErrExists, cfg.Auto.Dir, found)
	}
	// An existing replication password is kept: a cluster that moves from
	// manual mode already uses it.
	existing, err := ReadSecretFile(cfg.Postgres.ReplicationPasswordFile)
	if err != nil {
		return fmt.Errorf("read the existing replication password: %w", err)
	}
	secrets, err := NewSecrets(existing)
	if err != nil {
		return err
	}
	ca, err := pki.NewCA(cfg.Auto.Cluster, now)
	if err != nil {
		return err
	}
	leaf, err := ca.Issue(self.NodeID, CertHosts(self, o.extraHosts...), now)
	if err != nil {
		return err
	}
	// Render before writing anything, so a bad configuration leaves no
	// half-written layout.
	if _, err := RenderPatroni(cfg, secrets); err != nil {
		return err
	}
	dir := cfg.Auto.Dir
	if err := WriteFile(Path(dir, FileCAKey), ca.KeyPEM, 0o600); err != nil {
		return err
	}
	if err := writeMember(cfg, ca.CertPEM, leaf, &secrets); err != nil {
		return err
	}
	if existing == "" {
		return WriteSecretFile(cfg.Postgres.ReplicationPasswordFile, secrets.ReplicationPassword)
	}
	return nil
}

// writeMember writes every file of the layout except ca.key.
func writeMember(cfg config.Config, caCert []byte, leaf *pki.Leaf, secrets *Secrets) error {
	dir := cfg.Auto.Dir
	env, err := EtcdEnv(cfg)
	if err != nil {
		return err
	}
	type file struct {
		path string
		data []byte
		mode os.FileMode
	}
	files := []file{
		{Path(dir, FileCACert), caCert, 0o644},
		{Path(dir, FileCert), leaf.CertPEM, 0o644},
		{Path(dir, FileKey), leaf.KeyPEM, 0o600},
		{Path(dir, FileEtcdEnv), env, 0o644},
	}
	if secrets != nil {
		yml, err := RenderPatroni(cfg, *secrets)
		if err != nil {
			return err
		}
		files = append(files,
			file{Path(dir, DirPatroni, FilePatroniConfig), yml, 0o600},
			file{Path(dir, DirPatroni, DirPatroniTLS, FileCACert), caCert, 0o644},
			file{Path(dir, DirPatroni, DirPatroniTLS, FileCert), leaf.CertPEM, 0o644},
			file{Path(dir, DirPatroni, DirPatroniTLS, FileKey), leaf.KeyPEM, 0o600},
		)
	}
	for _, f := range files {
		if err := WriteFile(f.path, f.data, f.mode); err != nil {
			return err
		}
	}
	if secrets != nil {
		return secrets.Save(dir)
	}
	return nil
}

// Bundle is what one member receives from the issuing node. A witness's
// bundle holds no secret besides its own private key.
type Bundle struct {
	Version int    `json:"version"`
	Cluster string `json:"cluster"`
	NodeID  string `json:"node_id"`
	Role    string `json:"role"`
	// CACert is the cluster CA certificate. The CA key is never sent.
	CACert string `json:"ca_cert"`
	// Cert and Key are the member's certificate and private key.
	Cert string `json:"cert"`
	Key  string `json:"key"`
	// Secrets are for a data member only.
	Secrets *Secrets `json:"secrets,omitempty"`
}

// IssueBundle issues a certificate for the listed member from the stored CA
// key and collects what that member needs. It fails on a node that does not
// hold the CA key, and for a node that is not in auto.members.
func IssueBundle(cfg config.Config, memberNodeID string, now time.Time) (Bundle, error) {
	var b Bundle
	if cfg.Mode != config.ModeAuto {
		return b, fmt.Errorf("mode is %q; only a node in mode auto issues certificates", cfg.Mode)
	}
	dir := cfg.Auto.Dir
	caKey, err := os.ReadFile(Path(dir, FileCAKey))
	if errors.Is(err, os.ErrNotExist) {
		return b, fmt.Errorf("%s does not exist: this node did not run `synha auto init`, so it cannot enroll members", Path(dir, FileCAKey))
	}
	if err != nil {
		return b, err
	}
	caCert, err := os.ReadFile(Path(dir, FileCACert))
	if err != nil {
		return b, err
	}
	ca, err := pki.LoadCA(caCert, caKey)
	if err != nil {
		return b, fmt.Errorf("cluster CA in %s: %w", dir, err)
	}
	var m config.Member
	for _, c := range cfg.Auto.Members {
		if c.NodeID == memberNodeID {
			m = c
		}
	}
	switch m.NodeID {
	case "":
		return b, fmt.Errorf("node %q is not listed in auto.members on this node", memberNodeID)
	case cfg.NodeID:
		return b, fmt.Errorf("node %q is this node", memberNodeID)
	}
	leaf, err := ca.Issue(m.NodeID, CertHosts(m), now)
	if err != nil {
		return b, err
	}
	b = Bundle{
		Version: BundleVersion, Cluster: cfg.Auto.Cluster, NodeID: m.NodeID, Role: m.Role,
		CACert: string(caCert), Cert: string(leaf.CertPEM), Key: string(leaf.KeyPEM),
	}
	if m.Role == config.RoleData {
		s, err := LoadSecrets(dir)
		if err != nil {
			return Bundle{}, fmt.Errorf("read the cluster secrets: %w", err)
		}
		b.Secrets = &s
	}
	return b, nil
}

// Install writes this node's layout from a bundle: certificates, etcd.env,
// and on a data node the secrets, patroni.yml and its TLS copies, and the
// replication password file. It replaces files of an earlier install.
func (b Bundle) Install(cfg config.Config) error {
	if b.Version != BundleVersion {
		return fmt.Errorf("the bundle has format version %d and this synha reads %d; install the same synha version on every node", b.Version, BundleVersion)
	}
	self, ok := cfg.Self()
	if !ok {
		return fmt.Errorf("node_id %q is not listed in auto.members", cfg.NodeID)
	}
	switch {
	case HasCAKey(cfg):
		return fmt.Errorf("%s exists: this is the issuing node and does not take a bundle", Path(cfg.Auto.Dir, FileCAKey))
	case b.NodeID != cfg.NodeID:
		return fmt.Errorf("the bundle is for node %q, not %q", b.NodeID, cfg.NodeID)
	case b.Cluster != cfg.Auto.Cluster:
		return fmt.Errorf("the bundle is for cluster %q but auto.cluster is %q", b.Cluster, cfg.Auto.Cluster)
	case b.Role != self.Role:
		return fmt.Errorf("the bundle is for role %s but auto.members lists %s as %s", b.Role, self.NodeID, self.Role)
	case self.Role == config.RoleData && b.Secrets == nil:
		return errors.New("the bundle for a data node holds no secrets")
	case self.Role == config.RoleWitness && b.Secrets != nil:
		return errors.New("the bundle for a witness holds secrets; refusing to store them")
	}
	if _, err := pki.TLSConfig([]byte(b.CACert), []byte(b.Cert), []byte(b.Key)); err != nil {
		return fmt.Errorf("the bundle's certificates: %w", err)
	}
	leaf := &pki.Leaf{CertPEM: []byte(b.Cert), KeyPEM: []byte(b.Key)}
	if err := writeMember(cfg, []byte(b.CACert), leaf, b.Secrets); err != nil {
		return err
	}
	if b.Secrets != nil && cfg.Postgres.ReplicationPasswordFile != "" {
		return WriteSecretFile(cfg.Postgres.ReplicationPasswordFile, b.Secrets.ReplicationPassword)
	}
	return nil
}

// ParseCert returns the first certificate in certPEM.
func ParseCert(certPEM []byte) (*x509.Certificate, error) {
	blk, _ := pem.Decode(certPEM)
	if blk == nil {
		return nil, errors.New("no PEM certificate found")
	}
	return x509.ParseCertificate(blk.Bytes)
}
