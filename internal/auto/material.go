package auto

import (
	"bytes"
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

// BundleVersion is the format version of Bundle. Version 2 added the cluster
// token for the other data node, the etcd initial-cluster token and the
// certificate serial.
const BundleVersion = 2

// ErrExists means cluster material is already present.
var ErrExists = errors.New("cluster material already exists")

// InitOption changes how Init works.
type InitOption func(*initOptions)

type initOptions struct {
	force      bool
	newSecrets bool
	extraHosts []string
}

// WithForce replaces existing cluster material. It creates a new CA and a
// new etcd cluster token, so every other member has to be enrolled again
// and every etcd data directory has to be empty. The passwords in
// secrets.yaml are kept unless WithNewSecrets is given too: a running
// Postgres and the other data node still use them.
func WithForce() InitOption { return func(o *initOptions) { o.force = true } }

// WithNewSecrets makes a forced Init generate new Patroni REST and rewind
// passwords instead of keeping those in secrets.yaml.
func WithNewSecrets() InitOption { return func(o *initOptions) { o.newSecrets = true } }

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
// node's certificate, the secrets, the etcd state with a new cluster token,
// etcd.env and patroni.yml. It refuses when material exists, unless
// WithForce is given.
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
	var secrets Secrets
	old, oldErr := LoadSecrets(cfg.Auto.Dir)
	switch {
	case o.force && !o.newSecrets && oldErr == nil && old.Complete() == nil:
		// A forced init must not change passwords behind a running
		// Postgres's back: ALTER ROLE would replicate the new rewind
		// password to the other node, whose patroni.yml keeps the old one.
		secrets = old
		if existing != "" && existing != old.ReplicationPassword {
			return fmt.Errorf("the replication password in %s differs from the one in %s; fix that first",
				cfg.Postgres.ReplicationPasswordFile, Path(cfg.Auto.Dir, FileSecrets))
		}
	default:
		if secrets, err = NewSecrets(existing); err != nil {
			return err
		}
	}
	ca, err := pki.NewCA(cfg.Auto.Cluster, now)
	if err != nil {
		return err
	}
	leaf, err := ca.Issue(self.NodeID, CertHosts(self, o.extraHosts...), now)
	if err != nil {
		return err
	}
	token, err := NewEtcdToken(cfg.Auto.Cluster)
	if err != nil {
		return err
	}
	// Render before writing anything, so a bad configuration leaves no
	// half-written layout.
	if _, err := RenderPatroni(cfg, secrets); err != nil {
		return err
	}
	dir := cfg.Auto.Dir
	if err := MkdirAuto(dir); err != nil {
		return err
	}
	if err := WriteFile(Path(dir, FileCAKey), ca.KeyPEM, 0o600); err != nil {
		return err
	}
	// A new cluster starts with a new etcd: a fresh state, not the old one.
	if err := SaveEtcdState(dir, EtcdState{Token: token, ClusterState: EtcdStateNew}); err != nil {
		return err
	}
	if err := writeMember(cfg, ca.CertPEM, leaf, &secrets, ""); err != nil {
		return err
	}
	if existing == "" {
		return WriteSecretFile(cfg.Postgres.ReplicationPasswordFile, secrets.ReplicationPassword)
	}
	return nil
}

// writeMember writes every file of the layout except ca.key and
// FileEtcdState's other fields: the certificates and their copies for etcd
// and Patroni, etcd.env, and on a data node patroni.yml and secrets.yaml. A
// non-empty etcdToken is recorded in FileEtcdState first.
func writeMember(cfg config.Config, caCert []byte, leaf *pki.Leaf, secrets *Secrets, etcdToken string) error {
	dir := cfg.Auto.Dir
	if err := MkdirAuto(dir); err != nil {
		return err
	}
	if etcdToken != "" {
		st, err := LoadEtcdState(dir)
		if err != nil {
			return err
		}
		if st.Token != etcdToken {
			// Another token is another etcd cluster (a cluster that was
			// started over): what this member recorded about the old one
			// (existing, its member list, its data directory) does not
			// apply.
			if st.Token != "" {
				st = EtcdState{ClusterState: EtcdStateNew}
			}
			st.Token = etcdToken
			if err := SaveEtcdState(dir, st); err != nil {
				return err
			}
		}
	}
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
		{Path(dir, DirEtcd, FileCACert), caCert, 0o644},
		{Path(dir, DirEtcd, FileCert), leaf.CertPEM, 0o644},
		{Path(dir, DirEtcd, FileKey), leaf.KeyPEM, 0o600},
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
	// Serial is the certificate's serial number, in hex.
	Serial string `json:"serial"`
	// EtcdToken is etcd's initial-cluster token (see EtcdState.Token).
	EtcdToken string `json:"etcd_token,omitempty"`
	// Secrets and ClusterToken are for a data member only. The cluster
	// token authenticates the peer API between the two data nodes.
	Secrets      *Secrets `json:"secrets,omitempty"`
	ClusterToken string   `json:"cluster_token,omitempty"`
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
	ca, caCert, err := loadCA(dir)
	if err != nil {
		return b, err
	}
	m, ok := findMember(cfg, memberNodeID)
	switch {
	case !ok:
		return b, fmt.Errorf("node %q is not listed in auto.members on this node", memberNodeID)
	case m.NodeID == cfg.NodeID:
		return b, fmt.Errorf("node %q is this node", memberNodeID)
	}
	leaf, err := ca.Issue(m.NodeID, CertHosts(m), now)
	if err != nil {
		return b, err
	}
	cert, err := ParseCert(leaf.CertPEM)
	if err != nil {
		return b, err
	}
	st, err := LoadEtcdState(dir)
	if err != nil {
		return b, err
	}
	b = Bundle{
		Version: BundleVersion, Cluster: cfg.Auto.Cluster, NodeID: m.NodeID, Role: m.Role,
		CACert: string(caCert), Cert: string(leaf.CertPEM), Key: string(leaf.KeyPEM),
		Serial: cert.SerialNumber.Text(16), EtcdToken: st.Token,
	}
	if m.Role == config.RoleData {
		s, err := LoadSecrets(dir)
		if err != nil {
			return Bundle{}, fmt.Errorf("read the cluster secrets: %w", err)
		}
		tok, err := ReadSecretFile(cfg.ClusterTokenFile)
		if err != nil {
			return Bundle{}, fmt.Errorf("read the cluster token: %w", err)
		}
		if tok == "" {
			return Bundle{}, fmt.Errorf("%s is empty: `synha auto init` creates the cluster token on this node", cfg.ClusterTokenFile)
		}
		b.Secrets, b.ClusterToken = &s, tok
	}
	return b, nil
}

// loadCA reads the CA certificate and key from dir.
func loadCA(dir string) (*pki.CA, []byte, error) {
	caKey, err := os.ReadFile(Path(dir, FileCAKey))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil, fmt.Errorf("%s does not exist: this node did not run `synha auto init`, so it cannot issue certificates", Path(dir, FileCAKey))
	}
	if err != nil {
		return nil, nil, err
	}
	caCert, err := os.ReadFile(Path(dir, FileCACert))
	if err != nil {
		return nil, nil, err
	}
	ca, err := pki.LoadCA(caCert, caKey)
	if err != nil {
		return nil, nil, fmt.Errorf("cluster CA in %s: %w", dir, err)
	}
	return ca, caCert, nil
}

// Install writes this node's layout from a bundle: certificates, the etcd
// token, etcd.env, and on a data node the secrets, patroni.yml and its TLS
// copies, the replication password file and the cluster token. It replaces
// files of an earlier install.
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
	case self.Role == config.RoleData && (b.Secrets == nil || b.ClusterToken == ""):
		return errors.New("the bundle for a data node lacks the secrets or the cluster token")
	case self.Role == config.RoleWitness && (b.Secrets != nil || b.ClusterToken != ""):
		return errors.New("the bundle for a witness holds secrets; refusing to store them")
	}
	if _, err := pki.TLSConfig([]byte(b.CACert), []byte(b.Cert), []byte(b.Key)); err != nil {
		return fmt.Errorf("the bundle's certificates: %w", err)
	}
	leaf := &pki.Leaf{CertPEM: []byte(b.Cert), KeyPEM: []byte(b.Key)}
	if err := writeMember(cfg, []byte(b.CACert), leaf, b.Secrets, b.EtcdToken); err != nil {
		return err
	}
	if b.Secrets == nil {
		return nil
	}
	if cfg.Postgres.ReplicationPasswordFile != "" {
		if err := WriteSecretFile(cfg.Postgres.ReplicationPasswordFile, b.Secrets.ReplicationPassword); err != nil {
			return err
		}
	}
	return WriteSecretFile(cfg.ClusterTokenFile, b.ClusterToken)
}

// RenderOption changes what Rerender does.
type RenderOption func(*renderOptions)

type renderOptions struct {
	reissue    bool
	extraHosts []string
	now        time.Time
}

// WithReissue makes Rerender issue a new certificate for this node from the
// CA key (the issuing node only), for the names CertHosts gives plus hosts.
// The CA stays the same, so no other member is affected.
func WithReissue(now time.Time, hosts ...string) RenderOption {
	return func(o *renderOptions) { o.reissue, o.now, o.extraHosts = true, now, hosts }
}

// Rerender writes this node's generated files again from the configuration
// and the material already in auto.dir: the certificate copies for etcd and
// Patroni, etcd.env and patroni.yml. It never creates a CA or changes a
// password. It returns the files whose content changed.
func Rerender(cfg config.Config, opts ...RenderOption) ([]string, error) {
	var o renderOptions
	for _, f := range opts {
		f(&o)
	}
	self, ok := cfg.Self()
	if !ok {
		return nil, fmt.Errorf("node_id %q is not listed in auto.members", cfg.NodeID)
	}
	dir := cfg.Auto.Dir
	caCert, err := os.ReadFile(Path(dir, FileCACert))
	if err != nil {
		return nil, fmt.Errorf("this node has no cluster material to render from: %w", err)
	}
	leaf := &pki.Leaf{}
	if o.reissue {
		ca, _, err := loadCA(dir)
		if err != nil {
			return nil, err
		}
		// Keep the extra names the current certificate has.
		hosts := o.extraHosts
		if cur, err := os.ReadFile(Path(dir, FileCert)); err == nil {
			if c, err := ParseCert(cur); err == nil {
				hosts = append(append(hosts, c.DNSNames...), ipStrings(c)...)
			}
		}
		if leaf, err = ca.Issue(self.NodeID, CertHosts(self, hosts...), o.now); err != nil {
			return nil, err
		}
	} else {
		if leaf.CertPEM, err = os.ReadFile(Path(dir, FileCert)); err != nil {
			return nil, err
		}
		if leaf.KeyPEM, err = os.ReadFile(Path(dir, FileKey)); err != nil {
			return nil, err
		}
	}
	if _, err := pki.TLSConfig(caCert, leaf.CertPEM, leaf.KeyPEM); err != nil {
		return nil, fmt.Errorf("certificates in %s: %w", dir, err)
	}
	var secrets *Secrets
	if self.Role == config.RoleData {
		s, err := LoadSecrets(dir)
		if err != nil {
			return nil, fmt.Errorf("read the cluster secrets: %w", err)
		}
		secrets = &s
		// Fail before anything is written.
		if _, err := RenderPatroni(cfg, s); err != nil {
			return nil, err
		}
	}
	tracked := []string{FileCert, FileKey, Path(DirEtcd, FileCACert), Path(DirEtcd, FileCert), Path(DirEtcd, FileKey), FileEtcdEnv}
	if secrets != nil {
		tracked = append(tracked, Path(DirPatroni, FilePatroniConfig),
			Path(DirPatroni, DirPatroniTLS, FileCACert), Path(DirPatroni, DirPatroniTLS, FileCert), Path(DirPatroni, DirPatroniTLS, FileKey))
	}
	before := map[string][]byte{}
	for _, f := range tracked {
		before[f], _ = os.ReadFile(Path(dir, f))
	}
	if err := writeMember(cfg, caCert, leaf, secrets, ""); err != nil {
		return nil, err
	}
	var changed []string
	for _, f := range tracked {
		after, _ := os.ReadFile(Path(dir, f))
		if !bytes.Equal(before[f], after) {
			changed = append(changed, f)
		}
	}
	return changed, nil
}

func ipStrings(c *x509.Certificate) []string {
	var out []string
	for _, ip := range c.IPAddresses {
		out = append(out, ip.String())
	}
	return out
}

// ParseCert returns the first certificate in certPEM.
func ParseCert(certPEM []byte) (*x509.Certificate, error) {
	blk, _ := pem.Decode(certPEM)
	if blk == nil {
		return nil, errors.New("no PEM certificate found")
	}
	return x509.ParseCertificate(blk.Bytes)
}
