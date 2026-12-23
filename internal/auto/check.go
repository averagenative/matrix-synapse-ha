package auto

import (
	"crypto/x509"
	"fmt"
	"net"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
)

// MinCertValidity is how long a certificate must stay valid for the check to
// pass.
const MinCertValidity = 30 * 24 * time.Hour

// Finding is one result of CheckMaterial.
type Finding struct {
	Check  string
	OK     bool
	Detail string
	// Warn marks a finding that passes but needs attention.
	Warn bool
}

// CheckMaterial inspects the cluster material on this node without changing
// anything: that every file of the layout is present for the node's role,
// that the certificate is signed by the CA, names this node, and is valid for
// at least MinCertValidity, and that the key matches it.
func CheckMaterial(cfg config.Config, now time.Time) []Finding {
	var out []Finding
	add := func(check string, ok bool, format string, args ...any) {
		out = append(out, Finding{Check: check, OK: ok, Detail: fmt.Sprintf(format, args...)})
	}
	dir := cfg.Auto.Dir
	self, ok := cfg.Self()
	if !ok {
		add("member", false, "node_id %q is not listed in auto.members", cfg.NodeID)
		return out
	}
	files := []string{FileCACert, FileCert, FileKey, FileEtcdEnv,
		Path(DirEtcd, FileCACert), Path(DirEtcd, FileCert), Path(DirEtcd, FileKey)}
	if self.Role == config.RoleData {
		files = append(files, FileSecrets,
			Path(DirPatroni, FilePatroniConfig),
			Path(DirPatroni, DirPatroniTLS, FileCACert),
			Path(DirPatroni, DirPatroniTLS, FileCert),
			Path(DirPatroni, DirPatroniTLS, FileKey))
	}
	var missing []string
	for _, f := range files {
		if !exists(Path(dir, f)) {
			missing = append(missing, f)
		}
	}
	if len(missing) > 0 {
		add("files", false, "missing in %s: %v; run `synha auto init`, `synha auto join` or `synha witness init`, "+
			"or `synha auto render` when only the copies in %s/ are missing", dir, missing, DirEtcd)
		return out
	}
	add("files", true, "all %d files present in %s", len(files), dir)

	// Secret files must not be readable by others.
	var loose []string
	for _, f := range []string{FileKey, FileSecrets, Path(DirPatroni, FilePatroniConfig), Path(DirPatroni, DirPatroniTLS, FileKey),
		FileCAKey, Path(DirEtcd, FileKey), FileEnrolment} {
		if fi, err := os.Stat(Path(dir, f)); err == nil && fi.Mode().Perm()&0o077 != 0 {
			loose = append(loose, fmt.Sprintf("%s (%04o)", f, fi.Mode().Perm()))
		}
	}
	add("file modes", len(loose) == 0, "keys and secrets are mode 0600%s", func() string {
		if len(loose) == 0 {
			return ""
		}
		return fmt.Sprintf("; too open: %v", loose)
	}())

	if self.Role == config.RoleWitness {
		// The witness is trusted less than the data nodes: it must hold no
		// password and no cluster token.
		var held []string
		if exists(Path(dir, FileSecrets)) {
			held = append(held, Path(dir, FileSecrets))
		}
		if tok, _ := ReadSecretFile(cfg.ClusterTokenFile); tok != "" {
			held = append(held, cfg.ClusterTokenFile)
		}
		add("witness secrets", len(held) == 0, "the witness holds no passwords and no cluster token%s", func() string {
			if len(held) == 0 {
				return ""
			}
			return fmt.Sprintf("; remove %v: it needs neither", held)
		}())
	}

	rt, err := LoadRuntime(dir)
	if err != nil {
		add("certificate", false, "%v", err)
		return out
	}
	if self.Role == config.RoleData {
		if err := rt.Secrets.Complete(); err != nil {
			add("secrets", false, "%v", err)
		} else {
			add("secrets", true, "secrets.yaml is complete")
		}
	}

	certPEM, _ := os.ReadFile(Path(dir, FileCert))
	caPEM, _ := os.ReadFile(Path(dir, FileCACert))
	cert, err := ParseCert(certPEM)
	if err != nil {
		add("certificate", false, "%s: %v", FileCert, err)
		return out
	}
	ca, err := ParseCert(caPEM)
	if err != nil {
		add("CA certificate", false, "%s: %v", FileCACert, err)
		return out
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	_, verr := cert.Verify(x509.VerifyOptions{
		Roots: roots, CurrentTime: now, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageAny},
	})
	switch {
	case verr != nil:
		add("certificate chain", false, "%s is not valid under %s: %v", FileCert, FileCACert, verr)
	default:
		add("certificate chain", true, "%s is signed by the cluster CA", FileCert)
	}

	var want []string
	for _, h := range CertHosts(self) {
		if ip := net.ParseIP(h); ip != nil {
			if !slices.ContainsFunc(cert.IPAddresses, ip.Equal) {
				want = append(want, h)
			}
		} else if !slices.Contains(cert.DNSNames, h) {
			want = append(want, h)
		}
	}
	add("certificate names", len(want) == 0, "%s names this node (%s, %s)%s", FileCert, self.Address, self.NodeID,
		func() string {
			if len(want) == 0 {
				return ""
			}
			return fmt.Sprintf("; it lacks %v: was it issued for another node or address?", want)
		}())

	for _, c := range []struct {
		name, file string
		cert       *x509.Certificate
	}{{"certificate validity", FileCert, cert}, {"CA validity", FileCACert, ca}} {
		f := Expiring(c.file, c.cert, now)
		out = append(out, Finding{Check: c.name, OK: f.OK, Detail: f.Detail, Warn: f.Warn})
	}

	// The copies the etcd and Patroni containers read must be the files
	// above.
	copyDirs := []string{DirEtcd}
	if self.Role == config.RoleData {
		copyDirs = append(copyDirs, Path(DirPatroni, DirPatroniTLS))
	}
	var stale []string
	for _, d := range copyDirs {
		for _, f := range []string{FileCACert, FileCert, FileKey} {
			a, _ := os.ReadFile(Path(dir, f))
			b, _ := os.ReadFile(Path(dir, d, f))
			if string(a) != string(b) {
				stale = append(stale, Path(d, f))
			}
		}
	}
	add("certificate copies", len(stale) == 0, "%s hold the current certificates%s", strings.Join(copyDirs, "/ and ")+"/", func() string {
		if len(stale) == 0 {
			return ""
		}
		return fmt.Sprintf("; %v differ: run `synha auto render`, then restart as it says", stale)
	}())
	return out
}

// CertWarnBefore is how long before expiry a certificate is reported.
const CertWarnBefore = 90 * 24 * time.Hour

// Expiring describes a certificate's remaining validity: a failure when it
// has expired or expires within MinCertValidity, a warning within
// CertWarnBefore.
func Expiring(name string, cert *x509.Certificate, now time.Time) Finding {
	left := cert.NotAfter.Sub(now)
	days := int(left.Hours() / 24)
	f := Finding{OK: true}
	f.Detail = fmt.Sprintf("%s expires %s (%d days)", name, cert.NotAfter.UTC().Format("2006-01-02"), days)
	switch {
	case left <= 0:
		f.OK, f.Detail = false, fmt.Sprintf("%s EXPIRED on %s; see Renew certificates in the README", name, cert.NotAfter.UTC().Format("2006-01-02"))
	case left < MinCertValidity:
		f.OK = false
		f.Detail += fmt.Sprintf("; at least %d days are needed: renew it now (`synha auto renew`, see the README)", int(MinCertValidity.Hours()/24))
	case left < CertWarnBefore:
		f.Warn = true
		f.Detail += "; plan the renewal (`synha auto renew`, see the README)"
	}
	return f
}
