package auto

import (
	"crypto/x509"
	"fmt"
	"net"
	"os"
	"slices"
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
}

// CheckMaterial inspects the cluster material on this node without changing
// anything: that every file of the layout is present for the node's role,
// that the certificate is signed by the CA, names this node, and is valid for
// at least MinCertValidity, and that the key matches it.
func CheckMaterial(cfg config.Config, now time.Time) []Finding {
	var out []Finding
	add := func(check string, ok bool, format string, args ...any) {
		out = append(out, Finding{check, ok, fmt.Sprintf(format, args...)})
	}
	dir := cfg.Auto.Dir
	self, ok := cfg.Self()
	if !ok {
		add("member", false, "node_id %q is not listed in auto.members", cfg.NodeID)
		return out
	}
	files := []string{FileCACert, FileCert, FileKey, FileEtcdEnv}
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
		add("files", false, "missing in %s: %v; run `synha auto init`, `synha auto join` or `synha witness init`", dir, missing)
		return out
	}
	add("files", true, "all %d files present in %s", len(files), dir)

	// Secret files must not be readable by others.
	var loose []string
	for _, f := range []string{FileKey, FileSecrets, Path(DirPatroni, FilePatroniConfig), Path(DirPatroni, DirPatroniTLS, FileKey), FileCAKey} {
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

	left := cert.NotAfter.Sub(now)
	days := int(left.Hours() / 24)
	add("certificate validity", left >= MinCertValidity, "%s expires %s (%d days)%s", FileCert,
		cert.NotAfter.UTC().Format("2006-01-02"), days, func() string {
			if left >= MinCertValidity {
				return ""
			}
			return fmt.Sprintf("; at least %d days are needed", int(MinCertValidity.Hours()/24))
		}())
	return out
}
