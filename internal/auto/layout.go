// Package auto holds the cluster material of automatic mode: the
// certificates and secrets every member needs, where they live on disk, and
// how the first data node issues them to the others.
//
// Layout of the directory named by auto.dir in the node configuration
// (default /etc/synha/auto):
//
//	ca.crt            cluster CA certificate (every member)
//	ca.key            cluster CA key (only the node that ran `synha auto init`)
//	node.crt node.key this member's certificate and key, for etcd peer and
//	                  client traffic and for the agent as an etcd client
//	secrets.yaml      passwords shared by the data nodes (not on the witness)
//	etcd.env          environment file for this member's etcd container
//	etcd-state.yaml   how this member's etcd starts (cluster token, new or
//	                  existing, data directory); etcd.env is rendered from it
//	etcd/             mounted read-only at /etc/synha-etcd in the etcd container
//	  ca.crt node.crt node.key
//	                  copies for etcd (a directory, so a renewal is visible)
//	enrolment.yaml    join tokens (hashed) and enrolments (issuing node only)
//	adopted-parameters.yaml
//	                  Postgres settings carried over from a running primary
//	                  (the node `synha auto bootstrap adopt` designated)
//	patroni/          mounted read-only at /etc/patroni in the Patroni container
//	  patroni.yml     rendered Patroni configuration (data nodes)
//	  tls/ca.crt tls/node.crt tls/node.key
//	                  copies for Patroni's etcd client (data nodes)
//
// Files that hold keys or passwords are written with mode 0600. auto.dir
// itself is AutoDirMode (0711); etcd/, patroni/ and patroni/tls/ are 0700.
package auto

import (
	"crypto/tls"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"gopkg.in/yaml.v3"

	"github.com/averagenative/matrix-synapse-ha/internal/pki"
)

// File names inside auto.dir.
const (
	FileCACert  = "ca.crt"
	FileCAKey   = "ca.key"
	FileCert    = "node.crt"
	FileKey     = "node.key"
	FileSecrets = "secrets.yaml"
	FileEtcdEnv = "etcd.env"

	DirEtcd           = "etcd"
	DirPatroni        = "patroni"
	FilePatroniConfig = "patroni.yml"
	DirPatroniTLS     = "tls"
)

// Paths inside the Patroni container, where DirPatroni is mounted. The
// image's entrypoint copies the TLS files to a directory the postgres user
// can read; the rendered configuration names that copy.
const (
	PatroniMount      = "/etc/patroni"
	PatroniRuntimeTLS = "/run/patroni/tls"
)

// Path joins a file name onto auto.dir.
func Path(dir string, elem ...string) string {
	return filepath.Join(append([]string{dir}, elem...)...)
}

// AutoDirMode is auto.dir's mode (design D47): its owner reads and writes
// it, everyone else may only enter it, not list it. compose reads etcd.env,
// the etcd service's env_file, on the host as the user who runs compose. On
// Docker the agent writes auto.dir as root, so with 0700 a user in the docker
// group could not; under rootless Podman the user owns it anyway. Every file
// in it that holds a key or a password is 0600, and its subdirectories, which
// only the engine reads (bind mounts), stay 0700.
const AutoDirMode fs.FileMode = 0o711

// legacyAutoDirMode is the mode synha created auto.dir with before
// AutoDirMode.
const legacyAutoDirMode fs.FileMode = 0o700

// specialBits are the mode bits a chmod to AutoDirMode keeps.
const specialBits = fs.ModeSetuid | fs.ModeSetgid | fs.ModeSticky

// MkdirAuto creates auto.dir, and each of its parents that does not exist,
// with AutoDirMode whatever the umask. A directory that exists keeps its
// mode: only RaiseAutoDirMode changes one.
func MkdirAuto(dir string) error {
	dir = filepath.Clean(dir)
	if _, err := os.Stat(dir); err == nil || !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if parent := filepath.Dir(dir); parent != dir {
		if err := MkdirAuto(parent); err != nil {
			return err
		}
	}
	if err := os.Mkdir(dir, AutoDirMode); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return nil // made by someone else meanwhile: theirs
		}
		return err
	}
	fi, err := os.Stat(dir)
	if err != nil {
		return err
	}
	return os.Chmod(dir, fi.Mode()&specialBits|AutoDirMode)
}

// RaiseAutoDirMode gives auto.dir AutoDirMode when it has exactly the mode
// an older synha created it with (0700), and reports whether it did. Any
// other mode is the operator's and stays, and a missing directory is no
// error. Only the commands an operator runs call it (auto init, auto join,
// witness init, auto render), and they say so in their output; the agent
// never does.
func RaiseAutoDirMode(dir string) (bool, error) {
	fi, err := os.Stat(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !fi.IsDir() || fi.Mode().Perm() != legacyAutoDirMode {
		return false, nil
	}
	if err := os.Chmod(dir, fi.Mode()&specialBits|AutoDirMode); err != nil {
		return false, err
	}
	return true, nil
}

// Secrets are the passwords the two data nodes share. The first node
// generates them; the second receives them when it enrolls.
type Secrets struct {
	// PatroniRESTUser and PatroniRESTPassword protect the endpoints of
	// Patroni's REST API that change something.
	PatroniRESTUser     string `yaml:"patroni_rest_user"`
	PatroniRESTPassword string `yaml:"patroni_rest_password"`
	// ReplicationPassword is the replication role's password.
	ReplicationPassword string `yaml:"replication_password"`
	// RewindUser and RewindPassword are the role pg_rewind connects as.
	RewindUser     string `yaml:"rewind_user"`
	RewindPassword string `yaml:"rewind_password"`
}

// LoadSecrets reads secrets.yaml from dir.
func LoadSecrets(dir string) (Secrets, error) {
	var s Secrets
	b, err := os.ReadFile(Path(dir, FileSecrets))
	if err != nil {
		return s, err
	}
	if err := yaml.Unmarshal(b, &s); err != nil {
		return s, fmt.Errorf("parse %s: %w", Path(dir, FileSecrets), err)
	}
	return s, nil
}

// Save writes secrets.yaml into dir with mode 0600.
func (s Secrets) Save(dir string) error {
	b, err := yaml.Marshal(s)
	if err != nil {
		return err
	}
	return WriteFile(Path(dir, FileSecrets), b, 0o600)
}

// WriteFile writes data to path atomically (temporary file, fsync, rename,
// fsync of the directory) with the given mode, creating the parent directory
// with mode 0700.
func WriteFile(path string, data []byte, mode os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(mode); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return err
	}
	// Without this a power cut right after the rename can lose the new
	// directory entry, and an init or join would be left half written.
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	return d.Sync()
}

// Runtime is what a running agent needs from auto.dir.
type Runtime struct {
	// TLS is the client configuration for etcd: it trusts the cluster CA
	// and presents this member's certificate.
	TLS *tls.Config
	// Secrets are zero on a witness, which has no secrets.yaml.
	Secrets Secrets
}

// LoadRuntime reads the certificates, and the secrets when present, from
// dir. It fails with a message that names the missing file and the command
// that creates it.
func LoadRuntime(dir string) (Runtime, error) {
	var rt Runtime
	read := func(name string) ([]byte, error) {
		b, err := os.ReadFile(Path(dir, name))
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%s does not exist: this node has no cluster material yet; "+
				"run `synha auto init` on the first data node, `synha auto join` on the second, "+
				"or `synha witness init` on the witness", Path(dir, name))
		}
		return b, err
	}
	ca, err := read(FileCACert)
	if err != nil {
		return rt, err
	}
	cert, err := read(FileCert)
	if err != nil {
		return rt, err
	}
	key, err := read(FileKey)
	if err != nil {
		return rt, err
	}
	rt.TLS, err = pki.TLSConfig(ca, cert, key)
	if err != nil {
		return rt, fmt.Errorf("certificates in %s: %w", dir, err)
	}
	switch s, err := LoadSecrets(dir); {
	case err == nil:
		rt.Secrets = s
	case !errors.Is(err, os.ErrNotExist):
		return rt, err
	}
	return rt, nil
}
