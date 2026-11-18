package agent

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// PeerFileName is the peer registry's file inside the state directory.
const PeerFileName = "peer.json"

// peerSchemaVersion is the peer registry format this build writes.
const peerSchemaVersion = 1

// PeerInfo is what this node knows about its peer. It is learned at join and
// kept in the state directory, not in the operator's configuration (D14).
type PeerInfo struct {
	Version int    `json:"version"`
	NodeID  string `json:"node_id"`
	// APIAddress is the peer's inter-agent API, host:port.
	APIAddress string `json:"api_address"`
	// PostgresAddress is where this node reaches the peer's Postgres.
	PostgresAddress string `json:"postgres_address"`
	// SyncTarget is the peer's sync sidecar, host:port.
	SyncTarget string `json:"sync_target,omitempty"`
	// SyncPublicKey is the peer's sync key, authorized_keys form.
	SyncPublicKey string `json:"sync_public_key,omitempty"`
	// SyncHostKey is the public host key of the peer's sync sidecar.
	SyncHostKey string    `json:"sync_host_key,omitempty"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// PeerRegistry persists PeerInfo in one file.
type PeerRegistry struct {
	path string
}

// NewPeerRegistry returns a registry that keeps its file in dir.
func NewPeerRegistry(dir string) *PeerRegistry {
	return &PeerRegistry{path: filepath.Join(dir, PeerFileName)}
}

// Path returns the registry file location.
func (r *PeerRegistry) Path() string { return r.path }

// Load reads the registry. A missing file is (nil, nil): no peer has joined.
func (r *PeerRegistry) Load() (*PeerInfo, error) {
	data, err := os.ReadFile(r.path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read peer registry: %w", err)
	}
	var p PeerInfo
	if err := json.Unmarshal(data, &p); err != nil {
		return nil, fmt.Errorf("peer registry %s is corrupt: %w", r.path, err)
	}
	if p.Version > peerSchemaVersion {
		return nil, fmt.Errorf("peer registry %s has schema version %d, newer than this build supports (%d)",
			r.path, p.Version, peerSchemaVersion)
	}
	if p.NodeID == "" || p.APIAddress == "" {
		return nil, fmt.Errorf("peer registry %s has no node ID or API address", r.path)
	}
	return &p, nil
}

// Save writes the registry atomically with mode 0600.
func (r *PeerRegistry) Save(p PeerInfo) error {
	p.Version = peerSchemaVersion
	data, err := json.MarshalIndent(p, "", "  ")
	if err != nil {
		return fmt.Errorf("encode peer registry: %w", err)
	}
	return writeFileAtomic(r.path, append(data, '\n'), 0o600)
}

// writeFileAtomic writes data so that a crash leaves either the old file or
// the new one: temporary file, fsync, rename, fsync of the directory.
// errNotDurable marks a writeFileAtomic failure after the new file replaced
// the old one: it is in place, but may not survive a power loss.
var errNotDurable = errors.New("the file is in place but may not be durable")

func writeFileAtomic(path string, data []byte, mode os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create directory for %s: %w", path, err)
	}
	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("create temporary file for %s: %w", path, err)
	}
	tmpName := tmp.Name()
	committed := false
	defer func() {
		if !committed {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	if err := tmp.Chmod(mode); err != nil {
		return fmt.Errorf("set mode of %s: %w", path, err)
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("sync %s: %w", path, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close %s: %w", path, err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("replace %s: %w", path, err)
	}
	committed = true
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("open directory of %s: %w (%w)", path, err, errNotDurable)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("sync directory of %s: %w (%w)", path, err, errNotDurable)
	}
	return nil
}

// readSecret reads a secret file, refusing one readable by group or others.
// A missing file is ("", nil).
func readSecret(path string) (string, error) {
	fi, err := os.Stat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read %s: %w", path, err)
	}
	if perm := fi.Mode().Perm(); perm&0o077 != 0 {
		return "", fmt.Errorf("%s has mode %04o; it must not be readable by group or others (chmod 600)", path, perm)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read %s: %w", path, err)
	}
	return strings.TrimSpace(string(data)), nil
}

// writeSecret writes a secret file with mode 0600.
func writeSecret(path, value string) error {
	return writeFileAtomic(path, []byte(value+"\n"), 0o600)
}

// randomSecret returns 32 random bytes, hex encoded.
func randomSecret() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generate secret: %w", err)
	}
	return hex.EncodeToString(b), nil
}
