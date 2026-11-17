package agent

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strings"

	"github.com/averagenative/matrix-synapse-ha/internal/filesync"
)

// FileCredentials is the production Credentials: key files on disk and the
// sync sidecar's authorized_keys file.
type FileCredentials struct {
	// KeyFile is the private sync key; the public key is KeyFile+".pub".
	KeyFile string
	// HostKeyFile is this node's sidecar public host key; may be empty.
	HostKeyFile string
	// AuthorizedKeysFile is what the sidecar mounts as its authorized key.
	AuthorizedKeysFile string
	// KnownHostsFile pins the peer sidecar's host key.
	KnownHostsFile string
	// Root is the sync root.
	Root string
}

var _ Credentials = (*FileCredentials)(nil)

// EnsureKeyPair implements Credentials.
func (c *FileCredentials) EnsureKeyPair() (string, error) {
	pubPath := c.KeyFile + ".pub"
	if data, err := os.ReadFile(pubPath); err == nil {
		return strings.TrimSpace(string(data)), nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return "", fmt.Errorf("read sync public key: %w", err)
	}
	if _, err := os.Stat(c.KeyFile); err == nil {
		return "", fmt.Errorf("sync private key %s exists without its public key %s; restore it or remove both", c.KeyFile, pubPath)
	}
	if err := os.MkdirAll(filepath.Dir(c.KeyFile), 0o700); err != nil {
		return "", fmt.Errorf("create sync key directory: %w", err)
	}
	return filesync.GenerateKeyPair(c.KeyFile)
}

// HostKey implements Credentials.
func (c *FileCredentials) HostKey() (string, error) {
	if c.HostKeyFile == "" {
		return "", nil
	}
	data, err := os.ReadFile(c.HostKeyFile)
	if err != nil {
		return "", fmt.Errorf("read sync sidecar host key: %w", err)
	}
	return strings.TrimSpace(string(data)), nil
}

// InstallPeer implements Credentials.
func (c *FileCredentials) InstallPeer(_ context.Context, p PeerInfo) error {
	var errs []error
	if p.SyncHostKey != "" && p.SyncTarget != "" {
		line, err := knownHostsLine(p.SyncTarget, p.SyncHostKey)
		if err == nil {
			err = writeFileAtomic(c.KnownHostsFile, []byte(line+"\n"), 0o600)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("pin peer sync host key: %w", err))
		}
	}
	if p.SyncPublicKey != "" {
		entry := []byte(filesync.AuthorizedKeyEntry(p.SyncPublicKey, c.Root) + "\n")
		if old, _ := os.ReadFile(c.AuthorizedKeysFile); !bytes.Equal(old, entry) {
			// The sidecar runs as root and picks up a changed file within
			// seconds, without a restart; 0644 lets it read the file
			// whatever user the agent runs as. The line is a public key.
			if err := writeFileAtomic(c.AuthorizedKeysFile, entry, 0o644); err != nil {
				errs = append(errs, fmt.Errorf("authorize peer sync key: %w", err))
			}
		}
	}
	return errors.Join(errs...)
}

// EnsureSentinel implements Credentials.
func (c *FileCredentials) EnsureSentinel() error { return filesync.EnsureSentinel(c.Root) }

// knownHostsLine pins hostKey ("type base64 [comment]") for target.
func knownHostsLine(target, hostKey string) (string, error) {
	host, port, err := net.SplitHostPort(target)
	if err != nil {
		return "", fmt.Errorf("sync target %q is not host:port", target)
	}
	f := strings.Fields(hostKey)
	if len(f) < 2 {
		return "", fmt.Errorf("host key %q is not in \"type key\" form", hostKey)
	}
	name := host
	if port != "22" {
		name = "[" + host + "]:" + port
	}
	return name + " " + f[0] + " " + f[1], nil
}
