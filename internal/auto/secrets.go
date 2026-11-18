package auto

import (
	"crypto/rand"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strings"
)

// Fixed role names in the Patroni configuration.
const (
	PatroniRESTUser = "synha"
	RewindUser      = "synha_rewind"
)

// passwordAlphabet has no character that needs quoting in YAML, a URL or
// pg_hba.conf.
const passwordAlphabet = "ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz23456789"

// passwordLength gives about 180 bits from the alphabet above.
const passwordLength = 32

// NewPassword returns a random password of at least 32 characters.
func NewPassword() (string, error) {
	max := big.NewInt(int64(len(passwordAlphabet)))
	b := make([]byte, passwordLength)
	for i := range b {
		n, err := rand.Int(rand.Reader, max)
		if err != nil {
			return "", fmt.Errorf("generate password: %w", err)
		}
		b[i] = passwordAlphabet[n.Int64()]
	}
	return string(b), nil
}

// NewSecrets generates the secrets of a new cluster. A non-empty
// replicationPassword is kept: a cluster that moves from manual mode already
// uses one, and changing it would break the standby.
func NewSecrets(replicationPassword string) (Secrets, error) {
	s := Secrets{
		PatroniRESTUser:     PatroniRESTUser,
		RewindUser:          RewindUser,
		ReplicationPassword: replicationPassword,
	}
	var err error
	if s.PatroniRESTPassword, err = NewPassword(); err != nil {
		return s, err
	}
	if s.RewindPassword, err = NewPassword(); err != nil {
		return s, err
	}
	if s.ReplicationPassword == "" {
		if s.ReplicationPassword, err = NewPassword(); err != nil {
			return s, err
		}
	}
	return s, nil
}

// Complete reports the first empty field.
func (s Secrets) Complete() error {
	for name, v := range map[string]string{
		"patroni_rest_user": s.PatroniRESTUser, "patroni_rest_password": s.PatroniRESTPassword,
		"replication_password": s.ReplicationPassword,
		"rewind_user":          s.RewindUser, "rewind_password": s.RewindPassword,
	} {
		if v == "" {
			return fmt.Errorf("secrets: %s is empty", name)
		}
	}
	return nil
}

// ReadSecretFile reads a one-line secret file such as the cluster token or
// the replication password. A missing file is "", nil.
func ReadSecretFile(path string) (string, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(b)), nil
}

// WriteSecretFile writes value and a newline with mode 0600, the way the
// agent writes its own secret files.
func WriteSecretFile(path, value string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	return WriteFile(path, []byte(value+"\n"), 0o600)
}

// EnsureClusterToken returns the cluster token in path, creating a new one
// (32 random bytes, hex) when the file does not exist. created says which.
func EnsureClusterToken(path string) (token string, created bool, err error) {
	if token, err = ReadSecretFile(path); err != nil || token != "" {
		return token, false, err
	}
	b := make([]byte, 32)
	if _, err = rand.Read(b); err != nil {
		return "", false, fmt.Errorf("generate cluster token: %w", err)
	}
	token = fmt.Sprintf("%x", b)
	return token, true, WriteSecretFile(path, token)
}
