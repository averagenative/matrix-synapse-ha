package filesync

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/pem"
	"fmt"
	"os"
	"strings"
)

const keyComment = "synha-sync"

// EnsureSentinel creates the sentinel file under root if it is missing. Run
// it where the volume is known to be mounted (synha init or join); the sync
// refuses to run without it.
func EnsureSentinel(root string) error {
	fi, err := os.Stat(root)
	if err != nil {
		return fmt.Errorf("sync root: %w", err)
	}
	if !fi.IsDir() {
		return fmt.Errorf("sync root %s is not a directory", root)
	}
	path := root + string(os.PathSeparator) + SentinelName
	// The sentinel holds nothing secret, and it sits in the operator's
	// Synapse directory: a backup job that runs as the operator must be able
	// to read it. A root-only sentinel once made a nightly `tar` of that
	// directory fail. So it is world-readable and, where possible, owned by
	// whoever owns the directory.
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644) //nolint:gosec // not a secret; the operator's backup must read it
	if err != nil {
		if os.IsExist(err) {
			return nil
		}
		return fmt.Errorf("create sentinel: %w", err)
	}
	_, werr := f.WriteString("synha sync root: if this file is missing, the volume is not mounted and sync is refused.\n")
	if cerr := f.Close(); werr == nil {
		werr = cerr
	}
	if werr != nil {
		return fmt.Errorf("write sentinel: %w", werr)
	}
	// The umask may have narrowed the mode. Neither call is fatal: the sync
	// only needs the file to exist.
	_ = os.Chmod(path, 0o644) //nolint:gosec // as above
	if uid, gid, ok := owner(fi); ok {
		_ = os.Chown(path, uid, gid)
	}
	return nil
}

// GenerateKeyPair writes a new unencrypted ed25519 private key to
// privatePath in OpenSSH format (mode 0600, refusing to overwrite) and a
// public key to privatePath+".pub". It returns the public key in
// authorized_keys form without options; wrap it with AuthorizedKeyEntry.
// It builds the OpenSSH format with the standard library; ssh-keygen is not
// needed.
func GenerateKeyPair(privatePath string) (string, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return "", fmt.Errorf("generate key: %w", err)
	}
	const keyType = "ssh-ed25519"
	pubBlob := sshString(nil, []byte(keyType))
	pubBlob = sshString(pubBlob, pub)

	var check [4]byte
	if _, err := rand.Read(check[:]); err != nil {
		return "", fmt.Errorf("generate key: %w", err)
	}
	// The private section is padded to the cipher block size (8 for none).
	sec := append([]byte(nil), check[:]...)
	sec = append(sec, check[:]...)
	sec = sshString(sec, []byte(keyType))
	sec = sshString(sec, pub)
	sec = sshString(sec, priv) // seed followed by public key
	sec = sshString(sec, []byte(keyComment))
	for i := byte(1); len(sec)%8 != 0; i++ {
		sec = append(sec, i)
	}

	body := []byte("openssh-key-v1\x00")
	body = sshString(body, []byte("none")) // cipher
	body = sshString(body, []byte("none")) // kdf
	body = sshString(body, nil)            // kdf options
	body = binary.BigEndian.AppendUint32(body, 1)
	body = sshString(body, pubBlob)
	body = sshString(body, sec)

	line := keyType + " " + base64.StdEncoding.EncodeToString(pubBlob) + " " + keyComment

	f, err := os.OpenFile(privatePath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return "", fmt.Errorf("create private key: %w", err)
	}
	werr := pem.Encode(f, &pem.Block{Type: "OPENSSH PRIVATE KEY", Bytes: body})
	if cerr := f.Close(); werr == nil {
		werr = cerr
	}
	if werr != nil {
		_ = os.Remove(privatePath)
		return "", fmt.Errorf("write private key: %w", werr)
	}
	if err := os.WriteFile(privatePath+".pub", []byte(line+"\n"), 0o600); err != nil {
		return "", fmt.Errorf("write public key: %w", err)
	}
	return line, nil
}

func sshString(dst, s []byte) []byte {
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(s))) //nolint:gosec // lengths here are tiny
	return append(dst, s...)
}

// AuthorizedKeyEntry returns the authorized_keys line for the sidecar: the
// key may only run the sidecar's synha-rrsync wrapper, which runs rrsync in
// write-only mode confined to root and refuses when root lacks the sentinel
// file (volume not mounted). The key gets no shell, tty, forwarding or rc
// files.
func AuthorizedKeyEntry(publicKeyLine, root string) string {
	root = strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(root)
	return `command="synha-rrsync ` + root + `",restrict ` + strings.TrimSpace(publicKeyLine)
}
