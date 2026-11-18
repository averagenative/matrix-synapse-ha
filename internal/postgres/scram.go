package postgres

import (
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// scramIterations is the iteration count Postgres itself uses for
// password_encryption = scram-sha-256 (scram_iterations' default).
const scramIterations = 4096

// SCRAMVerifier returns the SCRAM-SHA-256 verifier Postgres stores for
// password (RFC 5802, RFC 7677, Postgres's "SCRAM-SHA-256$<iterations>:<salt>
// $<StoredKey>:<ServerKey>" format). Sending the verifier instead of the
// password in ALTER ROLE ... PASSWORD keeps the password itself out of the
// psql command line and out of the server log; Postgres recognises a
// verifier and stores it as it is.
func SCRAMVerifier(password string) (string, error) {
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		return "", fmt.Errorf("generate SCRAM salt: %w", err)
	}
	return scramVerifier(password, salt, scramIterations)
}

func scramVerifier(password string, salt []byte, iterations int) (string, error) {
	stored, server, err := scramKeys(password, salt, iterations)
	if err != nil {
		return "", err
	}
	enc := base64.StdEncoding.EncodeToString
	return fmt.Sprintf("SCRAM-SHA-256$%d:%s$%s:%s", iterations, enc(salt), enc(stored), enc(server)), nil
}

func scramKeys(password string, salt []byte, iterations int) (stored, server []byte, err error) {
	// Postgres applies SASLprep to the password; for the ASCII passwords
	// synha generates that is the identity.
	salted, err := pbkdf2.Key(sha256.New, password, salt, iterations, sha256.Size)
	if err != nil {
		return nil, nil, fmt.Errorf("derive SCRAM key: %w", err)
	}
	mac := func(key []byte, msg string) []byte {
		h := hmac.New(sha256.New, key)
		h.Write([]byte(msg))
		return h.Sum(nil)
	}
	client := mac(salted, "Client Key")
	sum := sha256.Sum256(client)
	return sum[:], mac(salted, "Server Key"), nil
}

// ErrNotSCRAM means a stored password is not a SCRAM-SHA-256 verifier (an
// md5 hash, a plain text password from very old versions, or none).
var ErrNotSCRAM = errors.New("the stored password is not a SCRAM-SHA-256 verifier")

// VerifySCRAM reports whether stored, a role's rolpassword from pg_authid,
// is a SCRAM-SHA-256 verifier of password. It lets synha check that a role
// can log in with the password it holds without sending that password
// anywhere.
func VerifySCRAM(stored, password string) (bool, error) {
	rest, ok := strings.CutPrefix(stored, "SCRAM-SHA-256$")
	if !ok {
		return false, ErrNotSCRAM
	}
	iterSalt, keys, ok := strings.Cut(rest, "$")
	if !ok {
		return false, ErrNotSCRAM
	}
	iterText, saltText, ok1 := strings.Cut(iterSalt, ":")
	storedText, serverText, ok2 := strings.Cut(keys, ":")
	if !ok1 || !ok2 {
		return false, ErrNotSCRAM
	}
	iterations, err := strconv.Atoi(iterText)
	if err != nil || iterations < 1 || iterations > 10_000_000 {
		return false, fmt.Errorf("SCRAM verifier: bad iteration count %q", iterText)
	}
	dec := base64.StdEncoding.DecodeString
	salt, err1 := dec(saltText)
	wantStored, err2 := dec(storedText)
	wantServer, err3 := dec(serverText)
	if err := errors.Join(err1, err2, err3); err != nil {
		return false, fmt.Errorf("SCRAM verifier: %w", err)
	}
	gotStored, gotServer, err := scramKeys(password, salt, iterations)
	if err != nil {
		return false, err
	}
	return subtle.ConstantTimeCompare(gotStored, wantStored) == 1 &&
		subtle.ConstantTimeCompare(gotServer, wantServer) == 1, nil
}
