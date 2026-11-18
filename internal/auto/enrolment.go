package auto

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
)

// Enrolment state of the issuing node. Every enrolment needs a join token
// that is bound to one node ID, used once and expires. `synha auto init`
// mints one for each other member; `synha auto allow-enroll` mints another
// when a member has to enroll again. The tokens are stored as hashes.

// FileEnrolment is the issuer's enrolment state in auto.dir.
const FileEnrolment = "enrolment.yaml"

// fileEnrolmentLock serialises the agent and the CLI.
const fileEnrolmentLock = ".enrolment.lock"

// DefaultJoinTokenTTL is how long a join token stays valid.
const DefaultJoinTokenTTL = 24 * time.Hour

// ErrBadJoinToken is the one answer to every unusable join token, so a
// caller learns nothing about which part was wrong.
var ErrBadJoinToken = errors.New("the join token is not valid: it is unknown, used, expired or for another node; " +
	"mint a new one with `synha auto allow-enroll <node-id>` on the issuing node")

// JoinToken is a pending allowance for one enrolment.
type JoinToken struct {
	ID           string    `yaml:"id"`
	NodeID       string    `yaml:"node_id"`
	SecretSHA256 string    `yaml:"secret_sha256"`
	Created      time.Time `yaml:"created"`
	Expires      time.Time `yaml:"expires"`
}

// EnrolledMember records a completed enrolment.
type EnrolledMember struct {
	NodeID string    `yaml:"node_id"`
	At     time.Time `yaml:"at"`
	// Serial is the serial number of the certificate issued, in hex.
	Serial string `yaml:"serial"`
	// Remote is the address the request came from, as the agent saw it.
	Remote string `yaml:"remote,omitempty"`
}

// EnrolmentState is the content of FileEnrolment.
type EnrolmentState struct {
	Tokens   []JoinToken      `yaml:"tokens"`
	Enrolled []EnrolledMember `yaml:"enrolled"`
}

// LoadEnrolment reads FileEnrolment. A missing file is an empty state.
func LoadEnrolment(dir string) (EnrolmentState, error) {
	var st EnrolmentState
	b, err := os.ReadFile(Path(dir, FileEnrolment))
	if errors.Is(err, os.ErrNotExist) {
		return st, nil
	}
	if err != nil {
		return st, err
	}
	if err := yaml.Unmarshal(b, &st); err != nil {
		return st, fmt.Errorf("parse %s: %w", Path(dir, FileEnrolment), err)
	}
	return st, nil
}

func saveEnrolment(dir string, st EnrolmentState) error {
	b, err := yaml.Marshal(st)
	if err != nil {
		return err
	}
	head := "# Enrolment state of the issuing node, written by synha. Join tokens are stored as hashes.\n"
	return WriteFile(Path(dir, FileEnrolment), append([]byte(head), b...), 0o600)
}

// LastEnrolment returns the most recent enrolment of nodeID.
func (st EnrolmentState) LastEnrolment(nodeID string) (EnrolledMember, bool) {
	var out EnrolledMember
	found := false
	for _, e := range st.Enrolled {
		if e.NodeID == nodeID && (!found || e.At.After(out.At)) {
			out, found = e, true
		}
	}
	return out, found
}

func hashSecret(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func randomHex(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// MintJoinToken creates a join token for nodeID, valid for ttl, replacing
// any pending one for that node. It runs on the issuing node only. The token
// is returned once and stored only as a hash.
func MintJoinToken(cfg config.Config, nodeID string, ttl time.Duration, now time.Time) (token string, expires time.Time, err error) {
	if !HasCAKey(cfg) {
		return "", time.Time{}, fmt.Errorf("%s does not exist: only the issuing node mints join tokens", Path(cfg.Auto.Dir, FileCAKey))
	}
	member, ok := findMember(cfg, nodeID)
	switch {
	case !ok:
		return "", time.Time{}, fmt.Errorf("node %q is not listed in auto.members", nodeID)
	case member.NodeID == cfg.NodeID:
		return "", time.Time{}, fmt.Errorf("node %q is this node, which needs no enrolment", nodeID)
	case ttl <= 0 || ttl > 7*24*time.Hour:
		return "", time.Time{}, fmt.Errorf("a join token must be valid for more than 0 and at most 168 hours, not %s", ttl)
	}
	id, err := randomHex(4)
	if err != nil {
		return "", time.Time{}, err
	}
	secret, err := randomHex(16)
	if err != nil {
		return "", time.Time{}, err
	}
	expires = now.Add(ttl).UTC().Truncate(time.Second)
	err = withEnrolmentLock(cfg.Auto.Dir, func() error {
		st, err := LoadEnrolment(cfg.Auto.Dir)
		if err != nil {
			return err
		}
		st.Tokens = slices.DeleteFunc(st.Tokens, func(t JoinToken) bool {
			return t.NodeID == nodeID || !t.Expires.After(now)
		})
		st.Tokens = append(st.Tokens, JoinToken{
			ID: id, NodeID: nodeID, SecretSHA256: hashSecret(secret),
			Created: now.UTC().Truncate(time.Second), Expires: expires,
		})
		return saveEnrolment(cfg.Auto.Dir, st)
	})
	if err != nil {
		return "", time.Time{}, err
	}
	return id + "." + secret, expires, nil
}

// ParseJoinToken splits a token into its ID and secret.
func ParseJoinToken(token string) (id, secret string, err error) {
	id, secret, ok := strings.Cut(strings.TrimSpace(token), ".")
	if !ok || len(id) != 8 || len(secret) != 32 {
		return "", "", errors.New("a join token has the form <8 hex digits>.<32 hex digits>, as `synha auto init` and `synha auto allow-enroll` print it")
	}
	return id, secret, nil
}

// CheckJoinToken reports whether token is a pending, unexpired join token,
// for nodeID or, when nodeID is empty, for any member. It changes nothing.
// The issuing node answers anything about the cluster only to a caller that
// presents one (the hello route, and refusals that would tell which node IDs
// or settings exist).
func CheckJoinToken(cfg config.Config, token, nodeID string, now time.Time) error {
	id, secret, err := ParseJoinToken(token)
	if err != nil {
		return ErrBadJoinToken
	}
	return withEnrolmentLock(cfg.Auto.Dir, func() error {
		st, err := LoadEnrolment(cfg.Auto.Dir)
		if err != nil {
			return err
		}
		i := slices.IndexFunc(st.Tokens, func(t JoinToken) bool { return t.ID == id })
		if i < 0 {
			return ErrBadJoinToken
		}
		t := st.Tokens[i]
		match := subtle.ConstantTimeCompare([]byte(hashSecret(secret)), []byte(t.SecretSHA256)) == 1
		if !match || (nodeID != "" && t.NodeID != nodeID) || !t.Expires.After(now) {
			return ErrBadJoinToken
		}
		return nil
	})
}

// ConsumeJoinToken checks token for nodeID and, when it is valid, runs issue
// and then marks the token used and records the enrolment, all under the
// enrolment lock. issue returns the serial number of the certificate it
// issued. An invalid token gives ErrBadJoinToken; nothing is recorded when
// issue fails.
func ConsumeJoinToken(cfg config.Config, token, nodeID, remote string, now time.Time, issue func() (serial string, err error)) error {
	id, secret, err := ParseJoinToken(token)
	if err != nil {
		return ErrBadJoinToken
	}
	return withEnrolmentLock(cfg.Auto.Dir, func() error {
		st, err := LoadEnrolment(cfg.Auto.Dir)
		if err != nil {
			return err
		}
		i := slices.IndexFunc(st.Tokens, func(t JoinToken) bool { return t.ID == id })
		if i < 0 {
			return ErrBadJoinToken
		}
		t := st.Tokens[i]
		match := subtle.ConstantTimeCompare([]byte(hashSecret(secret)), []byte(t.SecretSHA256)) == 1
		if !match || t.NodeID != nodeID || !t.Expires.After(now) {
			return ErrBadJoinToken
		}
		serial, err := issue()
		if err != nil {
			return err
		}
		st.Tokens = slices.Delete(st.Tokens, i, i+1)
		st.Enrolled = append(st.Enrolled, EnrolledMember{NodeID: nodeID, At: now.UTC().Truncate(time.Second), Serial: serial, Remote: remote})
		return saveEnrolment(cfg.Auto.Dir, st)
	})
}

func findMember(cfg config.Config, nodeID string) (config.Member, bool) {
	for _, m := range cfg.Auto.Members {
		if m.NodeID == nodeID {
			return m, true
		}
	}
	return config.Member{}, false
}
