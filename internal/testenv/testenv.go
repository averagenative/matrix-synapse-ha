// Package testenv decides, for the tests that need a container engine,
// whether a missing engine skips the test or fails it.
//
// A run that was told to have an engine (SYNHA_TEST_ENGINE set, which CI and
// the Makefile targets always do, or CI=true) must not turn "the engine did
// not start" into a skip: a skipped suite reports success. CI run
// 51475429730 passed "e2e auto (podman, new)" in 1m20s that way: the Podman
// API socket was not reachable within 5 s, and the whole suite was skipped. A
// developer's plain `go test` with no engine and no variable still skips.
package testenv

import (
	"bytes"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

// Marker starts the message of every skip this package makes. The CI
// workflow fails a job whose test output contains it.
const Marker = "NO-ENGINE:"

// Required reports whether the run is meant to have the engine. kind is
// "podman" or "docker" for a test that needs that engine, or "" for any.
func Required(kind string) bool {
	want := os.Getenv("SYNHA_TEST_ENGINE")
	switch {
	case want != "" && want != "auto":
		return kind == "" || want == kind
	case os.Getenv("CI") == "true":
		return true
	}
	return false
}

// SkipOrFail ends the test because the engine (of the given kind, or "" for
// any) is missing or unusable: a failure when the run is meant to have one,
// a skip otherwise.
func SkipOrFail(t testing.TB, kind, format string, args ...any) {
	t.Helper()
	msg := fmt.Sprintf(format, args...)
	if Required(kind) {
		t.Fatalf("%s the run requires a container engine (SYNHA_TEST_ENGINE=%q, CI=%q) and it is not usable: %s",
			Marker, os.Getenv("SYNHA_TEST_ENGINE"), os.Getenv("CI"), msg)
	}
	t.Skipf("%s %s", Marker, msg)
}

// ServiceBudget is how long a test waits for a Podman API service it started
// to answer. `podman system service` creates its socket at once but answers
// only when its storage and network setup are done, which took more than 5 s
// on a CI runner (run 51475429730: "context deadline exceeded" from the first
// ping, and the whole suite skipped).
const ServiceBudget = 60 * time.Second

// Log collects a started service's stderr and stdout, for the failure message.
type Log struct {
	mu sync.Mutex
	b  bytes.Buffer
}

// Write implements io.Writer.
func (l *Log) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

// String is the last 2000 bytes written.
func (l *Log) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := strings.TrimSpace(l.b.String())
	if len(s) > 2000 {
		s = "..." + s[len(s)-2000:]
	}
	return s
}

// Wait calls try every 250 ms until it returns nil or the budget passes, and
// returns the last error then, with what the service printed.
func Wait(budget time.Duration, svc *Log, try func() error) error {
	deadline := time.Now().Add(budget)
	for {
		err := try()
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			out := ""
			if svc != nil && svc.String() != "" {
				out = "; the service printed: " + svc.String()
			}
			return fmt.Errorf("no answer within %v: %w%s", budget, err, out)
		}
		time.Sleep(250 * time.Millisecond)
	}
}
