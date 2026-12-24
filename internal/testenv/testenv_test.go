package testenv

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestRequired(t *testing.T) {
	for _, c := range []struct {
		name, engine, ci, kind string
		want                   bool
	}{
		{"plain go test", "", "", "", false},
		{"plain go test, podman test", "", "", "podman", false},
		{"explicit engine, any kind", "podman", "", "", true},
		{"explicit engine, its own kind", "docker", "", "docker", true},
		{"explicit engine, the other kind", "docker", "", "podman", false},
		{"auto without CI", "auto", "", "", false},
		{"CI without a variable", "", "true", "podman", true},
		{"CI with auto", "auto", "true", "", true},
		{"CI false", "", "false", "", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("SYNHA_TEST_ENGINE", c.engine)
			t.Setenv("CI", c.ci)
			if got := Required(c.kind); got != c.want {
				t.Errorf("Required(%q) with SYNHA_TEST_ENGINE=%q CI=%q = %v, want %v", c.kind, c.engine, c.ci, got, c.want)
			}
		})
	}
}

func TestWaitReturnsTheLastErrorAndTheServiceOutput(t *testing.T) {
	var log Log
	_, _ = log.Write([]byte("Error: boom\n"))
	n := 0
	err := Wait(600*time.Millisecond, &log, func() error { n++; return errors.New("not yet") })
	if err == nil || !strings.Contains(err.Error(), "not yet") || !strings.Contains(err.Error(), "Error: boom") {
		t.Fatalf("Wait = %v, want the last error and the service's output", err)
	}
	if n < 2 {
		t.Errorf("Wait tried %d times in 600 ms, want it to poll", n)
	}
	k := 0
	if err := Wait(5*time.Second, nil, func() error {
		if k++; k < 3 {
			return errors.New("not yet")
		}
		return nil
	}); err != nil || k != 3 {
		t.Errorf("Wait = %v after %d tries, want nil after 3", err, k)
	}
}
