package synapse

import (
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The start gate deploy/compose/synapse-start.sh (design D33), run with this
// host's sh and python3 against a stand-in for the image's /start.py.
func TestStartGateScript(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("no sh")
	}
	py, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("no python3")
	}
	script, err := filepath.Abs("../../deploy/compose/synapse-start.sh")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	token := filepath.Join(dir, "token")
	startEnv := func(shebang string) string {
		p := filepath.Join(dir, "start-"+strings.ReplaceAll(strings.TrimPrefix(shebang, "#!"), "/", "_")+".py")
		body := shebang + "\nimport sys\nprint(\"START \" + \" \".join(sys.argv[1:]))\n"
		if err := os.WriteFile(p, []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
		return p
	}
	envStart, absStart := startEnv("#!/usr/bin/env python3"), startEnv("#!"+py)
	writeToken := func(v any) {
		data, _ := json.Marshal(v)
		if err := os.WriteFile(token, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	now := float64(time.Now().UnixNano()) / 1e9
	for _, tc := range []struct {
		name  string
		token any // nil: no file; a string: raw content
		start string
		args  []string
		run   string // "" when refused
	}{
		{"no token", nil, envStart, nil, ""},
		{"expired", map[string]any{"not_after": now - 1}, envStart, nil, ""},
		{"garbage", "{not json", envStart, nil, ""},
		{"not_after missing", map[string]any{"epoch": 3}, envStart, nil, ""},
		{"not_after a boolean", map[string]any{"not_after": true}, envStart, nil, ""},
		{"valid", map[string]any{"not_after": now + 30, "epoch": 3, "node": "a"}, envStart, nil, "START "},
		{"valid with arguments", map[string]any{"not_after": now + 30}, absStart, []string{"run", "--x"}, "START run --x"},
		{"generate without a token", nil, envStart, []string{"generate"}, "START generate"},
		{"migrate_config without a token", nil, absStart, []string{"migrate_config"}, "START migrate_config"},
		{"run without a token", nil, envStart, []string{"run"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_ = os.Remove(token)
			switch v := tc.token.(type) {
			case nil:
			case string:
				if err := os.WriteFile(token, []byte(v), 0o644); err != nil {
					t.Fatal(err)
				}
			default:
				writeToken(v)
			}
			cmd := exec.Command(sh, append([]string{script}, tc.args...)...)
			cmd.Env = append(os.Environ(), "SYNHA_START_TOKEN="+token, "SYNHA_SYNAPSE_START="+tc.start)
			var out, errOut strings.Builder
			cmd.Stdout, cmd.Stderr = &out, &errOut
			err := cmd.Run()
			var exit *exec.ExitError
			switch {
			case tc.run == "":
				if !errors.As(err, &exit) || exit.ExitCode() != 77 {
					t.Fatalf("exit %v, want 77\nstdout %s\nstderr %s", err, out.String(), errOut.String())
				}
				if !strings.Contains(errOut.String(), "synha did not authorise this start of Synapse") ||
					strings.Count(strings.TrimSpace(errOut.String()), "\n") != 0 || strings.Contains(out.String(), "START") {
					t.Fatalf("stdout %q stderr %q", out.String(), errOut.String())
				}
			case err != nil:
				t.Fatalf("%v\nstdout %s\nstderr %s", err, out.String(), errOut.String())
			case !strings.Contains(out.String(), tc.run+"\n"):
				t.Fatalf("stdout %q, want %q", out.String(), tc.run)
			}
		})
	}
}
