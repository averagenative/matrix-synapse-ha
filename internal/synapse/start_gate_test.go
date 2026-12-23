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
// host's sh and python3 against a stand-in for the image's /start.py, with
// stand-ins for /proc's boot ID and uptime.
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
	if p := os.Getenv("SYNHA_GATE_SCRIPT"); p != "" {
		script = p
	}
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	token := filepath.Join(dir, "token")
	bootFile, upFile := filepath.Join(dir, "boot_id"), filepath.Join(dir, "uptime")
	setProc := func(boot, up string) {
		for p, v := range map[string]string{bootFile: boot, upFile: up} {
			_ = os.Remove(p)
			if v != "-" {
				if err := os.WriteFile(p, []byte(v), 0o644); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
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
	// A valid token: boot "b1", uptime 1000 s at the write, until 1030 s.
	tok := func(changes map[string]any) map[string]any {
		m := map[string]any{"not_after": now + 30, "boot_id": "b1", "boot_until": 1030.0, "boot_written": 1000.0, "epoch": 3, "node": "a"}
		for k, v := range changes {
			if v == nil {
				delete(m, k)
			} else {
				m[k] = v
			}
		}
		return m
	}
	const boot, up = "b1\n", "1010.50 4000.00\n"
	for _, tc := range []struct {
		name     string
		token    any // nil: no file; a string: raw content
		boot, up string
		start    string
		args     []string
		run      string // "" when refused
	}{
		{"no token", nil, boot, up, envStart, nil, ""},
		{"expired on the wall clock", tok(map[string]any{"not_after": now - 1}), boot, up, envStart, nil, ""},
		{"garbage", "{not json", boot, up, envStart, nil, ""},
		{"not_after missing", tok(map[string]any{"not_after": nil}), boot, up, envStart, nil, ""},
		{"not_after a boolean", tok(map[string]any{"not_after": true}), boot, up, envStart, nil, ""},
		{"valid", tok(nil), boot, up, envStart, nil, "START "},
		{"valid with arguments", tok(nil), boot, up, absStart, []string{"run", "--x"}, "START run --x"},
		// The boot clock: a wall clock stepped back cannot revive a token.
		{"expired on the boot clock, wall clock stepped back", tok(nil), boot, "1031.00 0\n", envStart, nil, ""},
		{"another boot", tok(nil), "b2\n", up, envStart, nil, ""},
		{"uptime below the write (not the host's)", tok(nil), boot, "3.20 1.00\n", envStart, nil, ""},
		{"no boot_id in the token", tok(map[string]any{"boot_id": nil}), boot, up, envStart, nil, ""},
		{"no boot_until in the token", tok(map[string]any{"boot_until": nil}), boot, up, envStart, nil, ""},
		{"boot ID unreadable", tok(nil), "-", up, envStart, nil, ""},
		{"uptime unreadable", tok(nil), boot, "-", envStart, nil, ""},
		{"uptime unparsable", tok(nil), boot, "soon\n", envStart, nil, ""},
		{"empty boot ID", tok(nil), "\n", up, envStart, nil, ""},
		{"generate without a token", nil, "-", "-", envStart, []string{"generate"}, "START generate"},
		{"migrate_config without a token", nil, boot, up, absStart, []string{"migrate_config"}, "START migrate_config"},
		{"run without a token", nil, boot, up, envStart, []string{"run"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_ = os.Remove(token)
			setProc(tc.boot, tc.up)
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
			cmd.Env = append(os.Environ(), "SYNHA_START_TOKEN="+token, "SYNHA_SYNAPSE_START="+tc.start,
				"SYNHA_BOOT_ID_FILE="+bootFile, "SYNHA_UPTIME_FILE="+upFile)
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
