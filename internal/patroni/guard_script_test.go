package patroni

import (
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// TestGuardScript runs the Python unit tests of the Patroni image's start
// guard (deploy/images/postgres-patroni/synha-guard.py) when a python3 with
// PyYAML is available. The guard decides whether Patroni may create or adopt
// a cluster, so it is tested with every `go test`, not only when the image is
// built.
func TestGuardScript(t *testing.T) {
	py, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not found")
	}
	if err := exec.Command(py, "-I", "-c", "import yaml").Run(); err != nil {
		t.Skip("python3 has no PyYAML")
	}
	dir, err := filepath.Abs("../../deploy/images/postgres-patroni")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(py, "-I", filepath.Join(dir, "guard_test.py"))
	cmd.WaitDelay = time.Minute
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("guard_test.py: %v\n%s", err, out)
	}
	t.Logf("%s", out)
}

// TestTimelineScript runs the Python unit tests of unique timeline numbers
// (design D45): the shared logic in synha_timeline.py, the pre_promote hook
// against a fake etcd, and the postgres wrapper (synha-postgres.py) in front
// of a fake postgres.
func TestTimelineScript(t *testing.T) {
	py, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not found")
	}
	if err := exec.Command(py, "-I", "-c", "import yaml").Run(); err != nil {
		t.Skip("python3 has no PyYAML")
	}
	dir, err := filepath.Abs("../../deploy/images/postgres-patroni")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(py, "-I", filepath.Join(dir, "timeline_test.py"))
	cmd.WaitDelay = time.Minute
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("timeline_test.py: %v\n%s", err, out)
	}
	t.Logf("%s", out)
}
