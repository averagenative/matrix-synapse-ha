package cli

import (
	"os"
	"regexp"
	"strings"
	"testing"
	"time"
)

var checkDurationRe = regexp.MustCompile(`[0-9]+(\.[0-9]+)?(ms|µs|s)\b`)

// darkCheck runs `synha auto check` against a cluster whose third member
// accepts connections and never answers, and returns the output with the
// durations masked, the error and how long it took.
func darkCheck(t *testing.T, args ...string) (string, error, time.Duration) {
	t.Helper()
	old, oldP := etcdCheckTimeout, patroniCheckTimeout
	etcdCheckTimeout, patroniCheckTimeout = time.Second, 300*time.Millisecond
	t.Cleanup(func() { etcdCheckTimeout, patroniCheckTimeout = old, oldP })
	n := healthyNode(t, nil, [3]bool{true, true, false})
	// The smallest read budget (1 s), so the read-time row waits 2 s for the dark member.
	n.cfg.Synapse.StopTimeout = time.Second
	n.cfg.Auto.ServeLease = 9 * time.Second
	b, err := n.cfg.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(n.path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	budget := n.cfg.StoreReadBudget()
	t.Logf("read budget %v", budget)
	if budget > 1500*time.Millisecond {
		t.Fatalf("read budget = %v", budget)
	}
	blackHole(t, "127.0.0.3", n.cfg.Auto.Etcd.ClientPort)
	start := time.Now()
	out, _, err := run(t, false, "", append([]string{"--config", n.path, "auto", "check"}, args...)...)
	took := time.Since(start)
	masked := checkDurationRe.ReplaceAllString(out, "T")
	if p := os.Getenv("SYNHA_TEST_DUMP_CHECK"); p != "" {
		_ = os.WriteFile(p, []byte(masked), 0o600)
	}
	return masked, err, took
}

// With a member that never answers, `synha auto check` still asks every
// member and reports each one, and the probes that do not depend on each
// other run together (D56): the command takes about one timeout for the
// etcd probes, not one per probe, and the rows are those of the serial run,
// in the same order.
func TestAutoCheckDarkMemberRunsProbesTogether(t *testing.T) {
	out, err, took := darkCheck(t)
	if err != nil { // two of three members answer: warnings only, exit code 0
		t.Fatalf("one dark member of three but the check failed: %v\n%s", err, out)
	}
	// The read-time row waits twice the agent's read budget (2 s here) for
	// the dark member; the etcd probes (1 s each here) must not add up
	// to more than that: six of them in turn would take 5 s or more.
	if took > 3200*time.Millisecond {
		t.Errorf("check took %v with one dark member; the probes are not concurrent", took)
	}
	var names []string
	for _, l := range strings.Split(out, "\n") {
		if f := strings.Fields(l); len(f) > 0 && f[0] != "CHECK" {
			names = append(names, strings.TrimSpace(strings.SplitN(l, "  ", 2)[0]))
		}
	}
	order := []string{"etcd 127.0.0.1", "etcd 127.0.0.2", "etcd 127.0.0.3", "etcd quorum", "etcd members", "etcd cluster ID",
		"etcd alarms", "etcd database size", "clocks", "etcd cluster version", "synha versions", "cluster in etcd", "etcd read time"}
	pos := -1
	for _, want := range order {
		found := -1
		for i, n := range names {
			if i > pos && strings.HasPrefix(n, want) {
				found = i
				break
			}
		}
		if found < 0 {
			t.Fatalf("row %q missing or out of order after %d:\n%s", want, pos, out)
		}
		pos = found
	}
	if got := checkRowOf(out, "etcd read time"); got != resOK && got != resWarn && got != resFail {
		t.Errorf("etcd read time = %q\n%s", got, out)
	}
	if !strings.Contains(out, "127.0.0.3:") || !strings.Contains(out, "failed (") {
		t.Errorf("the dark member has no result of its own:\n%s", out)
	}
}
