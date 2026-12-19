//go:build e2e

package e2e

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// groupConmon on a ps listing: a container's helper, exec helpers whose
// command comes from the process spec, from the child, or is gone, and a
// process that is not conmon. Runs without containers.
func TestConmonGrouping(t *testing.T) {
	ps := strings.Join([]string{
		"  100     1   500 /usr/bin/conmon --api-version 1 -c aaa -u aaa -r /usr/bin/crun -n synha-e2e-a-synapse-postgres --exit-dir /x",
		"  101     1    40 /usr/bin/conmon --api-version 1 -c aaa -u e1 -r /usr/bin/crun -n synha-e2e-a-synapse-postgres -e --exec-attach --exec-process-spec /spec/e1",
		"  102     1    60 /usr/bin/conmon --api-version 1 -c aaa -u e2 -r /usr/bin/crun -n synha-e2e-a-synapse-postgres -e --exec-attach --exec-process-spec /spec/e2",
		"  103     1    20 /usr/bin/conmon --api-version 1 -c aaa -u e3 -r /usr/bin/crun -n synha-e2e-a-synapse-postgres -e --exec-process-spec /spec/gone",
		"  104   103    19 sh -c dd if=/dev/zero of=/var/lib/postgresql/data/e2e-filler-3 bs=64k",
		"  105     1   290 /usr/bin/conmon --api-version 1 -c bbb -u e4 -r /usr/bin/crun -n synha-e2e-b-synha-agent -e --exec-process-spec /spec/gone2",
		"  106     1     5 /usr/bin/psql -X -q",
	}, "\n")
	read := func(p string) ([]byte, error) {
		switch p {
		case "/spec/e1", "/spec/e2":
			return []byte(`{"args":["psql","-X","-q","-At"],"cwd":"/"}`), nil
		}
		return nil, errors.New("gone")
	}
	n, groups := groupConmon(ps, read)
	if n != 5 {
		t.Fatalf("%d helpers, want 5: %+v", n, groups)
	}
	got := describeConmon(groups, 12)
	for _, want := range []string{
		"2 x synha-e2e-a-synapse-postgres exec: psql -X -q -At (age 40-60s)",
		"1 x synha-e2e-a-synapse-postgres the container (age 500-500s)",
		"1 x synha-e2e-a-synapse-postgres exec, running: sh -c dd if=/dev/zero",
		"1 x synha-e2e-b-synha-agent exec, command gone (age 290-290s)",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}
	if !strings.HasPrefix(got, "2 x ") {
		t.Errorf("largest group not first: %s", got)
	}
	if d := describeConmon(groups, 2); !strings.HasSuffix(d, "and 2 more in 2 groups") {
		t.Errorf("bounded: %s", d)
	}
}

// execTarget finds the container (or compose service) after the options of
// `podman exec` and `compose exec`.
func TestExecTarget(t *testing.T) {
	for _, c := range []struct {
		args      []string
		ct, first string
	}{
		{[]string{"synha-e2e-a-synapse-postgres", "psql", "-X"}, "synha-e2e-a-synapse-postgres", "psql"},
		{[]string{"-i", "synha-e2e-a-synha-agent", "synha", "status"}, "synha-e2e-a-synha-agent", "synha"},
		{[]string{"-T", "etcd", "etcdctl", "endpoint"}, "etcd", "etcdctl"},
		{[]string{"-u", "postgres", "-e", "A=1", "ct", "sh"}, "ct", "sh"},
		{[]string{"-i"}, "", ""},
	} {
		ct, cmd := execTarget(c.args)
		first := ""
		if len(cmd) > 0 {
			first = cmd[0]
		}
		if ct != c.ct || first != c.first {
			t.Errorf("execTarget(%q) = %q, %q; want %q, %q", c.args, ct, cmd, c.ct, c.first)
		}
	}
}

// pgStateAt classifies by the monitor's intervals: answering wins, then
// stopped, else down; oneEvery and topCounts format the report.
func TestExecTallyHelpers(t *testing.T) {
	t0 := time.Date(2026, 12, 19, 20, 0, 0, 0, time.UTC)
	at := func(s int) time.Time { return t0.Add(time.Duration(s) * time.Second) }
	ans := []interval{{from: at(0), to: at(10)}, {from: at(30), to: at(40)}}
	stopped := []interval{{from: at(15), to: at(20)}}
	for s, want := range map[int]int{5: pgUp, 10: pgUp, 12: pgDown, 17: pgStopped, 25: pgDown, 35: pgUp} {
		if got := pgStateAt(at(s), ans, stopped); got != want {
			t.Errorf("at %ds: %d, want %d", s, got, want)
		}
	}
	if d := spanOf(ans); d != 20*time.Second {
		t.Errorf("spanOf = %v", d)
	}
	if s := oneEvery(4, 10*time.Second); s != "one every 2.5s" {
		t.Errorf("oneEvery = %q", s)
	}
	if s := oneEvery(0, time.Minute); s != "none" {
		t.Errorf("oneEvery(0) = %q", s)
	}
	if s := topCounts(map[string]int{"psql": 3, "sh": 5, "dd": 1, "ip": 1}, 2); s != "sh x 5, psql x 3, 2 more" {
		t.Errorf("topCounts = %q", s)
	}
}
