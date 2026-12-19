//go:build e2e

package e2e

import (
	"errors"
	"strings"
	"testing"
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
