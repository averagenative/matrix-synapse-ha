//go:build e2e

package e2e

// Stream positions across a switchover and back, in both modes.
//
// Postgres WAL-logs a sequence 32 values ahead of the value it hands out
// (SEQ_LOG_VALS), so a standby's copy of a sequence holds the logged-ahead
// value while the primary's holds the real one. Synapse reads its stream
// positions from last_value of its sequences when it starts, so on a newly
// promoted standby it starts up to 32 ahead and gives clients tokens that
// far ahead, without writing anything. If nothing on that node takes a
// value from the sequence, no WAL record carries the higher value back to
// the old leader, which after a clean switchover still has its lower page:
// after the switch back, Synapse there starts below the tokens clients
// hold. A client then gets "from the future" answers and misses every
// to-device message (room keys) with a position between the two.

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// seqState is a sequence's last_value and is_called, as Synapse reads them.
type seqState struct {
	last   int64
	called bool
}

// toDeviceSeq is the sequence of the to-device stream.
const toDeviceSeq = "public.device_inbox_sequence"

// sequences reads every sequence of n's Synapse database.
func (n *node) sequences() map[string]seqState {
	t := n.e.t
	t.Helper()
	names, err := n.sqlCLI(`SELECT format('%I.%I', ns.nspname, c.relname) FROM pg_class c ` +
		`JOIN pg_namespace ns ON ns.oid = c.relnamespace WHERE c.relkind = 'S' ` +
		`AND ns.nspname NOT IN ('pg_catalog', 'information_schema') ORDER BY 1`)
	if err != nil {
		t.Fatalf("%s: list the sequences: %v", n, err)
	}
	var parts []string
	for _, name := range strings.Fields(names) {
		parts = append(parts, fmt.Sprintf("SELECT '%s', last_value, is_called FROM %s", name, name))
	}
	if len(parts) == 0 {
		t.Fatalf("%s: the Synapse database has no sequences", n)
	}
	out, err := n.sqlCLI(strings.Join(parts, " UNION ALL "))
	if err != nil {
		t.Fatalf("%s: read the sequences: %v", n, err)
	}
	seqs := map[string]seqState{}
	for _, line := range strings.Split(out, "\n") {
		f := strings.Split(line, "|")
		if len(f) != 3 {
			t.Fatalf("%s: unexpected sequence row %q", n, line)
		}
		v, err := strconv.ParseInt(f[1], 10, 64)
		if err != nil {
			t.Fatalf("%s: sequence row %q: %v", n, line, err)
		}
		seqs[f[0]] = seqState{last: v, called: f[2] == "t"}
	}
	return seqs
}

// logsSince returns n's container log of svc since t, stdout and stderr.
func (n *node) logsSince(svc string, t time.Time) string {
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	r, _ := n.cli(ctx, "logs", "--since", t.Format(time.RFC3339), n.container(svc))
	return r.output()
}

// switchbackCase is the scenario both suites run: the cluster's own
// switchover, its Matrix user, and where to report.
type switchbackCase struct {
	e *env
	// user and password log in new devices.
	user, password string
	// switchover makes from's peer the serving leader and from its
	// streaming standby, and waits for both.
	switchover func(from *node)
	reportf    func(format string, args ...any)
}

// run starts with a leading and switches over to its peer and back, with
// no write on the to-device stream while the peer leads. Every sequence on
// a must then be at least where Synapse on the peer read it, a client that
// synced on the peer must get no "from the future" answer on a, and a
// to-device message sent on a after the switch back must reach it.
func (s switchbackCase) run(a *node) {
	t := s.e.t
	b := a.peer
	ctx, cancel := ctxFor(10 * time.Minute)
	defer cancel()

	login := func(n *node) *matrixClient {
		mx := newMatrixClient(n.synapseURL())
		if err := mx.login(ctx, s.user, s.password); err != nil {
			t.Fatalf("%s: %v", n, err)
		}
		return mx
	}
	recv, send := login(a), login(a)
	sendOne := func(n *node, i int) {
		send.base = n.synapseURL()
		if err := send.sendToDevice(ctx, "org.synha.e2e", recv.userID, recv.deviceID, map[string]any{"n": i}); err != nil {
			t.Fatalf("%s: %v", n, err)
		}
	}
	has := func(evs []toDeviceEvent, i int) bool {
		for _, ev := range evs {
			if ev.Type == "org.synha.e2e" && fmt.Sprint(ev.Content["n"]) == strconv.Itoa(i) {
				return true
			}
		}
		return false
	}

	// A to-device message on a: the stream's sequence is used there, and
	// its page on b is logged ahead of a's.
	sendOne(a, 1)
	recv.base = a.synapseURL()
	nA, evs, err := recv.toDeviceSync(ctx, "")
	if err != nil {
		t.Fatalf("%s: %v", a, err)
	}
	if !has(evs, 1) {
		t.Fatalf("%s: the to-device message sent there did not arrive (next_batch %s, %d messages)", a, nA, len(evs))
	}
	if nA, _, err = recv.toDeviceSync(ctx, nA); err != nil {
		t.Fatalf("%s: %v", a, err)
	}
	onA := a.sequences()

	s.switchover(a)

	// What Synapse on b gave the client, and what it read.
	recv.base = b.synapseURL()
	nB, _, err := recv.toDeviceSync(ctx, nA)
	if err != nil {
		t.Fatalf("%s: %v", b, err)
	}
	tokB, err := recv.syncToken(ctx, "")
	if err != nil {
		t.Fatalf("%s: %v", b, err)
	}
	onB := b.sequences()
	var ahead []string
	for name, v := range onB {
		if v.last > onA[name].last {
			ahead = append(ahead, fmt.Sprintf("%s %d->%d", strings.TrimPrefix(name, "public."), onA[name].last, v.last))
		}
	}
	sort.Strings(ahead)
	s.reportf("StreamPositionsAfterSwitchback: to-device position on %s %d (next_batch %s), Synapse on %s gave next_batch %s "+
		"(sequence %d) and /sync token %s; %d of %d sequences read higher on %s than on %s: %s",
		a, onA[toDeviceSeq].last, nA, b, nB, onB[toDeviceSeq].last, tokB, len(ahead), len(onB), b, a, strings.Join(ahead, ", "))

	// Back to a, with nothing written on the to-device stream on b.
	t1 := time.Now()
	s.switchover(b)

	onA2 := a.sequences()
	var below []string
	for name, v := range onB {
		if w, ok := onA2[name]; !ok || w.last < v.last {
			below = append(below, fmt.Sprintf("%s %d < %d", strings.TrimPrefix(name, "public."), w.last, v.last))
		}
	}
	sort.Strings(below)
	if len(below) > 0 {
		t.Errorf("after the switch back, %d sequences on %s are below where Synapse on %s read them: %s",
			len(below), a, b, strings.Join(below, ", "))
	}

	// The client that synced on b syncs on a.
	recv.base = a.synapseURL()
	if _, err := recv.syncToken(ctx, tokB); err != nil {
		t.Errorf("%s: %v", a, err)
	}
	if _, _, err := recv.toDeviceSync(ctx, nB); err != nil {
		t.Errorf("%s: %v", a, err)
	}
	// A message sent now must reach the client that holds b's token.
	sendOne(a, 2)
	var got bool
	var nA2 string
	for deadline := time.Now().Add(15 * time.Second); !got && time.Now().Before(deadline); time.Sleep(time.Second) {
		if nA2, evs, err = recv.toDeviceSync(ctx, nB); err != nil {
			t.Errorf("%s: %v", a, err)
			break
		}
		got = has(evs, 2)
	}
	if !got {
		t.Errorf("%s: a to-device message sent after the switch back did not reach the client that synced on %s "+
			"(since %s, next_batch %s)", a, b, nB, nA2)
	}
	var future []string
	for _, l := range strings.Split(a.logsSince(svcSynapse, t1), "\n") {
		if strings.Contains(l, "from the future") {
			future = append(future, strings.TrimSpace(l))
		}
	}
	if len(future) > 0 {
		t.Errorf("Synapse on %s logged %d \"from the future\" lines for the client that synced on %s:\n%s",
			a, len(future), b, strings.Join(future, "\n"))
	}
	s.reportf("StreamPositionsAfterSwitchback: after the switch back, the to-device sequence on %s is %d (Synapse on %s read %d); "+
		"%d sequences below, %d \"from the future\" lines, the new message arrived: %v",
		a, onA2[toDeviceSeq].last, b, onB[toDeviceSeq].last, len(below), len(future), got)
}
