//go:build e2e

package e2e

import (
	"strings"
	"testing"
	"time"
)

// parsePeerStreamLine on lines of `logs -t` of an etcd 3.5 member (run
// d43-auto5): the stream lines name the peer as remote-peer-id, the status
// lines as peer-id; other lines and other peers' names are skipped or left
// unknown. Runs without containers.
func TestPeerStreamLines(t *testing.T) {
	a, b := &node{id: "node-a"}, &node{id: "node-b"}
	ids := map[string]*node{"3f2a17bf2dda5782": b}
	for _, c := range []struct {
		line string
		ok   bool
		want string
		at   string
	}{
		{`2026-12-19T17:07:33.539567247-05:00 {"level":"warn","ts":"2026-12-19T22:07:33.539417Z","caller":"rafthttp/stream.go:421","msg":"lost TCP streaming connection with remote peer","stream-reader-type":"stream MsgApp v2","local-member-id":"eae47130d70c1056","remote-peer-id":"3f2a17bf2dda5782","error":"unexpected EOF"}`,
			true, "node-a->node-b lost (reader MsgApp v2): unexpected EOF", "2026-12-19T22:07:33.539567247Z"},
		{`2026-12-19T17:02:10.356443073-05:00 {"level":"info","ts":"2026-12-19T22:02:10.356423Z","caller":"rafthttp/stream.go:412","msg":"established TCP streaming connection with remote peer","stream-reader-type":"stream Message","local-member-id":"eae47130d70c1056","remote-peer-id":"3f2a17bf2dda5782"}`,
			true, "node-a->node-b established (reader Message)", "2026-12-19T22:02:10.356443073Z"},
		{`2026-12-19T17:08:25.535762782-05:00 {"level":"warn","ts":"2026-12-19T22:08:25.535750Z","caller":"rafthttp/stream.go:265","msg":"closed TCP streaming connection with remote peer","stream-writer-type":"stream MsgApp v2","local-member-id":"eae47130d70c1056","remote-peer-id":"3f2a17bf2dda5782"}`,
			true, "node-a->node-b closed (writer MsgApp v2)", "2026-12-19T22:08:25.535762782Z"},
		{`2026-12-19T17:07:33.539591032-05:00 {"level":"warn","ts":"2026-12-19T22:07:33.539565Z","caller":"rafthttp/peer_status.go:66","msg":"peer became inactive (message send to peer failed)","peer-id":"3f2a17bf2dda5782","error":"failed to read 3f2a17bf2dda5782 on stream MsgApp v2 (unexpected EOF)"}`,
			true, "node-a->node-b inactive: failed to read 3f2a17bf2dda5782 on stream MsgApp v2 (unexpected EOF)", "2026-12-19T22:07:33.539591032Z"},
		{`2026-12-19T17:02:10.356430403-05:00 {"level":"info","ts":"2026-12-19T22:02:10.356206Z","caller":"rafthttp/peer_status.go:53","msg":"peer became active","peer-id":"0123456789abcdef"}`,
			true, "node-a->? active", "2026-12-19T22:02:10.356430403Z"},
		// Not a peer-connection line, and lines that do not parse.
		{`2026-12-19T17:16:44.654043000-05:00 {"level":"warn","ts":"2026-12-19T22:15:44.654043Z","caller":"rafthttp/probing_status.go:68","msg":"prober detected unhealthy status","round-tripper-name":"ROUND_TRIPPER_RAFT_MESSAGE","remote-peer-id":"3f2a17bf2dda5782"}`, false, "", ""},
		{`not-a-time {"msg":"peer became active","peer-id":"3f2a17bf2dda5782"}`, false, "", ""},
		{`2026-12-19T17:02:10.356430403-05:00 peer became active, not JSON`, false, "", ""},
		{``, false, "", ""},
	} {
		e, ok := parsePeerStreamLine(c.line, a, ids)
		if ok != c.ok {
			t.Errorf("%.80s: ok %v, want %v", c.line, ok, c.ok)
			continue
		}
		if !ok {
			continue
		}
		if s := e.String(); s != c.want {
			t.Errorf("got %q, want %q", s, c.want)
		}
		if at, _ := time.Parse(time.RFC3339Nano, c.at); !e.at.Equal(at) {
			t.Errorf("%s: at %v, want %v", c.want, e.at.UTC(), at)
		}
	}
}

// judgeRejoin on the peer-connection lines of LeaderIsolated: the old
// behaviour (d43-auto5: nothing torn down during a 57 s cut, the member
// heard its leader 48.1 s after the heal) fails both checks; a stream lost
// between the two members within peerLostBound of the cut and a member that
// hears its leader within peerRejoinBound pass (v3.5.37: the readers' 5 s
// deadline); a stream lost between other members, or later than the bound,
// does not count. Runs without containers.
func TestJudgeRejoin(t *testing.T) {
	a, b, w := &node{id: "node-a"}, &node{id: "node-b"}, &node{id: "node-w"}
	cut := time.Date(2026, 12, 19, 22, 15, 41, 0, time.UTC)
	healed := cut.Add(57400 * time.Millisecond)
	ev := func(from *node, secs float64, to *node, what, stream, err string) peerStreamEvent {
		return peerStreamEvent{at: cut.Add(time.Duration(secs * float64(time.Second))), node: from, remote: to, what: what, stream: stream, err: err}
	}
	timeout := "read tcp 10.89.0.3:41356->10.89.0.5:2380: i/o timeout"
	for _, c := range []struct {
		name     string
		leader   *node
		evs      []peerStreamEvent
		heard    time.Duration // after the heal; -1: not heard
		problems int
	}{
		{"old: d43-auto5", w, nil, 48100 * time.Millisecond, 2},
		{"old, a retransmission just after the heal", w, nil, 2 * time.Second, 1},
		{"torn down, heard late", w, []peerStreamEvent{ev(a, 5.9, w, "lost", "reader Message", timeout)}, 30 * time.Second, 1},
		{"v3.5.37", w, []peerStreamEvent{
			ev(w, -3, a, "lost", "reader Message", "before the cut"), // not counted
			ev(a, 5.9, w, "lost", "reader Message", timeout),
			ev(a, 5.9, w, "inactive", "", "failed to read "+timeout),
			ev(w, 6.4, a, "lost", "reader MsgApp v2", timeout),
			ev(w, 58.2, a, "active", "", ""),
			ev(a, 58.0, w, "established", "reader Message", ""),
		}, 900 * time.Millisecond, 0},
		{"the leader's reader only", w, []peerStreamEvent{ev(w, 6.1, a, "lost", "reader MsgApp v2", timeout)}, time.Second, 0},
		{"torn down late (the kernel, not the deadline)", w, []peerStreamEvent{ev(w, 13.4, a, "lost", "writer Message", "connection timed out")}, time.Second, 1},
		{"only another pair torn down", w, []peerStreamEvent{ev(b, 6.0, a, "lost", "reader Message", timeout)}, time.Second, 1},
		{"unknown peer", w, []peerStreamEvent{ev(w, 6.0, nil, "lost", "reader Message", timeout)}, time.Second, 1},
		{"not heard", w, []peerStreamEvent{ev(a, 5.9, w, "lost", "reader Message", timeout)}, -1, 1},
		{"no leader known", nil, []peerStreamEvent{ev(a, 5.9, w, "lost", "reader Message", timeout)}, time.Second, 1},
	} {
		heard := healed.Add(c.heard)
		if c.heard < 0 {
			heard = time.Time{}
		}
		r := judgeRejoin(c.evs, a, c.leader, cut, healed, heard)
		if p := r.problems(); len(p) != c.problems {
			t.Errorf("%s: %d problems %q, want %d; %s", c.name, len(p), p, c.problems, r)
		}
		if c.name == "v3.5.37" {
			if !r.established || len(r.during) != 3 || len(r.after) != 2 || !r.firstLost.Equal(cut.Add(5900*time.Millisecond)) {
				t.Errorf("v3.5.37: established %v, %d during, %d after, first lost %v: %s", r.established, len(r.during), len(r.after), r.firstLost, r)
			}
			if s := r.String(); !strings.Contains(s, "heard its leader 900ms after the heal") || !strings.Contains(s, "lost 5.9s after the cut") {
				t.Errorf("v3.5.37: report %q", s)
			}
		}
	}
}
