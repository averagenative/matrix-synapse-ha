package agent

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
)

type knownTL struct {
	n   int64
	err error
}

func (k knownTL) KnownTimeline(context.Context) (int64, error) { return k.n, k.err }

// tlStore is a one-key store: Get and PutIfRevision with revisions.
type tlStore struct {
	val     []byte
	rev     int64
	getErr  error
	putErr  error
	between func(*tlStore) // runs between the read and the write
	puts    int
}

func (s *tlStore) Get(_ context.Context, _ string) ([]byte, int64, bool, error) {
	if s.getErr != nil {
		return nil, 0, false, s.getErr
	}
	return s.val, s.rev, s.rev > 0, nil
}

func (s *tlStore) PutIfRevision(_ context.Context, _ string, v []byte, rev int64) (bool, error) {
	if s.between != nil {
		s.between(s)
		s.between = nil
	}
	s.puts++
	if s.putErr != nil {
		return false, s.putErr
	}
	if rev != s.rev {
		return false, nil
	}
	s.val, s.rev = v, s.rev+1
	return true, nil
}

func TestRaiseTimeline(t *testing.T) {
	now := time.Unix(1797000000, 0)
	rec := func(n int64, node string) []byte {
		b, _ := json.Marshal(auto.TimelineRecord{Timeline: n, Node: node})
		return b
	}
	for _, c := range []struct {
		name   string
		known  knownTL
		store  *tlStore
		raised int64
		final  int64
		err    bool
	}{
		{"missing key", knownTL{n: 3}, &tlStore{}, 3, 3, false},
		{"lower", knownTL{n: 3}, &tlStore{val: rec(2, "a"), rev: 5}, 3, 3, false},
		{"equal", knownTL{n: 3}, &tlStore{val: rec(3, "a"), rev: 5}, 0, 3, false},
		{"higher", knownTL{n: 3}, &tlStore{val: rec(7, "a"), rev: 5}, 0, 7, false},
		{"unreadable value", knownTL{n: 3}, &tlStore{val: []byte("x"), rev: 5}, 3, 3, false},
		{"Postgres not readable", knownTL{err: errors.New("no session")}, &tlStore{val: rec(2, "a"), rev: 5}, 0, 2, true},
		{"etcd not readable", knownTL{n: 3}, &tlStore{getErr: errors.New("no quorum")}, 0, 0, true},
		{"write fails", knownTL{n: 3}, &tlStore{val: rec(2, "a"), rev: 5, putErr: errors.New("unknown outcome")}, 0, 2, true},
		// A promotion reserves 4 between the read and the write: the raise
		// to 3 must not overwrite it.
		{"promotion meanwhile", knownTL{n: 3}, &tlStore{val: rec(2, "a"), rev: 5, between: func(s *tlStore) {
			s.val, s.rev = rec(4, "b"), 6
		}}, 0, 4, false},
		{"key created meanwhile", knownTL{n: 3}, &tlStore{between: func(s *tlStore) {
			s.val, s.rev = rec(4, "b"), 1
		}}, 0, 4, false},
	} {
		raised, _, err := raiseTimeline(ctx, c.known, c.store, "/synha/synha/timeline", "node-b", now)
		if (err != nil) != c.err || raised != c.raised {
			t.Errorf("%s: raised %d, err %v", c.name, raised, err)
			continue
		}
		var final int64
		if c.store.rev > 0 {
			r, err := auto.ParseTimelineRecord(c.store.val)
			if err != nil {
				t.Errorf("%s: final value %q: %v", c.name, c.store.val, err)
				continue
			}
			final = r.Timeline
			if raised > 0 && (r.SeededBy != "node-b" || r.Node != "") {
				t.Errorf("%s: written record %+v", c.name, r)
			}
		}
		if final != c.final {
			t.Errorf("%s: final %d, want %d", c.name, final, c.final)
		}
	}
}

func TestTimelineFacts(t *testing.T) {
	var cfg config.Config
	autoConfig(&cfg, config.ModeAuto)
	cfg.NodeID = "a"
	rec := func(r NodeRecord) etcdgw.KV {
		b, _ := json.Marshal(r)
		return etcdgw.KV{Value: b}
	}
	keys := timelineKeys(cfg, false)
	if len(keys) != 2 || keys[0] != "/synha/synha/timeline" || keys[1] != NodeRecordPrefix("synha")+"b" {
		t.Fatalf("timelineKeys = %v", keys)
	}
	if all := TimelineCheckKeys(cfg); len(all) != 3 {
		t.Fatalf("TimelineCheckKeys = %v", all)
	}
	kvs := map[string]etcdgw.KV{
		"/synha/synha/timeline":         {Value: []byte(`{"timeline":2,"node":"a"}`)},
		NodeRecordPrefix("synha") + "a": rec(NodeRecord{Node: "a", TimelineHook: auto.TimelineHookMissing}),
		NodeRecordPrefix("synha") + "b": rec(NodeRecord{Node: "b", TimelineHook: auto.TimelineHookOn}),
		NodeRecordPrefix("synha") + "w": rec(NodeRecord{Node: "w"}),
	}
	// The leader is not the last member: its timeline is its own, not the last one read.
	cl := patroni.Cluster{Leader: "b", Members: []patroni.Member{{Name: "b", Timeline: 2}, {Name: "a", Timeline: 1}}}

	// Status: this node's own container, the peer's record, no witness.
	f := timelineFacts(cfg, kvs, nil, cl, nil, auto.TimelineHookOn, true)
	if !f.Found || string(f.Record) != `{"timeline":2,"node":"a"}` || f.Leader != "b" || f.LeaderTL != 2 ||
		len(f.Hooks) != 2 || f.Hooks["a"] != auto.TimelineHookOn || f.Hooks["b"] != auto.TimelineHookOn {
		t.Fatalf("status facts = %+v", f)
	}
	ts := timelineStatus(f)
	if ts.Level != auto.TimelineWarn || ts.Reserved != 2 || ts.ReservedBy != "a" || ts.LeaderTimeline != 2 ||
		!strings.Contains(ts.Message, "the leader b runs on timeline 2, which a's promotion reserved") {
		t.Fatalf("status = %+v", ts)
	}

	// auto check: every node from its record.
	if f := timelineFacts(cfg, kvs, nil, cl, nil, "", false); f.Hooks["a"] != auto.TimelineHookMissing || f.Hooks["b"] != auto.TimelineHookOn {
		t.Fatalf("check facts = %+v", f)
	}
	// No leader in Patroni's view, or the view failed: no leader timeline.
	if f := timelineFacts(cfg, kvs, nil, patroni.Cluster{Members: cl.Members}, nil, "", false); f.Leader != "" || f.LeaderTL != 0 {
		t.Fatalf("no leader: %+v", f)
	}
	if f := timelineFacts(cfg, kvs, nil, cl, errors.New("refused"), "", false); f.Leader != "" || f.LeaderTL != 0 {
		t.Fatalf("no cluster view: %+v", f)
	}
	// The store not readable: nothing from it, the peer's hook not known.
	f = timelineFacts(cfg, kvs, errors.New("no quorum"), cl, nil, auto.TimelineHookOn, true)
	if f.Found || f.ReadErr == nil || f.Hooks["b"] != "" {
		t.Fatalf("store not readable: %+v", f)
	}
	// A peer without a record yet.
	delete(kvs, NodeRecordPrefix("synha")+"b")
	if f := timelineFacts(cfg, kvs, nil, cl, nil, auto.TimelineHookOn, true); f.Hooks["b"] != "" {
		t.Fatalf("no record: %+v", f)
	}
}

func TestAutoStatusTimeline(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	put := func(key string, v any) {
		b, _ := json.Marshal(v)
		aw.etcd.mu.Lock()
		aw.etcd.rev++
		aw.etcd.kv[key] = fakeKV{val: b, mod: aw.etcd.rev}
		aw.etcd.mu.Unlock()
	}
	put(auto.TimelineKey("synha"), auto.TimelineRecord{Timeline: 1, Node: "a"})
	put(NodeRecordPrefix("synha")+"a", NodeRecord{Node: "a", TimelineHook: auto.TimelineHookOn})

	r := b.agent().Status(ctx)
	ts := r.Auto.Timeline
	if ts == nil || ts.Level != auto.TimelineOK || ts.Reserved != 1 || ts.LeaderTimeline != 1 ||
		ts.Hooks["a"] != auto.TimelineHookOn || ts.Hooks["b"] != auto.TimelineHookOn {
		t.Fatalf("timeline = %+v", ts)
	}

	// The leader runs on the number b's own promotion reserved.
	put(auto.TimelineKey("synha"), auto.TimelineRecord{Timeline: 1, Node: "b"})
	r = b.agent().Status(ctx)
	if !warningSays(r.Warnings, wAutoTimeline, "the leader a runs on timeline 1, which b's promotion reserved") {
		t.Fatalf("the leader on b's number: warnings %+v", r.Warnings)
	}
	// A problem (TimelineProblem, for a known collision) makes status fail.
	as := r.Auto
	as.Timeline = &TimelineStatus{Level: auto.TimelineProblem, Message: "x"}
	if p := timelineProblem(as.Timeline); p != "x" {
		t.Fatalf("timelineProblem = %q", p)
	}

	// A rolling upgrade: a runs an image without the hook.
	put(auto.TimelineKey("synha"), auto.TimelineRecord{Timeline: 1, Node: "a"})
	put(NodeRecordPrefix("synha")+"a", NodeRecord{Node: "a", TimelineHook: auto.TimelineHookMissing})
	r = b.agent().Status(ctx)
	if !warningSays(r.Warnings, wAutoTimeline, "a runs a Patroni image without the timeline hook") {
		t.Fatalf("rolling upgrade: warnings %+v", r.Warnings)
	}
	// This node's own container is read directly, not from its record.
	put(NodeRecordPrefix("synha")+"a", NodeRecord{Node: "a", TimelineHook: auto.TimelineHookOn})
	b.fake.Add(engine.Container{Name: "synapse-postgres", Running: true, RestartPolicy: "unless-stopped",
		Env: []string{"SYNHA_TIMELINE_RESERVATION=off"}, Labels: map[string]string{auto.TimelineLabel: "1"}})
	r = b.agent().Status(ctx)
	if !warningSays(r.Warnings, wAutoTimeline, "b turns the timeline hook off") {
		t.Fatalf("hook off: warnings %+v", r.Warnings)
	}
	b.fake.Add(engine.Container{Name: "synapse-postgres", Running: true, RestartPolicy: "unless-stopped",
		Labels: map[string]string{auto.TimelineLabel: "1"}})
	r = b.agent().Status(ctx)
	if warningSays(r.Warnings, wAutoTimeline, "") || r.Auto.Timeline.Level != auto.TimelineOK {
		t.Fatalf("after the upgrade: warnings %+v, timeline %+v", r.Warnings, r.Auto.Timeline)
	}
}

func warningSays(list []Warning, key, s string) bool {
	for _, w := range list {
		if w.Key == key && strings.Contains(w.Message, s) {
			return true
		}
	}
	return false
}
