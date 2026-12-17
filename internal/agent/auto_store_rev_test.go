package agent

import (
	"encoding/json"
	"maps"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
)

// Tests of D34: a store whose leader record went back to a lower revision
// than one this node read is held as lost.

// storeSnapshot is the fake store's keys and revision, as a backup holds
// them.
type storeSnapshot struct {
	rev int64
	kv  map[string]fakeKV
}

func (e *fakeEtcd) snapshot() storeSnapshot {
	e.mu.Lock()
	defer e.mu.Unlock()
	return storeSnapshot{rev: e.rev, kv: maps.Clone(e.kv)}
}

// restoreSnapshot restores a backup into the same cluster, as
// `etcdutl snapshot restore` without --bump-revision does: the keys and the
// revision go back, and the next write reuses the revisions after it.
func (e *fakeEtcd) restoreSnapshot(s storeSnapshot) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.rev, e.kv = s.rev, maps.Clone(s.kv)
}

// a's switchover released its record, which b read; then the store is
// restored to a backup from before the release. The epoch did not go back
// (the D24 check cannot see it), the revision did: b holds the store as
// lost, also after an agent restart, until an operator acknowledges it.
func TestAutoStoreRevisionWentBackIsHeldAsLost(t *testing.T) {
	for _, restart := range []bool{false, true} {
		name := "same process"
		if restart {
			name = "after an agent restart"
		}
		t.Run(name, func(t *testing.T) {
			aw := newAutoWorld(t)
			a := aw.addData("a", autoOpts{leader: true})
			b := aw.addData("b", autoOpts{})
			serving(t, aw, a)
			mustAutoTick(t, b)
			backup := aw.etcd.snapshot()
			rec := aw.etcd.recordNonce()
			rec.Released = true
			seedRecord(aw, rec) // a's release, at a higher revision
			aw.clock.advance(time.Second)
			mustAutoTick(t, b)
			if got := b.agent().storeLostWhy(); got != "" {
				t.Fatalf("held as lost before the restore: %s", got)
			}
			if restart {
				aw.restartAuto(b)
			}
			mark := aw.mark()
			aw.etcd.restoreSnapshot(backup)
			aw.ticks(t, b, 2, time.Second)
			lostAndHeld(t, aw, b, mark)
			if why := b.agent().storeLostWhy(); !strings.Contains(why, "revision") {
				t.Fatalf("lost for another reason: %s", why)
			}
			// The acknowledgement starts again from the store as it is.
			res := acceptStore(t, aw, b, 1)
			if res.WasLost == "" || b.agent().storeLostWhy() != "" {
				t.Fatalf("acknowledgement %+v, still lost: %q", res, b.agent().storeLostWhy())
			}
			aw.ticks(t, b, 2, time.Second)
			if why := b.agent().storeLostWhy(); why != "" {
				t.Fatalf("held as lost again after the acknowledgement: %s", why)
			}
		})
	}
}

// The revisions the node read are kept in its state file.
func TestAutoStoreSeenRevisionPersisted(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	want := aw.etcd.snapshot().kv[leaderKey("synha")].mod
	stateOnDisk(t, a)
	data, err := os.ReadFile(a.agent().am.path)
	if err != nil {
		t.Fatal(err)
	}
	var d autoStateDisk
	if err := json.Unmarshal(data, &d); err != nil {
		t.Fatal(err)
	}
	if d.SeenRev != want || want == 0 {
		t.Fatalf("state file seen_revision %d, want %d", d.SeenRev, want)
	}
}

// Only a read begun after the read that showed the higher revision ended
// counts: one that overlapped it may show the store from before it.
func TestAutoStoreRevisionOnlyFromAReadBegunAfter(t *testing.T) {
	aw := newAutoWorld(t)
	b := aw.addData("b", autoOpts{})
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	ag := b.agent()
	hdr := etcdgw.Header{ClusterID: 7001}
	rec := leaderRecord{Node: "a", Epoch: 1}
	view := func(at time.Time, rev int64) storeView {
		return storeView{at: at, recFound: true, recRev: rev, rec: rec}
	}
	first := aw.clock.now()
	aw.clock.advance(100 * time.Millisecond)
	sv := view(first, 7)
	ag.storeIdentity(&sv, hdr) // shows revision 7; ends now
	ended := aw.clock.now()
	aw.clock.advance(100 * time.Millisecond)
	overlapped := view(first.Add(50*time.Millisecond), 5) // begun before that read ended
	ag.storeIdentity(&overlapped, hdr)
	if overlapped.err != nil || ag.storeLostWhy() != "" {
		t.Fatalf("an overlapping read made the store lost: %v %q", overlapped.err, ag.storeLostWhy())
	}
	same := view(ended.Add(time.Millisecond), 7)
	ag.storeIdentity(&same, hdr)
	if same.err != nil || ag.storeLostWhy() != "" {
		t.Fatalf("the same revision made the store lost: %v %q", same.err, ag.storeLostWhy())
	}
	later := view(ended.Add(time.Millisecond), 6)
	ag.storeIdentity(&later, hdr)
	if later.err == nil || !strings.Contains(ag.storeLostWhy(), "revision 6") {
		t.Fatalf("a read begun after showed revision 6 < 7: err %v, lost %q", later.err, ag.storeLostWhy())
	}
}
