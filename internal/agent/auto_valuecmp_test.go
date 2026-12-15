package agent

// The value compare of the leader record's writes (D34): a claim or a release
// on a revision above 0 compares the record's exact value there as well as
// its revision, so that a write decided on one record never lands on another
// that a restore of the store put at the same revision.

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/serve"
)

// releaseHeld gives a's record up (Patroni restarting) and ticks a until its
// release is sent and held: its answer lost, not landed yet.
func releaseHeld(t *testing.T, aw *autoWorld, a *node) heldTxn {
	t.Helper()
	aw.pat("a").set(func(p *fakePatroni) { p.state = "restarting" })
	aw.etcd.fault("a", "unknown-held")
	for i := 0; i < 10 && len(aw.etcd.heldWrites()) == 0; i++ {
		aw.clock.advance(time.Second)
		_ = autoTick(t, a)
	}
	held := aw.etcd.heldWrites()
	if len(held) != 1 || !strings.Contains(string(held[0].value), `"released":true`) {
		t.Fatalf("setup: a's release is not held (%d held writes):\n%s", len(held), strings.Join(aw.eventsCopy(), "\n"))
	}
	if a.synapseRunning() {
		t.Fatal("setup: a's Synapse should be stopped before its release")
	}
	return held[0]
}

// The sweep's K0G1 S3 (crash+store-restore): a claims on revision R; its
// release is decided and sent, and its answer is lost; the store is restored
// to a backup from before the claim, reusing revisions; b's claim lands on R;
// then a's release arrives. On the revision alone it would mark b's live
// record released, so that a third claim need not wait for b's lease. With
// the value compare it is refused, and b's record stays.
func TestAutoStaleReleaseAfterARestoreIsRefused(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	backup := aw.etcd.snapshot()
	serving(t, aw, a)
	r := recRev(aw)
	if r != backup.rev+1 {
		t.Fatalf("setup: a's claim is at revision %d, not the first after the backup (%d)", r, backup.rev+1)
	}
	mine := aw.etcd.recordNonce()

	stray := releaseHeld(t, aw, a)
	var sawRev, sawVal bool
	for _, c := range stray.compares {
		if c.Key != leaderKey("synha") {
			continue
		}
		if c.ModRevision != nil && *c.ModRevision == r {
			sawRev = true
		}
		if c.Value != nil {
			var got leaderRecord
			if err := json.Unmarshal(c.Value, &got); err != nil || got != mine {
				t.Fatalf("the release compares the value %s, not a's record %+v unreleased", c.Value, mine)
			}
			sawVal = true
		}
	}
	if !sawRev || !sawVal {
		t.Fatalf("the release compares %+v: want revision %d and a's record", stray.compares, r)
	}

	// The restore, and b's claim on the revision it reuses.
	aw.etcd.restoreSnapshot(backup)
	aw.makeLeader("b")
	aw.pat("a").set(func(p *fakePatroni) { p.holds, p.role = false, "replica" })
	for i := 0; i < 5 && aw.etcd.recordNonce().Node != "b"; i++ {
		_ = autoTick(t, b)
		aw.clock.advance(time.Second)
	}
	theirs := aw.etcd.recordNonce()
	if theirs.Node != "b" || recRev(aw) != r {
		t.Fatalf("setup: b's claim is %+v at revision %d, want b's at %d:\n%s", theirs, recRev(aw), r, strings.Join(aw.eventsCopy(), "\n"))
	}
	// The hole: on the revision alone the release would land.
	aw.etcd.mu.Lock()
	onRevisionAlone := aw.etcd.kv[leaderKey("synha")].mod == r
	aw.etcd.mu.Unlock()
	if !onRevisionAlone {
		t.Fatal("setup: the stray release's revision compare does not hold; the test does not reach the hole")
	}

	if aw.etcd.landHeld("a") {
		t.Fatalf("a's stray release landed over b's record: %+v", aw.etcd.recordNonce())
	}
	if got := aw.etcd.recordNonce(); got != theirs || recRev(aw) != r {
		t.Fatalf("b's record changed to %+v at revision %d, want %+v at %d", got, recRev(aw), theirs, r)
	}
}

// A claim decided on a read whose value the agent did not keep is not sent:
// the mirror of the machine's read disagrees with the machine, a bug, logged
// as one. The machine reads again, and the next claim goes out.
func TestAutoClaimWithoutTheReadValueIsNotSent(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{})
	seedRecord(aw, leaderRecord{Node: "b", Epoch: 3, Released: true})
	mustAutoTick(t, a) // a replica: the machine starts and reads, nothing is claimed
	aw.makeLeader("a")
	aw.clock.advance(time.Second)

	ag := a.agent()
	ag.serveStep(ctx, ag.patroniEvent(ag.askPatroni(ctx, ag.am.patroni)))
	sv := ag.readStore(ctx, ag.am.etcd)
	if !sv.ok() || !sv.recFound {
		t.Fatalf("setup: the read failed or found no record: %+v", sv)
	}
	tried := aw.etcd.triedWrites()
	// The read stepped without its value: the claim it leads to is not sent.
	acts := ag.serveApply(ag.readEvent(sv))
	var claims int
	for _, act := range acts {
		if c, ok := act.(serve.Claim); ok && c.Rev == sv.recRev {
			claims++
		}
	}
	if claims != 1 {
		t.Fatalf("setup: the read did not lead to a claim on revision %d: %#v", sv.recRev, acts)
	}
	ag.serveRun(ctx, acts)
	if n := aw.etcd.triedWrites(); n != tried {
		t.Fatalf("%d writes were sent for a claim whose compare value was not kept", n-tried)
	}
	if logs := a.logs.String(); !strings.Contains(logs, "BUG: the leader record's write was not sent") ||
		!strings.Contains(logs, "was not kept") {
		t.Fatalf("no loud log line for the claim not sent:\n%s", logs)
	}
	if got := aw.etcd.recordNonce(); got.Node != "b" {
		t.Fatalf("the record changed: %+v", got)
	}
	// The next read keeps its value, and the claim goes out.
	servingWithin(t, aw, a, 5)
	if got := aw.etcd.recordNonce(); got.Node != "a" {
		t.Fatalf("a serves, but the record is %+v", got)
	}
}

// The compare is on the exact bytes, not on what they mean: a value that
// decodes to the same record but is written differently refuses a write
// decided before it appeared at the same revision. That is intended. Nothing
// writes the record but the agents, which encode it one way, so at an
// unchanged revision different bytes can only come from a restore or a
// hand-made value, and refusing costs only a read: the machine reads again
// and decides again (here the release is refused, the record counts as
// changed, and it is not served under any more). A value the agent read
// before it decided is what it compares, however it is written: then the
// release lands.
func TestAutoValueCompareIsOnTheExactBytes(t *testing.T) {
	for _, readFirst := range []bool{true, false} {
		name := "changed after the decision: refused"
		if readFirst {
			name = "read before the decision: compared as read"
		}
		t.Run(name, func(t *testing.T) {
			aw := newAutoWorld(t)
			a := aw.addData("a", autoOpts{leader: true})
			serving(t, aw, a)
			aw.clock.advance(time.Second)
			mustAutoTick(t, a)
			mine, r := aw.etcd.recordNonce(), recRev(aw)

			// The same record, keys in another order, at the same revision.
			other := []byte(`{"nonce":"` + mine.Nonce + `","epoch":` + jsonNum(mine.Epoch) + `,"node":"a"}`)
			var check leaderRecord
			if err := json.Unmarshal(other, &check); err != nil || check != mine {
				t.Fatalf("setup: %s does not decode to %+v", other, mine)
			}
			rewrite := func() {
				aw.etcd.mu.Lock()
				defer aw.etcd.mu.Unlock()
				if kv := aw.etcd.kv[leaderKey("synha")]; kv.mod == r && !bytes.Equal(kv.val, other) {
					aw.etcd.kv[leaderKey("synha")] = fakeKV{val: other, mod: r}
				}
			}
			if readFirst {
				rewrite()
			} else {
				// After a decided its release, before it reaches the store.
				aw.etcd.beforePut = func(node string) {
					if node == "a" {
						rewrite()
					}
				}
			}

			aw.pat("a").set(func(p *fakePatroni) { p.state = "restarting" })
			for i := 0; i < 5; i++ {
				aw.clock.advance(time.Second)
				_ = autoTick(t, a)
			}
			aw.etcd.beforePut = nil
			if a.synapseRunning() {
				t.Fatal("a's Synapse still runs")
			}
			aw.etcd.mu.Lock()
			kv := aw.etcd.kv[leaderKey("synha")]
			aw.etcd.mu.Unlock()
			if readFirst {
				if got := aw.etcd.recordNonce(); !got.Released || got.Nonce != mine.Nonce {
					t.Fatalf("the release did not land over the value a read: %s at revision %d", kv.val, kv.mod)
				}
				return
			}
			if !bytes.Equal(kv.val, other) || kv.mod != r {
				t.Fatalf("the release landed: %s at revision %d", kv.val, kv.mod)
			}
			if !strings.Contains(a.logs.String(), "the leader record's release of epoch was refused") {
				t.Fatalf("no refusal logged:\n%s", a.logs.String())
			}
		})
	}
}

func jsonNum(n uint64) string {
	b, _ := json.Marshal(n)
	return string(b)
}
