//go:build integration

package postgres

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"
)

// seqOf reads a sequence's last_value and is_called (a standby answers).
func (p *pair) seqOf(n *node, db, name string) (int64, bool) {
	p.t.Helper()
	out, err := n.mgr.queryDB(p.ctx, db, "SELECT last_value, is_called FROM "+quoteIdent(name))
	if err != nil {
		p.t.Fatalf("%s: read %s.%s: %v", n.name, db, name, err)
	}
	f := strings.Split(out, fieldSep)
	v, err := strconv.ParseInt(f[0], 10, 64)
	if err != nil || len(f) != 2 {
		p.t.Fatalf("%s: read %s.%s: %q", n.name, db, name, out)
	}
	return v, f[1] == "t"
}

func (p *pair) sqlIn(n *node, db, sql string) string {
	p.t.Helper()
	out, err := n.mgr.queryDB(p.ctx, db, sql)
	if err != nil {
		p.t.Fatalf("%s: %s: %v", n.name, sql, err)
	}
	return out
}

// TestIntegrationSequencesAfterSwitchover shows, on the server version
// under test, that a standby's copy of a sequence is logged ahead of the
// primary's, that after a clean switchover the old primary keeps its lower
// page unless the new primary writes the value to the WAL, that
// LogSequences does so for the Synapse database, and that it does not wait
// for a synchronous standby that is gone.
func TestIntegrationSequencesAfterSwitchover(t *testing.T) {
	p := newPair(t)
	p.prepare()
	p.join()
	a, b := p.a, p.b

	ver, _ := strconv.Atoi(p.sqlIn(a, "postgres", "SHOW server_version_num"))
	t.Logf("server version %d", ver)
	// In the Synapse database: s hands out three values, fresh none. The
	// control, in another database, is not written by LogSequences.
	p.sql(a, "CREATE SEQUENCE s")
	p.sql(a, "CREATE SEQUENCE fresh")
	p.sql(a, "SELECT nextval('s'), nextval('s'), nextval('s')")
	p.sqlIn(a, "postgres", "CREATE SEQUENCE ctl")
	p.sqlIn(a, "postgres", "SELECT nextval('ctl'), nextval('ctl'), nextval('ctl')")
	if ver >= 150000 {
		p.sql(a, "CREATE UNLOGGED SEQUENCE u")
		p.sql(a, "SELECT nextval('u')")
	}
	p.insert(a, "r1")
	p.waitRows(b, "r1")

	onA, _ := p.seqOf(a, testDBName, "s")
	onB, _ := p.seqOf(b, testDBName, "s")
	ctlA, _ := p.seqOf(a, "postgres", "ctl")
	ctlB, _ := p.seqOf(b, "postgres", "ctl")
	t.Logf("before the switchover: s is %d on the primary, %d on the standby; ctl %d and %d", onA, onB, ctlA, ctlB)
	if onA != 3 || onB <= onA || ctlB <= ctlA {
		t.Fatalf("the standby's copy is not logged ahead: s %d on the primary, %d on the standby; ctl %d, %d", onA, onB, ctlA, ctlB)
	}

	// A planned switchover, as TestIntegrationPlannedSwitchover makes it.
	if err := a.mgr.Stop(p.ctx); err != nil {
		t.Fatal(err)
	}
	cd, err := a.mgr.ControlData(p.ctx)
	if err != nil || !cd.CleanShutdown() {
		t.Fatalf("old primary: %+v, %v", cd, err)
	}
	if err := b.mgr.WaitReplayed(p.ctx, cd.Checkpoint); err != nil {
		t.Fatal(err)
	}
	if err := b.mgr.Promote(p.ctx); err != nil {
		t.Fatal(err)
	}
	if err := b.mgr.EnsureSlot(p.ctx, a.slot); err != nil {
		t.Fatal(err)
	}

	// The step on the new primary, before its Synapse would start.
	logged, total, err := b.mgr.LogSequences(p.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if logged != 1 || total != 2 {
		t.Errorf("LogSequences = %d of %d, want 1 (s) of 2 (s, fresh; not the unlogged one)", logged, total)
	}
	if v, called := p.seqOf(b, testDBName, "s"); v != onB || !called {
		t.Errorf("LogSequences changed s on the new primary: %d %v, want %d true", v, called, onB)
	}

	if err := a.mgr.Follow(p.ctx, b.primary(), a.slot); err != nil {
		t.Fatalf("Follow: %v", err)
	}
	p.mustStream(a)
	p.insert(b, "r2")
	p.waitRows(a, "r1,r2")

	// The old primary now has the value Synapse on b read; the control,
	// which nothing wrote, still has its own lower page.
	if v, _ := p.seqOf(a, testDBName, "s"); v != onB {
		t.Errorf("after the switchover, s on the old primary is %d, want %d (the new primary's)", v, onB)
	}
	if v, _ := p.seqOf(a, "postgres", "ctl"); v != ctlA {
		t.Errorf("the control on the old primary is %d, want its own %d (a page nothing wrote)", v, ctlA)
	} else {
		t.Logf("after the switchover: s %d on both; the control is %d on the old primary, %d on the new one", onB, v, ctlB)
	}
	if v, called := p.seqOf(a, testDBName, "fresh"); v != 1 || called {
		t.Errorf("fresh on the old primary: %d %v, want 1 false", v, called)
	}

	// A session to the Synapse database that went stale when Postgres
	// restarted: the step runs again on a fresh one.
	if _, err := b.mgr.queryDB(p.ctx, testDBName, "SELECT 1"); err != nil {
		t.Fatal(err)
	}
	if err := b.mgr.Stop(p.ctx); err != nil {
		t.Fatal(err)
	}
	if err := b.mgr.Start(p.ctx); err != nil {
		t.Fatal(err)
	}
	if err := b.mgr.WaitReady(p.ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := b.mgr.LogSequences(p.ctx); err != nil {
		t.Fatalf("LogSequences on a session that went stale: %v", err)
	}
	b.mgr.mu.Lock()
	_, open := b.mgr.sessions[testDBName]
	b.mgr.mu.Unlock()
	if open {
		t.Error("the session to the Synapse database stays open after a successful run")
	}
	p.mustStream(a)

	// With a synchronous standby named and gone, the step does not wait.
	if err := b.mgr.SetSynchronous(p.ctx, a.slot); err != nil {
		t.Fatal(err)
	}
	p.eventually("standby in sync", func() (bool, string) {
		st, err := b.mgr.Status(p.ctx)
		if err != nil {
			return false, err.Error()
		}
		r, ok := st.Replica(a.slot)
		return st.SynchronousNames != "" && ok && r.SyncState == "sync", ""
	})
	if err := a.mgr.Stop(p.ctx); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(p.ctx, 20*time.Second)
	defer cancel()
	t0 := time.Now()
	if _, _, err := b.mgr.LogSequences(ctx); err != nil {
		t.Fatalf("LogSequences with the synchronous standby gone: %v", err)
	}
	if d := time.Since(t0); d > 5*time.Second {
		t.Errorf("LogSequences with the synchronous standby gone took %v", d)
	}
}
