package leadership

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func newManual(t *testing.T) (*Manual, *Store) {
	t.Helper()
	store := NewStore(t.TempDir())
	return NewManual(store, "node-a"), store
}

// --- store -----------------------------------------------------------------

func TestStoreMissingFileIsUninitialized(t *testing.T) {
	st, err := NewStore(t.TempDir()).Load()
	if err != nil {
		t.Fatalf("a missing file is not an error: %v", err)
	}
	if st.Role != RoleUninitialized || st.IsLeader() {
		t.Errorf("state = %+v, want uninitialized", st)
	}
}

func TestStoreRoundTripAndMode(t *testing.T) {
	store := NewStore(t.TempDir())
	want := State{NodeID: "node-a", Role: RoleLeader, Epoch: 7}
	if err := store.Save(want); err != nil {
		t.Fatal(err)
	}
	got, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.Role != want.Role || got.Epoch != want.Epoch || got.NodeID != want.NodeID {
		t.Errorf("got %+v, want %+v", got, want)
	}
	info, err := os.Stat(store.Path())
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("mode = %v, want 0600", info.Mode().Perm())
	}
	entries, _ := os.ReadDir(filepath.Dir(store.Path()))
	if len(entries) != 1 {
		t.Errorf("temporary files left behind: %v", entries)
	}
}

func TestStoreUnusableFilesAreUninitializedWithError(t *testing.T) {
	tests := map[string]string{
		"garbage":       "not json",
		"truncated":     `{"version":1,"role":"lead`,
		"unknown role":  `{"version":1,"node_id":"a","role":"emperor","epoch":3}`,
		"newer schema":  `{"version":99,"node_id":"a","role":"leader","epoch":3}`,
		"no version":    `{"node_id":"a","role":"leader","epoch":3}`,
		"leader epoch0": `{"version":1,"node_id":"a","role":"leader","epoch":0}`,
		"empty":         ``,
	}
	for name, content := range tests {
		t.Run(name, func(t *testing.T) {
			store := NewStore(t.TempDir())
			if err := os.WriteFile(store.Path(), []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
			st, err := store.Load()
			if err == nil {
				t.Fatal("expected an error describing the problem")
			}
			if st.Role != RoleUninitialized || st.IsLeader() {
				t.Errorf("an unusable file must never yield leadership, got %+v", st)
			}
		})
	}
}

func TestStateSurvivesRestart(t *testing.T) {
	m, store := newManual(t)
	if _, err := m.Init(); err != nil {
		t.Fatal(err)
	}
	if _, err := m.BeginDemote(); err != nil {
		t.Fatal(err)
	}
	// A new provider over the same store is the agent after a crash.
	again := NewManual(store, "node-a")
	if got := again.Current(); got.Role != RoleDemoting || got.Epoch != 1 {
		t.Errorf("after restart got %+v, want demoting at epoch 1", got)
	}
}

func TestStateForAnotherNodeIsRefused(t *testing.T) {
	m, store := newManual(t)
	if _, err := m.Init(); err != nil {
		t.Fatal(err)
	}
	other := NewManual(store, "node-b")
	if other.Current().IsLeader() {
		t.Fatal("a state file copied from another node must not grant leadership")
	}
	if other.LoadError() == nil {
		t.Error("expected LoadError to explain the mismatch")
	}
	if _, err := other.Init(); err == nil {
		t.Error("Init must not overwrite an unusable state file")
	}
}

// --- transitions -----------------------------------------------------------

// setup drives a fresh provider into a starting role.
func setup(t *testing.T, role Role) *Manual {
	t.Helper()
	m, _ := newManual(t)
	must := func(_ State, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("setup %s: %v", role, err)
		}
	}
	switch role {
	case RoleUninitialized:
	case RoleLeader:
		must(m.Init())
	case RoleStandby:
		must(m.Join(1))
	case RoleDemoting:
		must(m.Init())
		must(m.BeginDemote())
	}
	return m
}

func TestTransitions(t *testing.T) {
	type op func(*Manual) (State, error)
	initOp := func(m *Manual) (State, error) { return m.Init() }
	join := func(m *Manual) (State, error) { return m.Join(1) }
	promote := func(m *Manual) (State, error) { return m.Promote(0) }
	begin := func(m *Manual) (State, error) { return m.BeginDemote() }
	standby := func(m *Manual) (State, error) { return m.BecomeStandby(2) }

	tests := []struct {
		name      string
		from      Role
		op        op
		wantRole  Role
		wantEpoch uint64
		wantErr   bool
	}{
		{"init from uninitialized", RoleUninitialized, initOp, RoleLeader, 1, false},
		{"init from leader", RoleLeader, initOp, RoleLeader, 1, true},
		{"init from standby", RoleStandby, initOp, RoleStandby, 1, true},
		{"init from demoting", RoleDemoting, initOp, RoleDemoting, 1, true},

		{"join from uninitialized", RoleUninitialized, join, RoleStandby, 1, false},
		{"join from leader", RoleLeader, join, RoleLeader, 1, true},
		{"join from standby", RoleStandby, join, RoleStandby, 1, true},

		{"promote from standby", RoleStandby, promote, RoleLeader, 2, false},
		{"promote from demoting", RoleDemoting, promote, RoleLeader, 2, false},
		{"promote from leader", RoleLeader, promote, RoleLeader, 1, true},
		{"promote from uninitialized", RoleUninitialized, promote, RoleUninitialized, 0, true},

		{"begin demote from leader", RoleLeader, begin, RoleDemoting, 1, false},
		{"begin demote from standby", RoleStandby, begin, RoleStandby, 1, true},
		{"begin demote from demoting", RoleDemoting, begin, RoleDemoting, 1, true},
		{"begin demote from uninitialized", RoleUninitialized, begin, RoleUninitialized, 0, true},

		{"become standby from demoting", RoleDemoting, standby, RoleStandby, 2, false},
		{"become standby from standby", RoleStandby, standby, RoleStandby, 2, false},
		{"become standby straight from leader", RoleLeader, standby, RoleLeader, 1, true},
		{"become standby from uninitialized", RoleUninitialized, standby, RoleUninitialized, 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := setup(t, tt.from)
			_, err := tt.op(m)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if err != nil && !errors.Is(err, ErrTransition) {
				t.Errorf("error %v should wrap ErrTransition", err)
			}
			got := m.Current()
			if got.Role != tt.wantRole || got.Epoch != tt.wantEpoch {
				t.Errorf("state = %s/%d, want %s/%d", got.Role, got.Epoch, tt.wantRole, tt.wantEpoch)
			}
		})
	}
}

func TestDemotingIsNeverLeader(t *testing.T) {
	m := setup(t, RoleDemoting)
	if m.Current().IsLeader() {
		t.Fatal("demoting must not report leader")
	}
}

func TestPromoteUsesHighestKnownEpoch(t *testing.T) {
	m := setup(t, RoleStandby) // epoch 1
	st, err := m.Promote(5)
	if err != nil {
		t.Fatal(err)
	}
	if st.Epoch != 6 {
		t.Errorf("epoch = %d, want 6 (one above the cluster's highest)", st.Epoch)
	}
}

func TestBecomeStandbyRejectsLowerEpoch(t *testing.T) {
	m := setup(t, RoleStandby)
	if _, _, err := m.Observe(9); err != nil {
		t.Fatal(err)
	}
	if _, err := m.BecomeStandby(4); err == nil {
		t.Fatal("becoming standby of a leader at a lower epoch must fail")
	}
	if got := m.Current().Epoch; got != 9 {
		t.Errorf("epoch = %d, must stay 9", got)
	}
}

func TestObserve(t *testing.T) {
	tests := []struct {
		name           string
		from           Role
		observe        uint64
		wantRole       Role
		wantEpoch      uint64
		wantSuperseded bool
	}{
		{"leader sees higher epoch", RoleLeader, 2, RoleDemoting, 2, true},
		{"leader sees much higher epoch", RoleLeader, 10, RoleDemoting, 10, true},
		{"leader sees equal epoch", RoleLeader, 1, RoleLeader, 1, false},
		{"leader sees lower epoch", RoleLeader, 0, RoleLeader, 1, false},
		{"standby adopts higher epoch", RoleStandby, 3, RoleStandby, 3, false},
		{"standby ignores lower epoch", RoleStandby, 0, RoleStandby, 1, false},
		{"demoting adopts higher epoch", RoleDemoting, 4, RoleDemoting, 4, false},
		{"uninitialized ignores epochs", RoleUninitialized, 4, RoleUninitialized, 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := setup(t, tt.from)
			st, superseded, err := m.Observe(tt.observe)
			if err != nil {
				t.Fatal(err)
			}
			if superseded != tt.wantSuperseded {
				t.Errorf("superseded = %v, want %v", superseded, tt.wantSuperseded)
			}
			if st.Role != tt.wantRole || st.Epoch != tt.wantEpoch {
				t.Errorf("state = %s/%d, want %s/%d", st.Role, st.Epoch, tt.wantRole, tt.wantEpoch)
			}
		})
	}
}

func TestSupersededLeaderIsDurablyNotLeader(t *testing.T) {
	m, store := newManual(t)
	if _, err := m.Init(); err != nil {
		t.Fatal(err)
	}
	if _, superseded, err := m.Observe(2); err != nil || !superseded {
		t.Fatalf("Observe: superseded=%v err=%v", superseded, err)
	}
	// Crash immediately after observing: the restarted node must not be leader.
	if got := NewManual(store, "node-a").Current(); got.IsLeader() || got.Epoch != 2 {
		t.Errorf("after restart got %+v, want non-leader at epoch 2", got)
	}
}

func TestEpochNeverDecreasesAcrossAnySequence(t *testing.T) {
	m, _ := newManual(t)
	var last uint64
	check := func(step string) {
		t.Helper()
		if e := m.Current().Epoch; e < last {
			t.Fatalf("after %s epoch went from %d to %d", step, last, e)
		} else {
			last = e
		}
	}
	steps := []struct {
		name string
		do   func()
	}{
		{"init", func() { _, _ = m.Init() }},
		{"begin demote", func() { _, _ = m.BeginDemote() }},
		{"become standby 2", func() { _, _ = m.BecomeStandby(2) }},
		{"observe 1", func() { _, _, _ = m.Observe(1) }},
		{"become standby 1 (rejected)", func() { _, _ = m.BecomeStandby(1) }},
		{"promote with stale cluster epoch", func() { _, _ = m.Promote(0) }},
		{"observe 9", func() { _, _, _ = m.Observe(9) }},
		{"promote", func() { _, _ = m.Promote(3) }},
	}
	for _, s := range steps {
		s.do()
		check(s.name)
	}
	if last != 10 {
		t.Errorf("final epoch = %d, want 10", last)
	}
}

func TestFailedPersistLeavesStateUnchanged(t *testing.T) {
	dir := t.TempDir()
	m := NewManual(NewStore(dir), "node-a")
	if _, err := m.Init(); err != nil {
		t.Fatal(err)
	}
	// Make the state directory unwritable so the next save fails.
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}

	_, err := m.BeginDemote()
	if err == nil {
		t.Fatal("expected the transition to fail when it cannot be persisted")
	}
	if !strings.Contains(err.Error(), "persist") {
		t.Errorf("error should say persisting failed: %v", err)
	}
	if got := m.Current(); got.Role != RoleLeader {
		t.Errorf("in-memory role changed to %s although nothing was persisted", got.Role)
	}
}

// --- watch -----------------------------------------------------------------

func TestWatchDeliversLatestState(t *testing.T) {
	m, _ := newManual(t)
	ch, cancel := m.Watch()
	defer cancel()

	if _, err := m.Init(); err != nil {
		t.Fatal(err)
	}
	if _, err := m.BeginDemote(); err != nil {
		t.Fatal(err)
	}
	// Two changes, no reads: the watcher must see the latest, not the first.
	select {
	case st := <-ch:
		if st.Role != RoleDemoting {
			t.Errorf("got %s, want the latest state (demoting)", st.Role)
		}
	default:
		t.Fatal("no state delivered")
	}
}

func TestWatchNotNotifiedWithoutChange(t *testing.T) {
	m := setup(t, RoleLeader)
	ch, cancel := m.Watch()
	defer cancel()
	if _, _, err := m.Observe(1); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Init(); err == nil {
		t.Fatal("expected error")
	}
	select {
	case st := <-ch:
		t.Errorf("unexpected notification %+v", st)
	default:
	}
}

func TestWatchCancel(t *testing.T) {
	m, _ := newManual(t)
	ch, cancel := m.Watch()
	cancel()
	cancel() // safe to call twice
	if _, err := m.Init(); err != nil {
		t.Fatal(err)
	}
	select {
	case st := <-ch:
		t.Errorf("cancelled watcher received %+v", st)
	default:
	}
}
