package filesync

import (
	"errors"
	"testing"
	"time"
)

// stall makes the step named step of every operation on dir's marker block
// until the returned function is called (a file system that does not
// answer, then recovers).
func stall(t *testing.T, dir, step string) (heal func()) {
	t.Helper()
	gate := make(chan struct{})
	SetReceiveHook(dir, func(s string) {
		if s == step {
			<-gate
		}
	})
	var done bool
	heal = func() {
		if !done {
			done = true
			close(gate)
		}
	}
	t.Cleanup(func() { heal(); SetReceiveHook(dir, nil) })
	return heal
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); !cond(); {
		if time.Now().After(end) {
			t.Fatalf("not %s within 5s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// The order the receiver rules out: a write of the marker that the file
// system did not answer is given up, a removal runs and succeeds, and the
// write lands after it, so the marker is in place while the node serves.
// Instead the removal fails while the write has not returned, and one after
// it removes the marker that it wrote.
func TestReceiveRemovalNeverOvertakesAHungWrite(t *testing.T) {
	dir := t.TempDir()
	heal := stall(t, dir, "rename")
	err := OpenReceive(dir, Receive{Node: "b", Epoch: 3, Since: time.Now()}, 50*time.Millisecond)
	if err == nil {
		t.Fatal("OpenReceive returned nil with the file system not answering")
	}
	if ReceiveOpen(dir) {
		t.Fatal("the marker is in place before the write returned")
	}
	t0 := time.Now()
	err = CloseReceive(dir, 100*time.Millisecond)
	if err == nil || errors.Is(err, ErrPushRunning) {
		t.Fatalf("CloseReceive behind a write that has not returned: %v, want a failure", err)
	}
	if took := time.Since(t0); took > 2*time.Second {
		t.Fatalf("CloseReceive took %v", took)
	}
	if present, err := ReceivePresent(dir, 50*time.Millisecond); err == nil {
		t.Fatalf("ReceivePresent answered %v behind a write that has not returned", present)
	}
	// An operation that could not begin never runs: this write must not
	// land after the removal below.
	if err := OpenReceive(dir, Receive{Node: "b", Epoch: 4, Since: time.Now()}, 50*time.Millisecond); err == nil {
		t.Fatal("a second OpenReceive ran behind the first")
	}

	heal()
	waitFor(t, "written late", func() bool { return ReceiveOpen(dir) })
	if err := CloseReceive(dir, time.Second); err != nil {
		t.Fatalf("CloseReceive after the write returned: %v", err)
	}
	if ReceiveOpen(dir) {
		t.Fatal("the marker is in place after CloseReceive returned nil")
	}
	time.Sleep(100 * time.Millisecond)
	if present, err := ReceivePresent(dir, time.Second); err != nil || present {
		t.Fatalf("the marker came back: present %v, error %v", present, err)
	}
}

// A removal the file system did not answer holds back the next write in the
// same way (that order is safe, but the rule is one operation at a time).
func TestReceiveWriteWaitsForAHungRemoval(t *testing.T) {
	dir := t.TempDir()
	if err := OpenReceive(dir, Receive{Node: "b", Epoch: 3, Since: time.Now()}, time.Second); err != nil {
		t.Fatal(err)
	}
	heal := stall(t, dir, "remove")
	if err := CloseReceive(dir, 0); err == nil {
		t.Fatal("CloseReceive returned nil with the file system not answering")
	}
	if err := OpenReceive(dir, Receive{Node: "b", Epoch: 4, Since: time.Now()}, 50*time.Millisecond); err == nil {
		t.Fatal("OpenReceive ran behind a removal that has not returned")
	}
	heal()
	waitFor(t, "removed late", func() bool { return !ReceiveOpen(dir) })
	if err := OpenReceive(dir, Receive{Node: "b", Epoch: 5, Since: time.Now()}, time.Second); err != nil {
		t.Fatalf("OpenReceive after the removal returned: %v", err)
	}
	if present, err := ReceivePresent(dir, time.Second); err != nil || !present {
		t.Fatalf("present %v, error %v; want the marker", present, err)
	}
}
