package seacast

import (
	"slices"
	"testing"
	"time"
)

// The window in bytes, case by case from seacast.md §4.11 and seacast-lite.md §7.1's text: room
// by bytes and an empty window that takes one chunk; the line, first come first served; a writer
// mid-write that keeps its place but not the front (toy/line_stall_known.py's case);
// write_waits's wake (toy/write_wait_known.py's cases, at the window); a second copy; the timeout
// and a stale one; and a closed connection.

type wEnv struct {
	now      time.Time
	writing  map[string]bool
	woken    []string
	timers   []WindowTimer[string]
	timedOut []uint32
}

func newWEnv() *wEnv { return &wEnv{now: time.Unix(100, 0), writing: map[string]bool{}} }

func (e *wEnv) Now() time.Time                               { return e.now }
func (e *wEnv) After(_ time.Duration, t WindowTimer[string]) { e.timers = append(e.timers, t) }
func (e *wEnv) Writing(p string) bool                        { return e.writing[p] }
func (e *wEnv) Wake(p string)                                { e.woken = append(e.woken, p) }
func (e *wEnv) TimedOut(_ GroupID, i uint32)                 { e.timedOut = append(e.timedOut, i) }

func (e *wEnv) takeWoken() []string {
	w := e.woken
	e.woken = nil
	return w
}

var wGroup = NewGroupID(TypePayload, [32]byte{1}, 0)

func TestWindowRoom(t *testing.T) {
	w, e := NewWindow[string](10000, 500*time.Millisecond), newWEnv()
	if !w.AcquireRoom(e, "a", 6000) || w.InFlight() != 6000 {
		t.Fatalf("a: in flight %d", w.InFlight())
	}
	w.TrackInFlight(e, "a", wGroup, 0, 6000)
	if w.AcquireRoom(e, "b", 6000) || !w.Waiting("b") {
		t.Fatal("b took room that doesn't fit")
	}
	if w.AcquireRoom(e, "c", 4000) {
		t.Fatal("c took room ahead of b, which is first in line and can write")
	}
	e.takeWoken()
	w.Release(e, "a", wGroup, 0)
	if w.InFlight() != 0 || !slices.Equal(e.takeWoken(), []string{"b"}) {
		t.Fatalf("after a's holding: in flight %d, woken %v; want 0 and b", w.InFlight(), e.woken)
	}
	if !w.AcquireRoom(e, "b", 6000) || w.Waiting("b") || !slices.Equal(e.takeWoken(), []string{"c"}) {
		t.Fatal("b didn't take the room it now fits in, or c wasn't woken for what remains")
	}
	if !w.AcquireRoom(e, "c", 4000) || w.InFlight() != 10000 {
		t.Fatalf("c: in flight %d, want 10000", w.InFlight())
	}
}

func TestWindowEmptyTakesOne(t *testing.T) {
	w, e := NewWindow[string](1000, time.Second), newWEnv()
	if !w.AcquireRoom(e, "a", 12000) {
		t.Fatal("an empty window refused a chunk larger than itself")
	}
	if w.AcquireRoom(e, "b", 1) {
		t.Fatal("a full window took more")
	}
}

func TestWindowLineStall(t *testing.T) {
	w, e := NewWindow[string](1000, time.Second), newWEnv()
	w.AcquireRoom(e, "x", 1000) // the window full
	w.AcquireRoom(e, "a", 500)  // a heads the line
	w.AcquireRoom(e, "b", 500)
	e.writing["a"] = true // a's peer stops reading, while a heads the line
	e.takeWoken()
	w.FreeRoom(e, 1000)
	if got := e.takeWoken(); !slices.Equal(got, []string{"b"}) {
		t.Fatalf("woken %v, want b: a can't write", got)
	}
	if !w.AcquireRoom(e, "b", 500) || !w.Waiting("a") || w.waiters[0] != "a" {
		t.Fatalf("b didn't pass a, or a lost its place: line %v", w.waiters)
	}
	e.writing["a"] = false
	if !w.AcquireRoom(e, "a", 500) {
		t.Fatal("a, writing again, didn't take the room left")
	}
}

func TestWindowWriteWaits(t *testing.T) {
	w, e := NewWindow[string](1000, time.Second), newWEnv()
	w.AcquireRoom(e, "x", 1000)
	w.AcquireRoom(e, "p", 600)
	w.AcquireRoom(e, "q", 600)
	w.FreeRoom(e, 600) // 600 free: p is woken, and writes control instead
	if got := e.takeWoken(); !slices.Equal(got, []string{"p"}) {
		t.Fatalf("woken %v, want p", got)
	}
	e.writing["p"] = true
	w.WriteWaits(e, "p") // p's control write starts to wait: q tries
	if got := e.takeWoken(); !slices.Equal(got, []string{"q"}) {
		t.Fatalf("woken %v, want q", got)
	}
	if w.waiters[0] != "p" {
		t.Fatalf("p lost the head of the line: %v", w.waiters)
	}
	w.WriteWaits(e, "r") // r is not in line: nothing
	w.AcquireRoom(e, "q", 600)
	w.WriteWaits(e, "p") // no room free: nothing
	if got := e.takeWoken(); len(got) != 0 {
		t.Fatalf("woken %v, want none", got)
	}
}

func TestWindowLeaveLine(t *testing.T) {
	w, e := NewWindow[string](1000, time.Second), newWEnv()
	w.AcquireRoom(e, "x", 800)
	w.AcquireRoom(e, "a", 500)
	w.AcquireRoom(e, "b", 100)
	e.takeWoken()
	w.LeaveLine(e, "a") // a has nothing to send: b, first now, may take what is free
	if got := e.takeWoken(); !slices.Equal(got, []string{"b"}) || w.Waiting("a") {
		t.Fatalf("woken %v, want b; a still in line: %v", got, w.Waiting("a"))
	}
}

func TestWindowSecondCopy(t *testing.T) {
	w, e := NewWindow[string](10000, time.Second), newWEnv()
	w.AcquireRoom(e, "a", 3000)
	w.TrackInFlight(e, "a", wGroup, 4, 3000)
	w.AcquireRoom(e, "a", 3000)
	w.TrackInFlight(e, "a", wGroup, 4, 3000) // a second copy still in flight: its room back at once
	if w.InFlight() != 3000 || len(e.timers) != 1 {
		t.Fatalf("in flight %d, timers %d; want 3000 and 1", w.InFlight(), len(e.timers))
	}
}

func TestWindowTimeout(t *testing.T) {
	w, e := NewWindow[string](10000, time.Second), newWEnv()
	w.AcquireRoom(e, "a", 3000)
	w.TrackInFlight(e, "a", wGroup, 1, 3000)
	old := e.timers[0]
	w.Release(e, "a", wGroup, 1)
	e.now = e.now.Add(time.Millisecond)
	w.AcquireRoom(e, "a", 3000)
	w.TrackInFlight(e, "a", wGroup, 1, 3000) // a later copy, with its own timer
	w.Timer(e, old)                          // the first copy's: stale
	if w.InFlight() != 3000 || len(e.timedOut) != 0 {
		t.Fatalf("a stale timer freed room: in flight %d, timed out %v", w.InFlight(), e.timedOut)
	}
	w.Timer(e, e.timers[1])
	if w.InFlight() != 0 || !slices.Equal(e.timedOut, []uint32{1}) {
		t.Fatalf("the copy's own timer: in flight %d, timed out %v", w.InFlight(), e.timedOut)
	}
	w.Release(e, "a", wGroup, 1) // a holding after the timeout frees nothing more
	if w.InFlight() != 0 {
		t.Fatalf("in flight %d after a late holding", w.InFlight())
	}
}

func TestWindowClose(t *testing.T) {
	w, e := NewWindow[string](10000, time.Second), newWEnv()
	for i, p := range []string{"a", "a", "b"} {
		w.AcquireRoom(e, p, 3000)
		w.TrackInFlight(e, p, wGroup, uint32(i), 3000)
	}
	w.AcquireRoom(e, "a", 3000) // in line
	w.Close(e, "a")
	if w.InFlight() != 3000 || w.Waiting("a") || len(w.sent) != 1 {
		t.Fatalf("after a closed: in flight %d, a in line %v, copies %d; want 3000, false, 1",
			w.InFlight(), w.Waiting("a"), len(w.sent))
	}
}
