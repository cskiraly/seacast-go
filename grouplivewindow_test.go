package seacast

import (
	"testing"
	"time"
)

func (t rigType) SlotOf(g GroupID) (uint64, bool) {
	s, ok := t.r.slots[g]
	return s, ok
}

// windowRig is a forwarding node with a live window of 2 slots, g placed at slot 10, and peers B, C;
// rules counts the node's rules.
func windowRig(t *testing.T) (*nodeRig, GroupID, map[nodeRule]int) {
	g := rigGroup(1)
	r := newNodeRig(t, Config{Duty: DutyForward, RNode: 2, LiveWindow: 2}, func() Queue { return NewQueue(64, nil) }, "B", "C")
	r.slots = map[GroupID]uint64{g: 10}
	rules := map[nodeRule]int{}
	r.n.hooks.rule = func(nr nodeRule) { rules[nr]++ }
	return r, g, rules
}

// TestLiveWindowFuture: a chunk of a later slot is dropped at admission and ignored on the node's
// own pipeline; at its slot it is taken.
func TestLiveWindowFuture(t *testing.T) {
	r, g, rules := windowRig(t)
	r.n.AdvanceSlot(r.now, 9)
	c := rigChunk(g, 0)
	if adm, _ := r.n.Admit(r.now, r.n.ends["B"], c, r.ChunkID(c)); adm != AdmitDrop {
		t.Fatalf("a future chunk at admission: %v, want AdmitDrop", adm)
	}
	if rules[nrFuture] != 1 {
		t.Fatalf("future counted %d, want 1", rules[nrFuture])
	}
	r.frame("B", c)
	if r.n.mine.Held(g, 0) {
		t.Fatal("a future chunk was stored")
	}
	r.n.AdvanceSlot(r.now, 10)
	r.frame("B", c)
	if !r.n.mine.Held(g, 0) {
		t.Fatal("the chunk at its slot was not stored")
	}
}

// TestLiveWindowExpires: a group held at its slot stays live until the window passes its slot; then
// it expires, leaving no tombstone (the window keeps it out), and a later copy is dropped.
func TestLiveWindowExpires(t *testing.T) {
	r, g, rules := windowRig(t)
	r.n.AdvanceSlot(r.now, 10)
	r.frame("B", rigChunk(g, 0))
	r.n.AdvanceSlot(r.now, 11)
	if r.n.isExpired(g) || !r.n.mine.Held(g, 0) {
		t.Fatal("expired inside the window")
	}
	r.n.AdvanceSlot(r.now, 12)
	if !r.n.isExpired(g) || r.n.mine[g] != nil {
		t.Fatalf("after the window: expired %v, holding %+v", r.n.isExpired(g), r.n.mine[g])
	}
	if r.n.expired[g] || r.n.lives[g] != 0 || r.n.w.expired[g] {
		t.Fatal("a tombstone left for a group the window keeps out")
	}
	if _, ok := r.n.regSlot[g]; ok {
		t.Fatal("the group is still registered")
	}
	if rules[nrWindowExpired] != 1 {
		t.Fatalf("window expiries %d, want 1", rules[nrWindowExpired])
	}
	c := rigChunk(g, 1)
	if adm, _ := r.n.Admit(r.now, r.n.ends["B"], c, r.ChunkID(c)); adm != AdmitDrop {
		t.Fatalf("a copy after the window: %v, want AdmitDrop", adm)
	}
	r.frame("C", c)
	if r.n.mine[g] != nil {
		t.Fatal("a copy after the window was stored")
	}
}

// TestLiveWindowTombstone: an earlier expiry's tombstone stays while the group's slot is in the
// window, and goes once the window has passed it, with the group's lifetimes.
func TestLiveWindowTombstone(t *testing.T) {
	r, g, rules := windowRig(t)
	r.n.AdvanceSlot(r.now, 10)
	r.frame("B", rigChunk(g, 0))
	r.n.Expire(r.now, g)
	r.n.AdvanceSlot(r.now, 11)
	if !r.n.expired[g] || !r.n.w.expired[g] {
		t.Fatal("the tombstone went inside the window")
	}
	r.n.AdvanceSlot(r.now, 12)
	if r.n.expired[g] || r.n.w.expired[g] || r.n.lives[g] != 0 {
		t.Fatal("the tombstone stayed past the window")
	}
	if !r.n.isExpired(g) {
		t.Fatal("the window does not keep the group out")
	}
	if rules[nrWindowExpired] != 0 {
		t.Fatal("a tombstoned group expired again")
	}
}

// TestLiveWindowUnplaced: a group its type cannot place keeps the slot the node met it at; when the
// window passes that slot it expires, and its tombstone and its lifetime's number go. It may come
// back, under a new number: a token of its first lifetime matches neither.
func TestLiveWindowUnplaced(t *testing.T) {
	r, _, _ := windowRig(t)
	h := rigGroup(2)             // not placed
	r.frame("B", rigChunk(h, 0)) // met before the node had a slot
	first := r.n.takeToken(h)    // as a retry armed in its first lifetime
	r.n.AdvanceSlot(r.now, 10)
	if s := r.n.regSlot[h]; s != 10 {
		t.Fatalf("a group met before the first slot has slot %d, want 10", s)
	}
	r.n.AdvanceSlot(r.now, 12)
	if r.n.expired[h] || r.n.mine[h] != nil {
		t.Fatalf("after the window: tombstone %v, holding %+v", r.n.expired[h], r.n.mine[h])
	}
	if _, ok := r.n.lives[h]; ok {
		t.Fatal("an unplaced group's lifetime number stayed after its tombstone went")
	}
	r.frame("C", rigChunk(h, 1))
	if !r.n.mine.Held(h, 1) {
		t.Fatal("an unplaced group did not come back")
	}
	if again := r.n.takeToken(h); again == first || r.n.groupToken(h) == first {
		t.Fatalf("the group came back under its first lifetime's token %v", first)
	}
}

// TestLiveWindowUnplacedTimers: a retry and a last resort armed for a chunk of an unplaced group
// that then expires and comes back do nothing when their timers fire, and the last resort armed in
// the new lifetime stays armed until its own timer. The control, a group met a slot later and still
// live, armed alike: its timers run.
func TestLiveWindowUnplacedTimers(t *testing.T) {
	cfg := Config{Duty: DutyForward, RNode: 2, LiveWindow: 2, Retry: true, LastResort: true,
		Window: 200 * time.Millisecond, RetrySlack: 10 * time.Millisecond, Promise: time.Second}
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(64, nil) }, "B", "C")
	rules := map[nodeRule]int{}
	r.n.hooks.rule = func(nr nodeRule) { rules[nr]++ }
	h, o := rigGroup(2), rigGroup(3) // neither placed
	r.frame("B", rigChunk(h, 0))
	r.n.AdvanceSlot(r.now, 10)
	r.n.AdvanceSlot(r.now, 11)
	r.frame("B", rigChunk(o, 0)) // o's slot is 11: live at 12
	env := nodeRetryEnv[string]{n: r.n}
	for _, g := range []GroupID{h, o} {
		env.RetryLater(g, 1)
		r.n.lastResorts.arm(chunkKey{g, 1})
		env.AskParkedAfter(g, 1, time.Second)
	}
	r.n.AdvanceSlot(r.now, 12) // the window passes h's slot 10: h expires and its tombstone goes
	if r.n.isExpired(o) || r.n.expired[h] {
		t.Fatalf("o expired %v, h's tombstone %v", r.n.isExpired(o), r.n.expired[h])
	}
	r.frame("C", rigChunk(h, 2)) // h comes back
	if !r.n.mine.Held(h, 2) {
		t.Fatal("the unplaced group did not come back")
	}
	r.n.lastResorts.arm(chunkKey{h, 1}) // the new lifetime's last resort, with a later timer
	renewed := r.n.lastResorts.Armed(h, 1)
	env.AskParkedAfter(h, 1, 2*time.Second)
	r.advance(1100 * time.Millisecond)
	if rules[nrRetry] != 1 || rules[nrAskParked] != 1 {
		t.Fatalf("after the old timers: retries %d, asks of the parked %d; want 1 and 1 (the control's)", rules[nrRetry], rules[nrAskParked])
	}
	if got := r.n.lastResorts.Armed(h, 1); got != renewed {
		t.Fatalf("h's last resort armed %d after the old timer, want the renewed %d", got, renewed)
	}
	r.advance(time.Second)
	if rules[nrAskParked] != 2 || r.n.lastResorts.Armed(h, 1) != 0 {
		t.Fatalf("after the new timer: asks of the parked %d, armed %d; want 2 and 0", rules[nrAskParked], r.n.lastResorts.Armed(h, 1))
	}
}

// TestLiveWindowRegress: a lower slot is ignored and counted.
func TestLiveWindowRegress(t *testing.T) {
	r, g, rules := windowRig(t)
	r.n.AdvanceSlot(r.now, 12)
	if r.n.AdvanceSlot(r.now.Add(time.Second), 5) || r.n.slot != 12 {
		t.Fatalf("a lower slot moved the window to %d", r.n.slot)
	}
	if rules[nrSlotRegress] != 1 {
		t.Fatal("the regress was not counted")
	}
	if !r.n.isExpired(g) {
		t.Fatal("g's slot 10 is out of the window at 12")
	}
}
