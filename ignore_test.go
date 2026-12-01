package seacast

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

// TestNodeIgnoredChunk: the host's checks ignore chunk 1 of g from p (VerdictIgnore). No fault is
// reported, the node neither stores, forwards nor claims it, and Ignored counts it; q's later copy of
// its id is checked again, since the host's reason to ignore may have passed, and is ignored again.
// Chunk 0, accepted, is stored and forwarded to q.
func TestNodeIgnoredChunk(t *testing.T) {
	counts := map[string]int{}
	cfg := Config{Duty: DutyForward, RNode: 1, Counted: func(c Counter) { counts[CounterName(c)]++ }}
	r := newNodeRig(t, cfg, q8, "p", "q")
	g := rigGroup(1)
	names := map[GroupID]string{g: "g"}
	r.n.Known(r.now, g)
	verifies := map[uint32]int{}
	r.ignore = func(c Chunk) bool { verifies[c.Index]++; return c.Index == 1 }
	c0, c1 := rigChunk(g, 0), rigChunk(g, 1)
	r.frame("p", c0, c1)
	for _, e := range r.events {
		if e.Kind == EventFault {
			t.Errorf("fault %v reported for the ignored chunk", e.Fault)
		}
	}
	if _, ok := r.n.chunk(g, 0); !ok {
		t.Fatal("the accepted chunk 0 isn't stored")
	}
	if _, ok := r.n.chunk(g, 1); ok {
		t.Error("the ignored chunk 1 is stored")
	}
	if counts["Ignored"] != 1 {
		t.Errorf("Ignored counted %d, want 1", counts["Ignored"])
	}
	// chunk 0 is claimed to both and forwarded to q; nothing names chunk 1
	toQ, toP := fmt.Sprint(r.drain("q", names)), fmt.Sprint(r.drain("p", names))
	if toQ != "[have:g[0] g/0]" || toP != "[have:g[0]]" {
		t.Errorf("written to q %s, to p %s; want chunk 0 alone claimed, and forwarded to q", toQ, toP)
	}
	r.frame("q", c1)
	if verifies[1] != 2 {
		t.Errorf("level 1 ran %d times for chunk 1, want twice: q's later copy is checked again", verifies[1])
	}
	if counts["Ignored"] != 2 {
		t.Errorf("Ignored counted %d after q's copy, want 2", counts["Ignored"])
	}
	if _, ok := r.n.chunk(g, 1); ok || len(faults(r)) != 0 {
		t.Errorf("after q's copy: chunk 1 stored %v, faults %v; want neither", ok, faults(r))
	}
}

// TestNodeIgnoredAnswerAskedAgain: B answers S's ask of chunk 1, and level 1 ignores the copy. B
// kept its promise: no fault, it is not parked, and the retry asks it again once the ask's window
// has passed. Its second copy is checked again, accepted this time, and fills the chunk.
func TestNodeIgnoredAnswerAskedAgain(t *testing.T) {
	g := rigGroup(1)
	cfg := askRigCfg()
	cfg.ParkTTL = 10 * time.Second
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "B")
	r.n.Known(r.now, g)
	ignoring := true
	r.ignore = func(Chunk) bool { return ignoring }
	r.frame("B", Have{Group: g, Bits: bitsOf(1), Offer: true})
	ask := "ask:" + string(g) + "/1"
	if got := r.drain("B", nil); !slices.Equal(got, []string{ask}) {
		t.Fatalf("written to B: %q, want the ask", got)
	}
	c := rigChunk(g, 1)
	r.frame("B", c)
	r.written()
	if r.n.promises.Promised("B", g, 1) {
		t.Fatal("B's promise of chunk 1 is still open after level 1 ignored its copy")
	}
	r.advance(2 * cfg.Promise)
	if r.n.promises.Parked("B", g, r.now) || len(faults(r)) != 0 {
		t.Fatalf("B parked %v, faults %v, for a copy level 1 ignored", r.n.promises.Parked("B", g, r.now), faults(r))
	}
	if got := r.drain("B", nil); !slices.Equal(got, []string{ask}) {
		t.Fatalf("written to B past the window: %q, want the ask again", got)
	}
	ignoring = false
	r.frame("B", c)
	if !r.n.mine.Held(g, 1) {
		t.Fatal("S does not hold chunk 1 after B's second copy: the ignored id was kept out")
	}
}
