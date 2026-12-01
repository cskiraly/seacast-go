package seacast

import (
	"fmt"
	"testing"
)

// TestNodeIgnoredChunk: the host's checks ignore chunk 1 of g from p (VerdictIgnore). No fault is
// reported, the node neither stores, forwards nor claims it, and Ignored counts it; q's later copy of
// its id goes no further, with no level 1 again. Chunk 0, accepted, is stored and forwarded to q.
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
	if verifies[1] != 1 {
		t.Errorf("level 1 ran %d times for chunk 1, want once: q's later copy was validated again", verifies[1])
	}
	if counts["Ignored"] != 1 {
		t.Errorf("Ignored counted %d after q's copy, want 1", counts["Ignored"])
	}
}
