package seacast

import (
	"slices"
	"strings"
	"testing"
	"time"
)

// TestNodeGroupKnownDropsBeyond: p offers chunks 1 and 5 of g while g's count is unknown, and the
// node queues its asks of both. Then g's type learns the count, 4, and the host says g is known:
// the ask of chunk 5 leaves p's queue and p's offer of it goes, while chunk 1's stay.
func TestNodeGroupKnownDropsBeyond(t *testing.T) {
	r := newNodeRig(t, Config{AskOnOffer: true, Window: 200 * time.Millisecond}, func() Queue { return NewQueue(8, nil) }, "p")
	r.count = 0
	g := rigGroup(1)
	names := map[GroupID]string{g: "g"}
	r.frame("p", Have{Group: g, Bits: bitsOf(1, 5), Offer: true})
	if !r.n.offers.Offered("p", g, 1) || !r.n.offers.Offered("p", g, 5) {
		t.Fatal("p's offers of chunks 1 and 5 are not recorded")
	}
	r.count = 4
	r.n.GroupKnown(r.now, g)
	if !r.n.offers.Offered("p", g, 1) || r.n.offers.Offered("p", g, 5) {
		t.Errorf("p's offers after the count: of 1 %v, of 5 %v; want 1's only",
			r.n.offers.Offered("p", g, 1), r.n.offers.Offered("p", g, 5))
	}
	w := r.drain("p", names)
	if want := []string{"ask:g/1"}; !slices.Equal(w, want) {
		t.Errorf("written to p: %q, want %q", w, want)
	}
}

// TestNodeOpenDropsBeyond: as TestNodeGroupKnownDropsBeyond, but the count is learned with g's
// first chunk, chunk 2 from p, which opens g: the ask of chunk 5 leaves p's queue and p's offer of
// it goes (fill's drop_beyond at open_group).
func TestNodeOpenDropsBeyond(t *testing.T) {
	r := newNodeRig(t, Config{AskOnOffer: true, Window: 200 * time.Millisecond}, func() Queue { return NewQueue(8, nil) }, "p")
	r.count = 0
	g := rigGroup(1)
	r.frame("p", Have{Group: g, Bits: bitsOf(1, 5), Offer: true})
	r.count = 4
	r.frame("p", rigChunk(g, 2))
	if !r.n.offers.Offered("p", g, 1) || r.n.offers.Offered("p", g, 5) {
		t.Errorf("p's offers after the open: of 1 %v, of 5 %v; want 1's only",
			r.n.offers.Offered("p", g, 1), r.n.offers.Offered("p", g, 5))
	}
	if w := r.drain("p", map[GroupID]string{g: "g"}); slices.ContainsFunc(w, func(s string) bool { return strings.Contains(s, "ask:g/5") }) {
		t.Errorf("written to p: %q, want no ask of chunk 5", w)
	}
}
