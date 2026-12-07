package seacast

import (
	"slices"
	"testing"
)

// publishRig is a node with links p and q that publishes g, chunks 0 and 1 of 2, paced, at push
// budget r, at SOURCE_OFFERS = PUBLISH or ACK.
func publishRig(t *testing.T, r int, publish bool) (*nodeRig, GroupID) {
	t.Helper()
	rig := newNodeRig(t, Config{Paced: true, SourceOffersPublish: publish, RNode: r, SourceR: r},
		func() Queue { return NewQueue(8, nil) }, "p", "q")
	rig.count = 2
	g := rigGroup(1)
	rig.n.Publish(rig.now, PublishInput{Shards: []Chunk{rigChunk(g, 0), rigChunk(g, 1)}})
	return rig, g
}

// TestNodePublishOffersAtBudgetZero: a source with push budget 0 pushes nothing. At SOURCE_OFFERS =
// PUBLISH it offers every link both chunks at publish, in one offer; at ACK nothing leaves, since no
// copy is ever acknowledged.
func TestNodePublishOffersAtBudgetZero(t *testing.T) {
	names := func(g GroupID) map[GroupID]string { return map[GroupID]string{g: "g"} }
	r, g := publishRig(t, 0, true)
	for _, p := range []string{"p", "q"} {
		if w := r.drain(p, names(g)); !slices.Equal(w, []string{"offer:g[0 1]"}) {
			t.Errorf("PUBLISH, written to %s: %q, want one offer of both chunks", p, w)
		}
	}
	r, g = publishRig(t, 0, false)
	for _, p := range []string{"p", "q"} {
		if w := r.drain(p, names(g)); len(w) != 0 {
			t.Errorf("ACK, written to %s: %q, want nothing", p, w)
		}
	}
}

// TestNodePublishOffersBesidePushes: at push budget 1 the plan pushes one chunk to each link, chunk 1
// to p and chunk 0 to q (the second choice sees the first). At PUBLISH each link hears its lead, on
// the urgent lane, then its push, and then an offer of the chunk it was not planned. p is written
// first: its push's write grows the source's holding to chunk 1, which goes to both links ahead of
// what they have queued on the normal lane; q's push grows it to both chunks.
func TestNodePublishOffersBesidePushes(t *testing.T) {
	r, g := publishRig(t, 1, true)
	names := map[GroupID]string{g: "g"}
	for _, w := range []struct {
		p    string
		want []string
	}{
		{"p", []string{"have:g[1]", "g/1", "have:g[1]", "offer:g[0]"}},
		{"q", []string{"have:g[0]", "have:g[1]", "g/0", "have:g[0 1]", "offer:g[1]"}},
	} {
		if got := r.drain(w.p, names); !slices.Equal(got, w.want) {
			t.Errorf("written to %s: %q, want %q", w.p, got, w.want)
		}
	}
}

// TestNodePublishHoldingGrowsAtWrite: at PUBLISH and push budget 0, p asks for chunk 1. Once the
// answer is written, the source's holding names chunk 1 and goes to every link (the scope without
// relations). A holding from q naming chunk 0 then acknowledges nothing: no offer and no holding
// follow, and the source's holding still names chunk 1 alone.
func TestNodePublishHoldingGrowsAtWrite(t *testing.T) {
	r, g := publishRig(t, 0, true)
	names := map[GroupID]string{g: "g"}
	r.drain("p", names)
	r.drain("q", names)
	r.frame("p", Want{Group: g, Bits: bitsOf(1)})
	if got := r.drain("p", names); !slices.Equal(got, []string{"g/1:answer", "have:g[1]"}) {
		t.Fatalf("written to p after its ask: %q, want the answer, then the holding", got)
	}
	if got := r.drain("q", names); !slices.Equal(got, []string{"have:g[1]"}) {
		t.Fatalf("written to q after p's answer: %q, want the holding", got)
	}
	r.frame("q", Have{Group: g, Bits: bitsOf(0)})
	for _, p := range []string{"p", "q"} {
		if got := r.drain(p, names); len(got) != 0 {
			t.Errorf("written to %s after q's holding: %q, want nothing", p, got)
		}
	}
	if h := r.n.holding(g); !slices.Equal(h.Bits.Indices(), []uint32{1}) || h.ClaimAll {
		t.Errorf("holding %v claim_all %v, want chunk 1 and no claim", h.Bits.Indices(), h.ClaimAll)
	}
}
