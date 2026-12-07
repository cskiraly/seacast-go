package seacast

import (
	"slices"
	"strings"
	"testing"
	"time"
)

// The first pull of an aggregate under EIP-8529, where the header comes only with a chunk: a node
// that has heard only offers asks for a first chunk, and the header that comes with it is checked
// before the chunks are kept. The aggregates' type is authenticable while no header is known, not
// while one is under check (Verify defers, and offers wait for the gate), and again once the check
// ends, before HeaderValidated opens the gate. These tests run 0.8.0's core that way.

// firstPullRig is a node that runs the aggregates alone (LoneType 3, without relations), linked to B
// and C, whose type the rig's gate controls: open while no header is known, as the package will
// leave it. oneAsk asks a peer for one chunk of a group at a time (EIP-8529's MAX_REQUESTS_PER_PEER).
func firstPullRig(t *testing.T, oneAsk bool) (*nodeRig, GroupID, map[GroupID]string) {
	const aggregates TypeID = 3
	cfg := Config{LoneType: aggregates, AskOnOffer: true, Retry: true, Window: 200 * time.Millisecond,
		Promise: 400 * time.Millisecond, Heartbeat: time.Second, PendingPerPeer: 4, OneAskPerPeer: oneAsk}
	r := newNodeRigWith(t, cfg, func(r *nodeRig) Host { return loneHost{r} },
		func() Queue { return NewQueue(8, nil) }, "B", "C")
	r.types = []TypeID{aggregates}
	r.n.types = []TypeID{aggregates}
	g := NewGroupID(aggregates, [32]byte{7}, 0)
	return r, g, map[GroupID]string{g: "g"}
}

// TestNodeFirstPullThroughHeaderCheck: B offers chunks 0 and 1 of g before any header is known, and
// the node asks B for both. Then g's header is under check: B's two chunks come and are kept
// (Verify defers), and C's offer of chunk 2 is held back at the gate. The check ends with the type
// authenticable again, and HeaderValidated for g's root leaves the host nothing to resume or finish:
// the copies Frame kept resume inside the node. If the header passed, both chunks are held and the
// node asks C for chunk 2. If it failed, the copies resume with no header and are ignored, and the
// node still asks C for chunk 2, which brings another header.
func TestNodeFirstPullThroughHeaderCheck(t *testing.T) {
	for _, passed := range []bool{true, false} {
		r, g, names := firstPullRig(t, false)
		r.frame("B", Have{Group: g, Bits: bitsOf(0, 1), Offer: true})
		if got := strings.Join(r.drain("B", names), " | "); got != "ask:g/0 ask:g/1" {
			t.Fatalf("passed %v: B offered g[0 1] with no header known; written to B %q, want the two asks", passed, got)
		}

		r.gateShut = true // the header that comes with chunk 0 is under check
		c0, c1 := rigChunk(g, 0), rigChunk(g, 1)
		r.frame("B", c0, c1)
		if !r.n.pending.Has(loneHost{r}.ChunkID(c0)) || !r.n.pending.Has(loneHost{r}.ChunkID(c1)) {
			t.Fatalf("passed %v: during the check, chunks 0 and 1 kept %v and %v; want both", passed,
				r.n.pending.Has(loneHost{r}.ChunkID(c0)), r.n.pending.Has(loneHost{r}.ChunkID(c1)))
		}
		if r.n.mine.Held(g, 0) || r.n.mine.Held(g, 1) {
			t.Fatalf("passed %v: a chunk is held before the header's verdict", passed)
		}
		r.frame("C", Have{Group: g, Bits: bitsOf(2), Offer: true})
		if got := r.drain("C", names); len(got) != 0 {
			t.Fatalf("passed %v: C offered g[2] during the check; written to C %q, want nothing", passed, got)
		}
		if !r.n.offers.Offered("C", g, 2) {
			t.Fatalf("passed %v: C's offer of chunk 2, held back at the gate, is not recorded", passed)
		}
		r.drain("B", names)

		verified := 0 // g's chunks that reach Verify's checks past the gate
		r.ignore = func(c Chunk) bool {
			if c.Group != g {
				return false
			}
			verified++
			return !passed // no header held: Verify ignores
		}
		r.gateShut = false // the check's outcome is set before the gate opens
		work := r.n.HeaderValidated(r.now, g.Key())
		if work.Token != (GateToken{}) || len(work.Copies) != 0 {
			t.Errorf("passed %v: HeaderValidated left the host a token %v and %d copies; want neither", passed,
				work.Token, len(work.Copies))
		}
		r.written()
		if r.n.pending.Has(loneHost{r}.ChunkID(c0)) || r.n.pending.Has(loneHost{r}.ChunkID(c1)) {
			t.Errorf("passed %v: a copy is still kept after the opening", passed)
		}
		if verified != 2 {
			t.Errorf("passed %v: %d of the two kept copies reached Verify again at the opening, want both", passed,
				verified)
		}
		for _, i := range []uint32{0, 1} {
			if held := r.n.mine.Held(g, i); held != passed {
				t.Errorf("passed %v: chunk %d held %v after the opening, want %v", passed, i, held, passed)
			}
		}
		if got := r.drain("C", names); !slices.Contains(got, "ask:g/2") {
			t.Errorf("passed %v: written to C after the opening %q, want the ask of chunk 2", passed, got)
		}
	}
}

// TestNodeFirstPullGatedNeverAsks: the contrast, a type gated as the cells are, not authenticable
// before its header is known. B offers chunks 0 and 1 of g, and the node holds both offers back and
// asks nothing: under EIP-8529 nothing else brings the header, so the node would never pull g.
func TestNodeFirstPullGatedNeverAsks(t *testing.T) {
	r, g, names := firstPullRig(t, false)
	r.gateShut = true
	r.frame("B", Have{Group: g, Bits: bitsOf(0, 1), Offer: true})
	r.advance(2 * time.Second)
	if got := r.drain("B", names); len(got) != 0 {
		t.Errorf("B offered g[0 1] with g's type not authenticable; written to B %q, want nothing", got)
	}
	if !r.n.offers.Offered("B", g, 0) || !r.n.offers.Offered("B", g, 1) {
		t.Error("B's offers, held back at the gate, are not recorded")
	}
}

// TestNodeFirstPullOneAskDuringCheck: with one ask per peer, B offers chunks 0 to 3 of g with no
// header known, and the node asks B for chunk 0 and holds the rest back. g's header is under check
// when chunk 0 comes: Verify defers it, and its arrival frees B. 0.8.0's take-up then asks B for
// chunk 1 during the check, since the take-up and the retries don't look at the gate (askretry.go),
// and B's chunk 1 is kept too. So during a check the node keeps pulling, one chunk per peer at a
// time, into the pending store, which is more than the chunks already on their way when the check
// began.
func TestNodeFirstPullOneAskDuringCheck(t *testing.T) {
	r, g, names := firstPullRig(t, true)
	r.frame("B", Have{Group: g, Bits: bitsOf(0, 1, 2, 3), Offer: true})
	if got := strings.Join(r.drain("B", names), " | "); got != "ask:g/0" {
		t.Fatalf("B offered g[0 1 2 3] with no header known; written to B %q, want the ask of chunk 0", got)
	}
	r.gateShut = true // the header that comes with chunk 0 is under check
	c0, c1 := rigChunk(g, 0), rigChunk(g, 1)
	r.frame("B", c0)
	if !r.n.pending.Has(loneHost{r}.ChunkID(c0)) {
		t.Fatal("during the check, chunk 0 isn't kept")
	}
	if got := strings.Join(r.drain("B", names), " | "); got != "ask:g/1" {
		t.Fatalf("chunk 0 kept during the check; written to B %q, want the take-up's ask of chunk 1", got)
	}
	r.frame("B", c1)
	if !r.n.pending.Has(loneHost{r}.ChunkID(c1)) {
		t.Error("during the check, chunk 1, asked for after the check began, isn't kept")
	}
}
