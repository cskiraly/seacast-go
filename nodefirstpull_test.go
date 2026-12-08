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
// while one is under check (Verify defers, and offers, retries and last resorts wait for the gate),
// and again once the check ends, before HeaderValidated opens the gate. These tests run the core
// that way.

// firstPullRig is a node that runs the aggregates alone (LoneType 3, without relations), linked to B
// and C, whose type the rig's gate controls: open while no header is known, as the package will
// leave it. oneAsk asks a peer for one chunk of a group at a time (EIP-8529's MAX_REQUESTS_PER_PEER).
// set, where given, changes the config before the node is made.
func firstPullRig(t *testing.T, oneAsk bool, set ...func(*Config)) (*nodeRig, GroupID, map[GroupID]string) {
	const aggregates TypeID = 3
	cfg := Config{LoneType: aggregates, AskOnOffer: true, Retry: true, Window: 200 * time.Millisecond,
		Promise: 400 * time.Millisecond, Heartbeat: time.Second, PendingPerPeer: 4, OneAskPerPeer: oneAsk}
	for _, f := range set {
		f(&cfg)
	}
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

// asksIn is the asks among a peer's written entries, each entry's items taken one by one (describe
// joins them with spaces): what the node asked of the peer, without the announcements of what it
// came to hold, also where one entry carries both.
func asksIn(got []string) string {
	var asks []string
	for _, e := range got {
		for _, f := range strings.Fields(e) {
			if strings.HasPrefix(f, "ask:") {
				asks = append(asks, f)
			}
		}
	}
	return strings.Join(asks, " ")
}

// TestNodeFirstPullAsksIn: asksIn finds an ask that shares its entry with an answer or a claim,
// before them or after, and nothing in entries without one.
func TestNodeFirstPullAsksIn(t *testing.T) {
	for _, c := range []struct {
		got  []string
		want string
	}{
		{[]string{"g/0:answer ask:g/1"}, "ask:g/1"},
		{[]string{"have:g[0] ask:g/1", "ask:g/2 have:g[1]"}, "ask:g/1 ask:g/2"},
		{[]string{"ask:g/0 ask:g/1"}, "ask:g/0 ask:g/1"},
		{[]string{"g/0:answer", "have:g[0]"}, ""},
		{nil, ""},
	} {
		if got := asksIn(c.got); got != c.want {
			t.Errorf("asksIn(%q) = %q, want %q", c.got, got, c.want)
		}
	}
}

// TestNodeFirstPullOneAskDuringCheck: with one ask per peer, B offers chunks 0 to 3 of g with no
// header known, and the node asks B for chunk 0 and holds the rest back. g's header is under check
// when chunk 0 comes: Verify defers it, and its arrival frees B. The take-up asks B for nothing
// during the check, as the retries don't (seacast.md §4.2: nothing is asked for before it can be
// authenticated), and the heartbeat's take-up doesn't either. The gate's opening then asks B for
// chunk 1, one chunk per peer, and chunk 1's arrival frees B for chunk 2.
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
	if got := r.drain("B", names); len(got) != 0 {
		t.Fatalf("chunk 0 kept during the check; written to B %q, want nothing", got)
	}
	r.advance(2 * time.Second) // two heartbeats, and every retry's timer
	if got := r.drain("B", names); len(got) != 0 {
		t.Fatalf("2 s into the check; written to B %q, want nothing", got)
	}

	r.gateShut = false
	r.n.HeaderValidated(r.now, g.Key())
	r.written()
	if !r.n.mine.Held(g, 0) {
		t.Fatal("chunk 0 isn't held after the opening")
	}
	if got := r.drain("B", names); asksIn(got) != "ask:g/1" || !slices.Contains(got, "have:g[0]") {
		t.Fatalf("the gate opened; written to B %q, want chunk 0's claim and the ask of chunk 1", got)
	}
	r.frame("B", c1)
	if !r.n.mine.Held(g, 1) {
		t.Fatal("chunk 1 isn't held")
	}
	if got := r.drain("B", names); asksIn(got) != "ask:g/2" {
		t.Fatalf("chunk 1 came; written to B %q, want the take-up's ask of chunk 2", got)
	}
}

// TestNodeFirstPullRetryDuringCheck: B offers chunks 0 and 1 of g with no header known, and the node
// asks B for both; C's offer of chunk 1 comes within the ask's window, and the node asks C for
// nothing. g's header is under check when B's chunk 0 comes, and B sends no chunk 1. The retry of
// chunk 1, due one window after its ask, finds the gate shut and asks nobody, though C is free (B's
// promise still runs). The gate's opening asks C for it.
func TestNodeFirstPullRetryDuringCheck(t *testing.T) {
	r, g, names := firstPullRig(t, false)
	r.frame("B", Have{Group: g, Bits: bitsOf(0, 1), Offer: true})
	if got := strings.Join(r.drain("B", names), " | "); got != "ask:g/0 ask:g/1" {
		t.Fatalf("B offered g[0 1] with no header known; written to B %q, want the two asks", got)
	}
	r.frame("C", Have{Group: g, Bits: bitsOf(1), Offer: true})
	if got := r.drain("C", names); len(got) != 0 {
		t.Fatalf("C offered g[1] within its ask's window; written to C %q, want nothing", got)
	}
	r.gateShut = true // the header that comes with chunk 0 is under check
	r.frame("B", rigChunk(g, 0))
	r.advance(300 * time.Millisecond) // chunk 1's retry was due at 200 ms; B's promise runs to 400 ms
	for _, p := range []string{"B", "C"} {
		if got := r.drain(p, names); len(got) != 0 {
			t.Fatalf("chunk 1's retry during the check; written to %s %q, want nothing", p, got)
		}
	}

	r.gateShut = false
	r.n.HeaderValidated(r.now, g.Key())
	r.written()
	if got := r.drain("C", names); asksIn(got) != "ask:g/1" || !slices.Contains(got, "have:g[0]") {
		t.Fatalf("the gate opened; written to C %q, want chunk 0's claim and the ask of chunk 1", got)
	}
	if got := r.drain("B", names); asksIn(got) != "" || !slices.Contains(got, "have:g[0]") {
		t.Fatalf("the gate opened; written to B %q, want chunk 0's claim and no ask: its promise of chunk 1 runs", got)
	}
}

// TestNodeFirstPullRetryMeetsGate: B offers chunks 0 and 1 of g with no header known, the node asks
// B for both, and C offers chunk 1 within the window. Then g's gate shuts with nothing of g arriving,
// so only the retries meet it. GroupKnown opens a gate only if something met it closed: it opens
// this one, and the opening asks C for chunk 1. Where g's shape comes while the gate is still shut,
// that GroupKnown opens nothing and keeps the mark, so the one after the gate opened still opens it.
func TestNodeFirstPullRetryMeetsGate(t *testing.T) {
	for _, early := range []bool{false, true} {
		r, g, names := firstPullRig(t, false)
		r.frame("B", Have{Group: g, Bits: bitsOf(0, 1), Offer: true})
		if got := strings.Join(r.drain("B", names), " | "); got != "ask:g/0 ask:g/1" {
			t.Fatalf("B offered g[0 1] with no header known; written to B %q, want the two asks", got)
		}
		r.frame("C", Have{Group: g, Bits: bitsOf(1), Offer: true})
		r.drain("C", names)
		r.gateShut = true
		r.advance(300 * time.Millisecond) // the retries were due at 200 ms; B's promises run to 400 ms
		for _, p := range []string{"B", "C"} {
			if got := r.drain(p, names); len(got) != 0 {
				t.Fatalf("the retries at the closed gate; written to %s %q, want nothing", p, got)
			}
		}
		if early {
			r.n.GroupKnown(r.now, g)
			r.written()
			for _, p := range []string{"B", "C"} {
				if got := r.drain(p, names); len(got) != 0 {
					t.Fatalf("GroupKnown with the gate still shut; written to %s %q, want nothing", p, got)
				}
			}
		}
		r.gateShut = false
		r.n.GroupKnown(r.now, g)
		r.written()
		if got := strings.Join(r.drain("C", names), " | "); got != "ask:g/1" {
			t.Fatalf("GroupKnown after the retries met the gate (an earlier one at the shut gate: %v); written to C %q, want the ask of chunk 1",
				early, got)
		}
	}
}

// TestNodeFirstPullLastResortDuringCheck: with the last resort on and a park of 30 s, B offers chunk 0
// of g with no header known, the node asks B, and B sends nothing: its promise breaks and parks it,
// and the retry finds every announcer parked and arms the last resort, PROMISE on. Then a header of
// g is under check (one that came with another peer's chunk). The last resort's timer fires during
// the check and asks nobody. The gate's opening retries chunk 0, which arms the last resort again,
// and that asks B. The opening is HeaderValidated, which retries the ledger of every group offered
// under its root, or GroupKnown, which opens only a gate something met closed: here the last resort
// alone met it.
func TestNodeFirstPullLastResortDuringCheck(t *testing.T) {
	for _, known := range []bool{false, true} {
		r, g, names := firstPullRig(t, false, func(c *Config) { c.ParkTTL, c.LastResort = 30*time.Second, true })
		r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
		if got := strings.Join(r.drain("B", names), " | "); got != "ask:g/0" {
			t.Fatalf("B offered g[0] with no header known; written to B %q, want the ask", got)
		}
		r.advance(500 * time.Millisecond) // the promise breaks at 400 ms, and the retry arms the last resort
		if !r.n.promises.Parked("B", g, r.now) || r.n.lastResorts.Armed(g, 0) == 0 {
			t.Fatalf("at 500 ms: B parked %v, the last resort armed %v; want both",
				r.n.promises.Parked("B", g, r.now), r.n.lastResorts.Armed(g, 0) != 0)
		}
		if got := r.drain("B", names); len(got) != 0 {
			t.Fatalf("at 500 ms; written to B %q, want nothing", got)
		}
		r.gateShut = true
		r.advance(500 * time.Millisecond) // the last resort's timer fires at 800 ms
		if got := r.drain("B", names); len(got) != 0 {
			t.Fatalf("the last resort during the check; written to B %q, want nothing", got)
		}
		if r.n.lastResorts.Armed(g, 0) != 0 {
			t.Fatal("the last resort is still armed after its timer fired at the closed gate")
		}

		r.gateShut = false
		opening := "HeaderValidated"
		if known {
			opening = "GroupKnown"
			r.n.GroupKnown(r.now, g)
		} else {
			r.n.HeaderValidated(r.now, g.Key())
		}
		r.written()
		if r.n.lastResorts.Armed(g, 0) == 0 {
			t.Fatalf("the gate's opening (%s) didn't arm the last resort again", opening)
		}
		r.advance(500 * time.Millisecond)
		if got := r.drain("B", names); asksIn(got) != "ask:g/0" {
			t.Fatalf("the last resort after the opening (%s); written to B %q, want the ask of chunk 0", opening, got)
		}
	}
}
