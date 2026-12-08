package seacast

import (
	"slices"
	"testing"
	"time"
)

// The push phase and the start delay (Config.PushPhase and Config.StartDelay; seacast-rs's
// push_phase and start_delay, EIP-8529's PUSH_PHASE and REQUEST_DELAY). Each expected value was
// written from seacast-rs 93308e55c1 (push.rs's pushes, pull.rs's on_offer and deferred_offers,
// groups.rs's first_chunk and known_at) before the code ran.

// TestPushPhaseForward: p sends chunk 0 of g, the node's first, and then chunk 1 wait later, to a
// relay at R_NODE 2 linked to p, q and s. Within the phase each chunk is pushed to q and s; from the
// phase's end on (now - first >= PushPhase) chunk 1 is offered to them, and counted. Zero bounds
// nothing. seacast-rs's own test has the same four rows, at its phase of zero by RNodes instead.
func TestPushPhaseForward(t *testing.T) {
	g := rigGroup(1)
	push0, push1, offer1 := "g/0", "g/1", "offer:g[1]"
	for _, tc := range []struct {
		phase, wait time.Duration
		second      string
		over        int
	}{
		{0, 100 * time.Second, push1, 0},
		{500 * time.Millisecond, 400 * time.Millisecond, push1, 0},
		{500 * time.Millisecond, 500 * time.Millisecond, offer1, 1},
		{500 * time.Millisecond, 600 * time.Millisecond, offer1, 1},
	} {
		counts := map[string]int{}
		r := fwdRig(t, Config{PushPhase: tc.phase, Counted: func(c Counter) { counts[CounterName(c)]++ }}, 2)
		r.frame("p", rigChunk(g, 0))
		for _, p := range []string{"q", "s"} {
			if got := chunksTo(r, p, g); !slices.Equal(got, []string{push0}) {
				t.Errorf("phase %v: %s got %q for the first chunk, want %q", tc.phase, p, got, push0)
			}
		}
		r.drain("p", nil)
		r.now = r.now.Add(tc.wait)
		r.frame("p", rigChunk(g, 1))
		for _, p := range []string{"q", "s"} {
			if got := chunksTo(r, p, g); !slices.Equal(got, []string{tc.second}) {
				t.Errorf("phase %v, chunk 1 %v after: %s got %q, want %q", tc.phase, tc.wait, p, got, tc.second)
			}
		}
		if counts["PushPhaseOver"] != tc.over {
			t.Errorf("phase %v, wait %v: PushPhaseOver %d, want %d", tc.phase, tc.wait, counts["PushPhaseOver"], tc.over)
		}
	}
}

// TestPushPhaseBeyond: on a host mesh with D beyond the budget, S's chunk 0 is pushed to D; its chunk
// 1, past the phase, is pushed to nobody: B, in the pool, is offered it, and D, outside the pool, is
// sent nothing of it.
func TestPushPhaseBeyond(t *testing.T) {
	g := rigGroup(1)
	r, h := beyondRig(t)
	r.n.cfg.PushPhase = 500 * time.Millisecond
	h.beyond = []string{"D"}
	r.frame("S", rigChunk(g, 0))
	if got := chunksTo(r, "D", g); !slices.Equal(got, []string{"g/0"}) {
		t.Fatalf("within the phase D got %q, want g/0", got)
	}
	r.drain("B", nil)
	r.now = r.now.Add(600 * time.Millisecond)
	r.frame("S", rigChunk(g, 1))
	want := map[string][]string{"B": {"offer:g[1]"}, "D": nil}
	for _, p := range []string{"B", "D"} {
		if got := chunksTo(r, p, g); !slices.Equal(got, want[p]) {
			t.Errorf("past the phase %s got %q, want %q", p, got, want[p])
		}
	}
}

// TestPushPhaseRebuilt: column 3 decodes from p's cells 0 and 1, which came at t0. With PushRebuilt
// and a phase of 500 ms, q and r get the rebuilt cells 2 and 3 when the decode ends within the phase,
// and nothing when it ends past it.
func TestPushPhaseRebuilt(t *testing.T) {
	gc := testColumn()
	for _, tc := range []struct {
		at   time.Duration
		want []string
	}{{400 * time.Millisecond, []string{"2+repair", "3+repair"}}, {600 * time.Millisecond, nil}} {
		h := repairRig(t, true, false)
		h.n.cfg.PushPhase = 500 * time.Millisecond
		h.frame("p", Have{Group: gc, Bits: bitsOf(0, 1)})
		h.frame("p", rigCell(gc, 0), rigCell(gc, 1))
		for _, p := range []string{"p", "q", "r"} {
			h.drain(p, nil)
		}
		h.now = h.now.Add(tc.at)
		h.finish(0)
		for _, p := range []string{"q", "r"} {
			if got := repairPushes(h.nodeRig, p, gc); !slices.Equal(got, tc.want) {
				t.Errorf("decoded %v after the first cell: %s got %q, want %q", tc.at, p, got, tc.want)
			}
		}
	}
}

// startRig is a node that asks on offers, with the start delay d, linked to B, C and D, its groups of
// eight indices complete at all of them. It counts the rules by name, and traces each ask's reason.
func startRig(t *testing.T, d time.Duration, cfg Config) (*nodeRig, map[string]int, *[]AskWhy) {
	counts := map[string]int{}
	var whys []AskWhy
	cfg.AskOnOffer, cfg.Retry, cfg.Window, cfg.RetrySlack, cfg.Promise = true, true, 200*time.Millisecond,
		50*time.Millisecond, time.Second
	cfg.StartDelay = d
	cfg.Counted = func(c Counter) { counts[CounterName(c)]++ }
	cfg.Trace = func(e TraceEvent[string]) {
		if e.Kind == TraceAsk {
			whys = append(whys, e.Why)
		}
	}
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(64, nil) }, "B", "C", "D")
	return r, counts, &whys
}

// TestStartDelayOffer: B offers indices 0 to 2 at t0, the node's first word of g. With a delay of
// 100 ms nothing is asked then, nor 99 ms on; at 100 ms each index is asked of B, for the start,
// once. With no delay they are asked at once, for the offer.
func TestStartDelayOffer(t *testing.T) {
	g := rigGroup(1)
	r, counts, whys := startRig(t, 100*time.Millisecond, Config{})
	r.frame("B", Have{Group: g, Bits: bitsOf(0, 1, 2), Offer: true})
	if got := r.asked("B", g); len(got) != 0 {
		t.Fatalf("asked B for %v at t0, within the delay", got)
	}
	if counts["StartDeferred"] != 1 {
		t.Errorf("StartDeferred %d, want 1", counts["StartDeferred"])
	}
	r.advance(99 * time.Millisecond)
	if got := r.asked("B", g); len(got) != 0 {
		t.Fatalf("asked B for %v at 99 ms", got)
	}
	r.advance(time.Millisecond)
	if got := r.asked("B", g); !slices.Equal(got, []string{"0", "1", "2"}) {
		t.Fatalf("at 100 ms asked B for %v, want 0, 1 and 2", got)
	}
	if counts["StartEnded"] != 1 || !slices.Equal(*whys, []AskWhy{AskWhyStart, AskWhyStart, AskWhyStart}) {
		t.Errorf("StartEnded %d, reasons %v; want 1, and start for each", counts["StartEnded"], *whys)
	}
	if !slices.Contains(r.timers, TimerStart) {
		t.Errorf("timers armed %v, want a start timer", r.timers)
	}

	r0, counts0, whys0 := startRig(t, 0, Config{})
	r0.frame("B", Have{Group: g, Bits: bitsOf(0, 1, 2), Offer: true})
	if got := r0.asked("B", g); !slices.Equal(got, []string{"0", "1", "2"}) {
		t.Fatalf("without a delay asked B for %v at t0, want 0, 1 and 2", got)
	}
	if counts0["StartDeferred"] != 0 || slices.Contains(*whys0, AskWhyStart) || slices.Contains(r0.timers, TimerStart) {
		t.Errorf("without a delay: StartDeferred %d, reasons %v, timers %v", counts0["StartDeferred"], *whys0, r0.timers)
	}
}

// TestStartDelayKnownAt: known_at is the node's first word of g, kept. A chunk from B at t0 starts
// it, so C's offer at 60 ms is asked at 100 ms; a second offer, D's at 80 ms, moves nothing, and arms
// no second timer. An offer that names only an index the node holds (C's of 0, at 10 ms) is no word
// of g and defers nothing.
func TestStartDelayKnownAt(t *testing.T) {
	g := rigGroup(1)
	r, counts, _ := startRig(t, 100*time.Millisecond, Config{})
	r.frame("B", rigChunk(g, 0))
	r.advance(10 * time.Millisecond)
	r.frame("C", Have{Group: g, Bits: bitsOf(0), Offer: true})
	if counts["StartDeferred"] != 0 {
		t.Errorf("an offer of a chunk held: StartDeferred %d, want 0", counts["StartDeferred"])
	}
	r.advance(50 * time.Millisecond)
	r.frame("C", Have{Group: g, Bits: bitsOf(1), Offer: true})
	r.advance(20 * time.Millisecond)
	r.frame("D", Have{Group: g, Bits: bitsOf(2), Offer: true})
	if got := append(r.asked("C", g), r.asked("D", g)...); len(got) != 0 {
		t.Fatalf("asked %v at 80 ms", got)
	}
	r.advance(20 * time.Millisecond)
	if c, d := r.asked("C", g), r.asked("D", g); !slices.Equal(c, []string{"1"}) || !slices.Equal(d, []string{"2"}) {
		t.Fatalf("at 100 ms asked C for %v and D for %v, want 1 and 2", c, d)
	}
	if counts["StartDeferred"] != 2 || counts["StartEnded"] != 1 {
		t.Errorf("StartDeferred %d and StartEnded %d, want 2 and 1", counts["StartDeferred"], counts["StartEnded"])
	}
}

// TestStartDelayRetry: the retry asks nothing while the delay runs. B's chunk at t0 starts it and arms
// no timer; C's offer of 1, recorded as it, is retried at 10 ms: nothing is asked, the start timer is
// armed, and C is asked for 1 at 100 ms.
func TestStartDelayRetry(t *testing.T) {
	g := rigGroup(1)
	r, _, whys := startRig(t, 100*time.Millisecond, Config{})
	r.frame("B", rigChunk(g, 0))
	if slices.Contains(r.timers, TimerStart) {
		t.Fatalf("a chunk armed a start timer: %v", r.timers)
	}
	r.advance(10 * time.Millisecond)
	r.n.addOffer("C", g, 1)
	r.n.retry(g, 1)
	if got := r.asked("C", g); len(got) != 0 {
		t.Fatalf("the retry asked C for %v within the delay", got)
	}
	if !slices.Contains(r.timers, TimerStart) {
		t.Fatalf("the retry within the delay armed %v, want a start timer", r.timers)
	}
	r.advance(90 * time.Millisecond)
	if got := r.asked("C", g); !slices.Equal(got, []string{"1"}) || !slices.Equal(*whys, []AskWhy{AskWhyStart}) {
		t.Fatalf("at 100 ms asked C for %v with reasons %v, want 1 for the start", got, *whys)
	}
}

// TestStartDelayGate: B offers 0 and 1 at t0 while the gate is shut. If the gate opens at 50 ms, its
// ledger waits, and both are asked at 100 ms. If it is still shut at 100 ms, nothing is asked then,
// and the gate's opening at 150 ms asks both (GroupKnown opens it: the end of the delay met it).
func TestStartDelayGate(t *testing.T) {
	g := rigGroup(1)
	r, _, _ := startRig(t, 100*time.Millisecond, Config{})
	r.gateShut = true
	r.frame("B", Have{Group: g, Bits: bitsOf(0, 1), Offer: true})
	r.advance(50 * time.Millisecond)
	r.gateShut = false
	r.n.BlockInstalled(r.now, g.Key(), g)
	if got := r.asked("B", g); len(got) != 0 {
		t.Fatalf("the gate's opening at 50 ms asked B for %v", got)
	}
	r.advance(50 * time.Millisecond)
	if got := r.asked("B", g); !slices.Equal(got, []string{"0", "1"}) {
		t.Fatalf("at 100 ms asked B for %v, want 0 and 1", got)
	}

	r, counts, whys := startRig(t, 100*time.Millisecond, Config{})
	r.gateShut = true
	r.frame("B", Have{Group: g, Bits: bitsOf(0, 1), Offer: true})
	r.advance(100 * time.Millisecond)
	if got := r.asked("B", g); len(got) != 0 || counts["StartEnded"] != 0 {
		t.Fatalf("at 100 ms, the gate shut: asked B for %v, StartEnded %d", got, counts["StartEnded"])
	}
	r.advance(50 * time.Millisecond)
	r.gateShut = false
	r.n.GroupKnown(r.now, g)
	if got := r.asked("B", g); !slices.Equal(got, []string{"0", "1"}) ||
		!slices.Equal(*whys, []AskWhy{AskWhyGate, AskWhyGate}) {
		t.Fatalf("the gate's opening at 150 ms asked B for %v with reasons %v, want 0 and 1 for the gate", got, *whys)
	}
}

// TestStartDelayStopPull: C offers 4 to 7 of g, at K = 4 of 8, at t0, deferred. At 10 ms B's chunks 0
// to 3 complete g, so its pull stops; D's offer of 5 at 20 ms is deferred all the same, before the
// stopped pull's check, as seacast-rs's deferred_offers. At 100 ms the delay's end asks nothing, of C
// or anyone.
func TestStartDelayStopPull(t *testing.T) {
	g := rigGroup(1)
	r, counts, _ := startRig(t, 100*time.Millisecond, Config{})
	r.threshold = 4
	r.frame("C", Have{Group: g, Bits: bitsOf(4, 5, 6, 7), Offer: true})
	r.advance(10 * time.Millisecond)
	r.frame("B", rigChunk(g, 0), rigChunk(g, 1), rigChunk(g, 2), rigChunk(g, 3))
	r.advance(10 * time.Millisecond)
	r.frame("D", Have{Group: g, Bits: bitsOf(5), Offer: true})
	if counts["StartDeferred"] != 2 || counts["StopPullDeclined"] != 0 {
		t.Errorf("StartDeferred %d and StopPullDeclined %d, want 2 and 0", counts["StartDeferred"],
			counts["StopPullDeclined"])
	}
	r.advance(80 * time.Millisecond)
	if c, d := r.asked("C", g), r.asked("D", g); len(c)+len(d) != 0 || counts["StartEnded"] != 0 {
		t.Errorf("at 100 ms, g complete: asked C %v and D %v, StartEnded %d", c, d, counts["StartEnded"])
	}
}

// TestStartDelayRarest: within the delay B offers 0 to 3, C 0 and 1, and D 0, in that order; one ask
// per peer. At its end, with AskRarest, the ledger goes 2, 3 (B's alone), 1, 0: B is asked for 2, 3
// waits, C is asked for 1 and D for 0 (the rig's draw keeps the order; TestStartDelayDraw changes
// it). With AskAsListed, it goes in index order, with no draw: B for 0, C for 1, and 2 and 3 wait.
func TestStartDelayRarest(t *testing.T) {
	g := rigGroup(1)
	for _, tc := range []struct {
		on      bool
		b, c, d []string
	}{{true, []string{"2"}, []string{"1"}, []string{"0"}}, {false, []string{"0"}, []string{"1"}, nil}} {
		r, _, _ := startRig(t, 100*time.Millisecond, Config{OneAskPerPeer: true, AskOrder: askOrder(tc.on)})
		r.frame("B", Have{Group: g, Bits: bitsOf(0, 1, 2, 3), Offer: true})
		r.frame("C", Have{Group: g, Bits: bitsOf(0, 1), Offer: true})
		r.frame("D", Have{Group: g, Bits: bitsOf(0), Offer: true})
		r.advance(100 * time.Millisecond)
		b, c, d := r.asked("B", g), r.asked("C", g), r.asked("D", g)
		if !slices.Equal(b, tc.b) || !slices.Equal(c, tc.c) || !slices.Equal(d, tc.d) {
			t.Errorf("AskRarest %v: asked B %v, C %v, D %v; want %v, %v, %v", tc.on, b, c, d, tc.b, tc.c, tc.d)
		}
	}
}

// TestPhaseExpiry: what the push phase and the start delay keep of g goes at its expiry at 50 ms, and
// the start timer armed before asks nothing. g comes back, its tombstone gone, with C's offer at
// 60 ms: its new start delay runs to 160 ms, which the old timer, at 100 ms, neither ends nor counts.
func TestPhaseExpiry(t *testing.T) {
	g := rigGroup(1)
	r, counts, _ := startRig(t, 100*time.Millisecond, Config{PushPhase: time.Second})
	r.frame("B", rigChunk(g, 0))
	r.frame("C", Have{Group: g, Bits: bitsOf(1), Offer: true})
	if _, ok := r.n.firstChunk[g]; !ok || !r.n.startArmed[g] {
		t.Fatalf("before the expiry: first chunk %v, start armed %v", r.n.firstChunk, r.n.startArmed)
	}
	if _, ok := r.n.knownAt[g]; !ok {
		t.Fatalf("before the expiry: known_at %v", r.n.knownAt)
	}
	r.advance(50 * time.Millisecond)
	r.n.Expire(r.now, g)
	if len(r.n.firstChunk)+len(r.n.knownAt)+len(r.n.startArmed) != 0 {
		t.Fatalf("after the expiry: first chunk %v, known_at %v, start armed %v", r.n.firstChunk, r.n.knownAt,
			r.n.startArmed)
	}
	r.n.forgetTombstone(g)
	r.advance(10 * time.Millisecond)
	r.frame("C", Have{Group: g, Bits: bitsOf(1), Offer: true})
	r.advance(40 * time.Millisecond)
	if got := r.asked("C", g); len(got) != 0 || counts["StartEnded"] != 0 {
		t.Fatalf("at 100 ms, after the expiry: asked C for %v, StartEnded %d", got, counts["StartEnded"])
	}
	r.advance(60 * time.Millisecond)
	if got := r.asked("C", g); !slices.Equal(got, []string{"1"}) || counts["StartEnded"] != 1 {
		t.Fatalf("at 160 ms, g's new lifetime: asked C for %v, StartEnded %d; want 1, and 1", got, counts["StartEnded"])
	}
}

// TestStartDelayProbeOffer: g is complete at t0, so its pull stopped, and a's claim has the node probe
// a for 7, at once: the probe is not delayed. c's offer of 7 at t0, within the delay, is deferred and
// not asked, though the probe exempts 7 from the stopped pull (seacast-rs's deferred_offers comes
// before gated), and the delay's end at 100 ms asks nothing, the pull stopped. Without the delay c is
// asked for 7 at its offer (TestNodeProbeCellOffer).
func TestStartDelayProbeOffer(t *testing.T) {
	pr := newProbeRig(t, Config{AskOnOffer: true, StartDelay: 100 * time.Millisecond}, 2*time.Second)
	pr.claim("a")
	probed := false
	for _, it := range pr.writes("a") {
		if it.Ask != nil && isProbe(it) && it.Ask.Ask.Cell == (Projection{pr.g, 7}) {
			probed = true
		}
	}
	if !probed {
		t.Fatal("a's claim: no probe of 7 at once")
	}
	var b Bits
	b.Set(7)
	pr.frame("c", Have{Group: pr.g, Bits: b, Offer: true})
	plain := func() []EntryItem {
		var out []EntryItem
		for _, it := range pr.writes("c") {
			if it.Ask != nil && !isProbe(it) {
				out = append(out, it)
			}
		}
		return out
	}
	if got := plain(); len(got) != 0 {
		t.Fatalf("c's offer of the probed index within the delay: asked %v", got)
	}
	if !pr.n.offers.Offered("c", pr.g, 7) {
		t.Fatal("c's offer of the probed index within the delay is not in the offer table")
	}
	pr.at(100 * time.Millisecond)
	if got := plain(); len(got) != 0 {
		t.Fatalf("the delay's end, the pull stopped: asked c %v", got)
	}
}

// TestStartDelayAskCap: with the ask cap at K = 2 and no headroom, B offers 0 to 3 within the delay.
// At its end the first asks keep to the cap, as on_offer's would: B is asked for 0 and 1, and 2 and
// 3 are held back for the cap's take-up.
func TestStartDelayAskCap(t *testing.T) {
	g := rigGroup(1)
	r, counts, _ := startRig(t, 100*time.Millisecond, Config{AskCap: true})
	r.threshold = 2
	r.frame("B", Have{Group: g, Bits: bitsOf(0, 1, 2, 3), Offer: true})
	r.advance(100 * time.Millisecond)
	if got := r.asked("B", g); !slices.Equal(got, []string{"0", "1"}) || counts["AskCapHeld"] != 2 {
		t.Fatalf("at 100 ms asked B for %v, AskCapHeld %d; want 0 and 1, and 2", got, counts["AskCapHeld"])
	}
}

// TestStartDelayKnown: the host's Known at t0 is known_at(g), as seacast-rs's open: B's offer at
// 150 ms, past the delay, is asked at once. Known of an expired group records nothing.
func TestStartDelayKnown(t *testing.T) {
	g, h := rigGroup(1), rigGroup(2)
	r, counts, whys := startRig(t, 100*time.Millisecond, Config{})
	r.n.Known(r.now, g)
	r.advance(150 * time.Millisecond)
	r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
	if got := r.asked("B", g); !slices.Equal(got, []string{"0"}) || counts["StartDeferred"] != 0 ||
		!slices.Equal(*whys, []AskWhy{AskWhyOffer}) {
		t.Fatalf("B's offer at 150 ms: asked %v, StartDeferred %d, reasons %v; want 0 at once, for the offer",
			got, counts["StartDeferred"], *whys)
	}
	r.n.Expire(r.now, h)
	r.n.Known(r.now, h)
	if _, ok := r.n.knownAt[h]; ok {
		t.Error("Known of an expired group recorded its known_at")
	}
}

// TestStartDelayTie: with no room for a kept copy (PendingPerPeer 0), C's chunk 1 of g at t0 meets
// its gate shut and leaves C's tie alone, which is known_at(g). The gate's opening at 50 ms turns the
// tie into C's offer, which waits; at 100 ms C is asked for 1, for the start.
func TestStartDelayTie(t *testing.T) {
	g := rigGroup(1)
	r, counts, _ := startRig(t, 100*time.Millisecond, Config{})
	r.gateShut = true
	c1 := rigChunk(g, 1)
	if adm, _ := r.n.Admit(r.now, r.n.ends["C"], c1, r.ChunkID(c1)); adm != AdmitTiedOnly {
		t.Fatalf("chunk 1 with its gate shut: %v, want tied only", adm)
	}
	r.advance(50 * time.Millisecond)
	r.gateShut = false
	if work := r.n.GroupKnown(r.now, g); work.Token != (GateToken{}) {
		t.Fatalf("the gate's opening: token %v, want none, no copy kept", work.Token)
	}
	if got := r.asked("C", g); len(got) != 0 {
		t.Fatalf("the gate's opening at 50 ms asked C for %v, within the delay", got)
	}
	r.advance(50 * time.Millisecond)
	if got := r.asked("C", g); !slices.Equal(got, []string{"1"}) || counts["StartEnded"] != 1 {
		t.Fatalf("at 100 ms asked C for %v, StartEnded %d; want 1, and 1", got, counts["StartEnded"])
	}
}

// TestStartDelayOpening: B offers 0 and 1 of g at t0, its gate shut: deferred. C's copy of 0 at 10 ms
// is kept for the host (PendingPerPeer 1). The gate opens at 90 ms and hands the host that copy; at
// 100 ms, the opening still in progress, the delay's end asks nothing. With the copy resumed and the
// opening finished at 110 ms, its release asks B for 1, the chunk not held.
func TestStartDelayOpening(t *testing.T) {
	g := rigGroup(1)
	r, counts, _ := startRig(t, 100*time.Millisecond, Config{PendingPerPeer: 1})
	r.gateShut = true
	r.frame("B", Have{Group: g, Bits: bitsOf(0, 1), Offer: true})
	r.advance(10 * time.Millisecond)
	c0 := rigChunk(g, 0)
	if adm, _ := r.n.Admit(r.now, r.n.ends["C"], c0, r.ChunkID(c0)); adm != AdmitKept {
		t.Fatalf("C's chunk 0 with its gate shut: %v, want kept", adm)
	}
	r.advance(80 * time.Millisecond)
	r.gateShut = false
	work := r.n.GroupKnown(r.now, g)
	if len(work.Copies) != 1 {
		t.Fatalf("the gate's opening handed back %d copies, want C's", len(work.Copies))
	}
	r.advance(10 * time.Millisecond)
	if got := r.asked("B", g); len(got) != 0 || counts["StartEnded"] != 0 {
		t.Fatalf("at 100 ms, the opening in progress: asked B for %v, StartEnded %d", got, counts["StartEnded"])
	}
	r.advance(10 * time.Millisecond)
	for _, k := range work.Copies {
		if r.n.PreDeliver(r.now, k.Attempt, k.Chunk) {
			r.n.Delivered(r.now, k.Attempt, k.Chunk)
		}
	}
	r.n.FinishGate(r.now, work.Token)
	if got := r.asked("B", g); !slices.Equal(got, []string{"1"}) {
		t.Fatalf("the opening finished at 110 ms: asked B for %v, want 1", got)
	}
}

// TestStartDelayIdleKnown: with no live window, B offers g, h and k at t0, and h's chunk 0 comes; C
// offers k at 20 s. At 30 s B's offers have lapsed and the sweep takes them: known_at(g) goes, as
// nothing of g is held or offered any more, but h's stays (a chunk held), and so does k's (C still
// offers it).
func TestStartDelayIdleKnown(t *testing.T) {
	g, h, k := rigGroup(1), rigGroup(2), rigGroup(3)
	r, _, _ := startRig(t, 100*time.Millisecond, Config{HostHeartbeat: true, OfferTTL: 30 * time.Second})
	r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true}, Have{Group: h, Bits: bitsOf(1), Offer: true},
		Have{Group: k, Bits: bitsOf(0), Offer: true})
	r.frame("B", rigChunk(h, 0))
	r.advance(20 * time.Second)
	r.frame("C", Have{Group: k, Bits: bitsOf(0), Offer: true})
	r.advance(10 * time.Second)
	r.n.Heartbeat(r.now, BeatSweep)
	_, hasG := r.n.knownAt[g]
	_, hasH := r.n.knownAt[h]
	_, hasK := r.n.knownAt[k]
	if hasG || !hasH || !hasK {
		t.Errorf("after the sweep at 30 s: known_at of g %v, h %v, k %v; want false, true, true", hasG, hasH, hasK)
	}

	// Within the delay: B's offer of g at t0 lapses (OfferTTL 50 ms) while g's start timer waits, so
	// the sweep at 60 ms keeps known_at(g), and C's offer at 70 ms is asked at 100 ms, not at 170 ms.
	r, _, _ = startRig(t, 100*time.Millisecond, Config{HostHeartbeat: true, OfferTTL: 50 * time.Millisecond})
	r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
	r.advance(60 * time.Millisecond)
	r.n.Heartbeat(r.now, BeatSweep)
	r.advance(10 * time.Millisecond)
	r.frame("C", Have{Group: g, Bits: bitsOf(1), Offer: true})
	r.advance(30 * time.Millisecond)
	if got := r.asked("C", g); !slices.Equal(got, []string{"1"}) {
		t.Errorf("at 100 ms asked C for %v, want 1: the sweep within the delay keeps known_at", got)
	}
}

// TestStartDelayRetryShutGate: a retry that meets g's gate shut records no known_at(g), as
// seacast-rs's retry_offer, which returns there, records none: a retry is no word of g. B offers
// chunk 0 of g at t0, and the delay's end asks B for it at 100 ms. The gate shuts at 150 ms, and the
// sweep at 160 ms takes B's lapsed offer (OfferTTL 150 ms) and known_at(g) with it. Chunk 0's retry,
// one window after its ask, meets the gate shut. The gate opens at 400 ms, and C's offer of chunk 1
// at 460 ms is the node's first word of g since the sweep: the delay starts again, and C is asked at
// 560 ms, not before, not even at 559 ms.
func TestStartDelayRetryShutGate(t *testing.T) {
	g := rigGroup(1)
	r, counts, _ := startRig(t, 100*time.Millisecond, Config{HostHeartbeat: true, OfferTTL: 150 * time.Millisecond})
	r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
	r.advance(100 * time.Millisecond)
	if got := r.asked("B", g); !slices.Equal(got, []string{"0"}) {
		t.Fatalf("at 100 ms asked B for %v, want 0, for the start", got)
	}
	r.advance(50 * time.Millisecond)
	r.gateShut = true
	r.advance(10 * time.Millisecond)
	r.n.Heartbeat(r.now, BeatSweep)
	if _, ok := r.n.knownAt[g]; ok {
		t.Fatal("the sweep at 160 ms kept known_at(g)")
	}
	retries := counts["Retry"] // the sweep's own count, if any: the timer's retry comes after it
	r.advance(240 * time.Millisecond)
	if counts["Retry"] == retries {
		t.Fatal("chunk 0's retry timer didn't run between the sweep and 400 ms")
	}
	if got := r.asked("B", g); len(got) != 0 {
		t.Fatalf("the retry at the shut gate asked B for %v, want nothing", got)
	}
	r.gateShut = false
	r.n.GroupKnown(r.now, g)
	r.advance(60 * time.Millisecond)
	r.frame("C", Have{Group: g, Bits: bitsOf(1), Offer: true})
	if got := r.asked("C", g); len(got) != 0 {
		t.Fatalf("C's offer at 460 ms was asked at once (%v): the retry at the shut gate recorded known_at(g)", got)
	}
	r.advance(99 * time.Millisecond)
	if got := r.asked("C", g); len(got) != 0 {
		t.Fatalf("at 559 ms asked C for %v, want nothing: the delay runs to 560 ms", got)
	}
	r.advance(time.Millisecond)
	if got := r.asked("C", g); !slices.Equal(got, []string{"1"}) {
		t.Fatalf("at 560 ms asked C for %v, want 1, for the start", got)
	}
}

// TestStartDelayLastResortShutGate: as TestStartDelayRetryShutGate, for the last resort, whose timer
// meets g's gate shut and records no known_at(g) either. B offers chunk 0 of g at t0, and the delay's
// end asks B for it at 100 ms. B's promise (1 s) breaks, B is parked, and a retry arms the last
// resort. The gate shuts, and the sweep at 1.6 s takes B's offer (OfferTTL 1.5 s) and known_at(g),
// but not the last resort's arm. Its timer then meets the gate shut, and asks nobody. The gate opens,
// and C's offer of chunk 1, 150 ms later, is the node's first word of g since the sweep: the delay
// starts again, and C is asked 100 ms after its offer, not before.
func TestStartDelayLastResortShutGate(t *testing.T) {
	g := rigGroup(1)
	r, counts, _ := startRig(t, 100*time.Millisecond, Config{HostHeartbeat: true, OfferTTL: 1500 * time.Millisecond,
		LastResort: true, ParkTTL: 30 * time.Second})
	start := r.now
	r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
	r.advance(100 * time.Millisecond)
	if got := r.asked("B", g); !slices.Equal(got, []string{"0"}) {
		t.Fatalf("at 100 ms asked B for %v, want 0, for the start", got)
	}
	for r.n.lastResorts.Armed(g, 0) == 0 && r.now.Sub(start) < 1500*time.Millisecond {
		r.advance(10 * time.Millisecond)
	}
	if r.n.lastResorts.Armed(g, 0) == 0 || !r.n.promises.Parked("B", g, r.now) {
		t.Fatalf("at %v: the last resort armed %v, B parked %v; want both before B's offer lapses at 1.5 s",
			r.now.Sub(start), r.n.lastResorts.Armed(g, 0) != 0, r.n.promises.Parked("B", g, r.now))
	}
	r.gateShut = true
	r.advance(start.Add(1600 * time.Millisecond).Sub(r.now))
	r.n.Heartbeat(r.now, BeatSweep)
	if _, ok := r.n.knownAt[g]; ok {
		t.Fatal("the sweep at 1.6 s kept known_at(g)")
	}
	if r.n.lastResorts.Armed(g, 0) == 0 {
		t.Fatal("the sweep at 1.6 s took the last resort's arm")
	}
	fired := counts["AskParked"]
	for r.n.lastResorts.Armed(g, 0) != 0 && r.now.Sub(start) < 5*time.Second {
		r.advance(10 * time.Millisecond)
	}
	if counts["AskParked"] == fired {
		t.Fatalf("the last resort's timer didn't fire by %v", r.now.Sub(start))
	}
	if got := r.asked("B", g); len(got) != 0 {
		t.Fatalf("the last resort at the shut gate asked B for %v, want nothing", got)
	}
	r.gateShut = false
	r.n.GroupKnown(r.now, g)
	r.advance(150 * time.Millisecond)
	r.frame("C", Have{Group: g, Bits: bitsOf(1), Offer: true})
	if got := r.asked("C", g); len(got) != 0 {
		t.Fatalf("C's offer was asked at once (%v): the last resort at the shut gate recorded known_at(g)", got)
	}
	r.advance(99 * time.Millisecond)
	if got := r.asked("C", g); len(got) != 0 {
		t.Fatalf("99 ms after C's offer, asked C for %v, want nothing: the delay runs 100 ms", got)
	}
	r.advance(time.Millisecond)
	if got := r.asked("C", g); !slices.Equal(got, []string{"1"}) {
		t.Fatalf("100 ms after C's offer, asked C for %v, want 1, for the start", got)
	}
}

// TestStartDelayDraw: with AskRarest the delay's end asks the ledger in the order the node draws,
// the rarest first: B alone offers 0 to 3 within the delay, and with each draw 0 the ledger 0, 1,
// 2, 3 goes 1, 2, 3, 0, in three draws; the draw comes before the rarest first, as seacast-rs's
// shuffle before rarest_first. With AskAsListed it draws nothing and goes in index order. With no
// delay the same offer is drawn at once, in three draws, and nothing more is drawn up to 1 s on: a
// node without the delay draws as before.
func TestStartDelayDraw(t *testing.T) {
	g := rigGroup(1)
	want := []string{"1", "2", "3", "0"}
	r, _, _ := startRig(t, 100*time.Millisecond, Config{AskOrder: AskRarest})
	r.drawFirst = true
	r.frame("B", Have{Group: g, Bits: bitsOf(0, 1, 2, 3), Offer: true})
	if r.draws != 0 {
		t.Fatalf("%d draws at the deferred offer, want 0", r.draws)
	}
	r.advance(100 * time.Millisecond)
	if got := r.asked("B", g); !slices.Equal(got, want) || r.draws != 3 {
		t.Fatalf("at 100 ms asked B for %v in %d draws, want %v in 3", got, r.draws, want)
	}

	// Unequal rarity: B offers 0 to 3 and C 0 and 1. The draw takes the ledger to 1, 2, 3, 0, and the
	// rarest first then puts 2 and 3 (B's alone) ahead of 1 and 0, so B is asked for 2, 3, 1, 0.
	// Sorting first and drawing after would ask 3, 0, 1, 2 (2, 3, 0, 1 drawn).
	rU, _, _ := startRig(t, 100*time.Millisecond, Config{AskOrder: AskRarest})
	rU.drawFirst = true
	rU.frame("B", Have{Group: g, Bits: bitsOf(0, 1, 2, 3), Offer: true})
	rU.frame("C", Have{Group: g, Bits: bitsOf(0, 1), Offer: true})
	rU.advance(100 * time.Millisecond)
	if b, c := rU.asked("B", g), rU.asked("C", g); !slices.Equal(b, []string{"2", "3", "1", "0"}) || len(c) != 0 {
		t.Fatalf("unequal rarity: at 100 ms asked B for %v and C for %v, want 2, 3, 1, 0 and none", b, c)
	}

	rOff, _, _ := startRig(t, 100*time.Millisecond, Config{})
	rOff.drawFirst = true
	rOff.frame("B", Have{Group: g, Bits: bitsOf(0, 1, 2, 3), Offer: true})
	rOff.advance(100 * time.Millisecond)
	if got := rOff.asked("B", g); !slices.Equal(got, []string{"0", "1", "2", "3"}) || rOff.draws != 0 {
		t.Fatalf("with AskAsListed, at 100 ms asked B for %v in %d draws, want 0 to 3 in none", got, rOff.draws)
	}

	r0, _, _ := startRig(t, 0, Config{})
	r0.drawFirst = true
	r0.frame("B", Have{Group: g, Bits: bitsOf(0, 1, 2, 3), Offer: true})
	if got := r0.asked("B", g); !slices.Equal(got, want) || r0.draws != 3 {
		t.Fatalf("without a delay asked B for %v in %d draws, want %v in 3", got, r0.draws, want)
	}
	r0.advance(time.Second)
	if r0.draws != 3 {
		t.Errorf("without a delay, %d draws by 1 s, want the offer's 3", r0.draws)
	}
}

// phaseCellRig is cellRig's node (the cell types, forwarding on the columns, four indices per group,
// complete at one; links p and q) with cfg's other options.
func phaseCellRig(t *testing.T, cfg Config) *nodeRig {
	cfg.Duties, cfg.RNode = map[TypeID]Duty{TypeColumn: DutyForward, TypeRow: DutyNone}, 2
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "p", "q")
	r.types, r.cells, r.count, r.threshold = []TypeID{TypeColumn, TypeRow}, true, 4, 1
	return r
}

// TestStartDelayTwinTie: both gates shut, p's cell 3 of row 1 is kept for the host (PendingPerPeer 1),
// and q's copy of it as cell 1 of column 3, the same chunk, is tied to the kept one and meets no gate
// of its own: the tie is known_at of the column, as meetGate is of the row.
func TestStartDelayTwinTie(t *testing.T) {
	r := phaseCellRig(t, Config{StartDelay: 100 * time.Millisecond, PendingPerPeer: 1})
	r.gateShut = true
	var key [32]byte
	key[0] = 7
	gc, gr := NewGroupID(TypeColumn, key, 3), NewGroupID(TypeRow, key, 1)
	row := rigCell(gr, 3)
	if adm, _ := r.n.Admit(r.now, r.n.ends["p"], row, r.ChunkID(row)); adm != AdmitKept {
		t.Fatalf("p's row cell with its gate shut: %v, want kept", adm)
	}
	col := rigCell(gc, 1)
	if adm, _ := r.n.Admit(r.now, r.n.ends["q"], col, r.ChunkID(col)); adm != AdmitTiedOnly {
		t.Fatalf("q's column twin: %v, want tied only", adm)
	}
	_, hasR := r.n.knownAt[gr]
	_, hasC := r.n.knownAt[gc]
	if !hasR || !hasC {
		t.Errorf("known_at of the row %v, of the column %v; want both", hasR, hasC)
	}
}

// TestStartDelayKnownPassed: with a live window of 2 slots, the host's Known of g, placed at slot 10,
// is known_at(g) at slot 10, with no traffic of g, so the node never registered it. known_at(g) stays
// at slot 11 and goes at slot 12, when the window passes g's slot. h, which neither the type nor the
// registry places, keeps its known_at.
func TestStartDelayKnownPassed(t *testing.T) {
	g, h := rigGroup(1), rigGroup(2)
	r := newNodeRig(t, Config{Duty: DutyForward, RNode: 2, LiveWindow: 2, StartDelay: 100 * time.Millisecond},
		func() Queue { return NewQueue(64, nil) }, "B", "C")
	r.slots = map[GroupID]uint64{g: 10}
	r.n.AdvanceSlot(r.now, 10)
	r.n.Known(r.now, g)
	r.n.Known(r.now, h)
	if _, ok := r.n.regSlot[g]; ok {
		t.Fatal("Known registered g")
	}
	for _, tc := range []struct {
		slot uint64
		g    bool
	}{{10, true}, {11, true}, {12, false}} {
		r.n.AdvanceSlot(r.now, tc.slot)
		_, hasG := r.n.knownAt[g]
		_, hasH := r.n.knownAt[h]
		if hasG != tc.g || !hasH {
			t.Errorf("slot %d: known_at of g %v, of h %v; want %v, true", tc.slot, hasG, hasH, tc.g)
		}
	}
}

// TestPushPhaseRowPassed: with a live window of 2 slots and both groups placed at slot 10, p's cell
// 1 of column 3 is the node's first chunk of the column and, through its projection, of row 1, which
// the node registers as it stores it. Both first-chunk times stay at slot 11 and go at slot 12, with
// the groups' expiry.
func TestPushPhaseRowPassed(t *testing.T) {
	r := phaseCellRig(t, Config{PushPhase: time.Second, LiveWindow: 2})
	var key [32]byte
	key[0] = 7
	gc, gr := NewGroupID(TypeColumn, key, 3), NewGroupID(TypeRow, key, 1)
	r.slots = map[GroupID]uint64{gc: 10, gr: 10}
	r.n.AdvanceSlot(r.now, 10)
	r.frame("p", rigCell(gc, 1))
	if _, ok := r.n.regSlot[gr]; !ok {
		t.Fatal("the row was not registered")
	}
	for _, tc := range []struct {
		slot uint64
		has  bool
	}{{10, true}, {11, true}, {12, false}} {
		r.n.AdvanceSlot(r.now, tc.slot)
		_, hasC := r.n.firstChunk[gc]
		_, hasR := r.n.firstChunk[gr]
		if hasC != tc.has || hasR != tc.has {
			t.Errorf("slot %d: first chunk of the column %v, of the row %v; want %v", tc.slot, hasC, hasR, tc.has)
		}
	}
}

// TestPhaseNegative: NewNode refuses a negative push phase or start delay.
func TestPhaseNegative(t *testing.T) {
	for _, cfg := range []Config{{PushPhase: -1}, {StartDelay: -1}} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("NewNode took %+v", cfg)
				}
			}()
			newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) })
		}()
	}
}
