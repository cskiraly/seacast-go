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
// to 3 complete g, so its pull stops; D's offer of 5 at 20 ms goes on through on_offer, which declines
// it, and is not deferred. At 100 ms the delay's end asks nothing, of C or anyone.
func TestStartDelayStopPull(t *testing.T) {
	g := rigGroup(1)
	r, counts, _ := startRig(t, 100*time.Millisecond, Config{})
	r.threshold = 4
	r.frame("C", Have{Group: g, Bits: bitsOf(4, 5, 6, 7), Offer: true})
	r.advance(10 * time.Millisecond)
	r.frame("B", rigChunk(g, 0), rigChunk(g, 1), rigChunk(g, 2), rigChunk(g, 3))
	r.advance(10 * time.Millisecond)
	r.frame("D", Have{Group: g, Bits: bitsOf(5), Offer: true})
	if counts["StartDeferred"] != 1 || counts["StopPullDeclined"] != 1 {
		t.Errorf("StartDeferred %d and StopPullDeclined %d, want 1 and 1", counts["StartDeferred"],
			counts["StopPullDeclined"])
	}
	r.advance(80 * time.Millisecond)
	if c, d := r.asked("C", g), r.asked("D", g); len(c)+len(d) != 0 || counts["StartEnded"] != 0 {
		t.Errorf("at 100 ms, g complete: asked C %v and D %v, StartEnded %d", c, d, counts["StartEnded"])
	}
}

// TestStartDelayRarest: within the delay B offers 0 to 3, C 0 and 1, and D 0, in that order; one ask
// per peer. At its end, with RarestAsks, the ledger goes 2, 3 (B's alone), 1, 0: B is asked for 2, 3
// waits, C is asked for 1 and D for 0. Off, it goes in index order: B for 0, C for 1, and 2 and 3
// wait.
func TestStartDelayRarest(t *testing.T) {
	g := rigGroup(1)
	for _, tc := range []struct {
		on      bool
		b, c, d []string
	}{{true, []string{"2"}, []string{"1"}, []string{"0"}}, {false, []string{"0"}, []string{"1"}, nil}} {
		r, _, _ := startRig(t, 100*time.Millisecond, Config{OneAskPerPeer: true, RarestAsks: tc.on})
		r.frame("B", Have{Group: g, Bits: bitsOf(0, 1, 2, 3), Offer: true})
		r.frame("C", Have{Group: g, Bits: bitsOf(0, 1), Offer: true})
		r.frame("D", Have{Group: g, Bits: bitsOf(0), Offer: true})
		r.advance(100 * time.Millisecond)
		b, c, d := r.asked("B", g), r.asked("C", g), r.asked("D", g)
		if !slices.Equal(b, tc.b) || !slices.Equal(c, tc.c) || !slices.Equal(d, tc.d) {
			t.Errorf("RarestAsks %v: asked B %v, C %v, D %v; want %v, %v, %v", tc.on, b, c, d, tc.b, tc.c, tc.d)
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
