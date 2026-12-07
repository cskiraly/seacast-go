package seacast

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestAckByHolding: the node holds chunk 0 under its first id. A copy under a second id is ignored,
// and a copy under a third is rejected. Later copies of the second id are acknowledged with
// AckByHolding, the index being held, and not without it; the third's never are.
func TestAckByHolding(t *testing.T) {
	g := rigGroup(1)
	for _, on := range []bool{false, true} {
		r := newNodeRig(t, Config{Duty: DutyForward, AckByHolding: on}, func() Queue { return NewQueue(64, nil) }, "p", "q")
		r.frame("p", rigChunk(g, 0))
		other := func(s string) (Chunk, Attempt[string]) {
			c := rigChunk(g, 0)
			c.Data = []byte(s)
			_, a := r.n.Admit(r.now, r.n.ends["q"], c, r.ChunkID(c))
			return c, a
		}
		ignored, ai := other("chunk 0, ignored")
		r.n.Validated(r.now, ai, ignored, ObservedIgnore)
		rejected, ar := other("chunk 0, rejected")
		r.n.Validated(r.now, ar, rejected, ObservedReject)
		want := map[bool]Dup{false: DupUnacked, true: DupAcked}[on]
		if d := r.n.Duplicate(r.now, ai, ignored); d != want {
			t.Errorf("AckByHolding %v: a later copy of the ignored id: %v, want %v", on, d, want)
		}
		if d := r.n.Duplicate(r.now, ar, rejected); d != DupUnacked {
			t.Errorf("AckByHolding %v: a later copy of the rejected id: %v, want unacked", on, d)
		}
	}
}

// firstOfferEnv is offerEnv with OutstandingBeforeParked.
type firstOfferEnv struct{ *fakeOfferEnv }

func (firstOfferEnv) outstandingFirst() bool { return true }

// TestOutstandingBeforeParked: a parked peer offers 1 and 2, and an ask of 2 to it is open. Each
// index arms the last resort, but with OutstandingBeforeParked 2 is passed over first and arms none.
func TestOutstandingBeforeParked(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{5}, 0)
	m := Have{Group: g, Bits: bitsOf(1, 2), Offer: true}
	e := &fakeOfferEnv{parked: true, open: []uint32{2}}
	offerCandidates[string](e, "a", m)
	if !slices.Equal(e.lastResort, []uint32{1, 2}) {
		t.Errorf("last resorts %v, want [1 2]", e.lastResort)
	}
	e = &fakeOfferEnv{parked: true, open: []uint32{2}}
	offerCandidates[string](firstOfferEnv{e}, "a", m)
	if !slices.Equal(e.lastResort, []uint32{1}) {
		t.Errorf("last resorts with OutstandingBeforeParked %v, want [1]", e.lastResort)
	}
	for _, on := range []bool{false, true} {
		r := newNodeRig(t, Config{OutstandingBeforeParked: on}, func() Queue { return NewQueue(64, nil) }, "p")
		if got := (nodeOfferEnv[string]{r.n}).outstandingFirst(); got != on {
			t.Errorf("the node's offer env with OutstandingBeforeParked %v says %v", on, got)
		}
	}
}

// TestJoinedByLink: on a host mesh B, linked and not subscribed, asks for chunk 0, which the node
// holds: with JoinedByLink it is served, and without it not.
func TestJoinedByLink(t *testing.T) {
	g := rigGroup(1)
	for _, on := range []bool{false, true} {
		var h *meshHost
		r := newNodeRigWith(t, Config{Duty: DutyForward, JoinedByLink: on},
			func(nr *nodeRig) Host { h = newMeshHost(nr); return h },
			func() Queue { return NewQueue(64, nil) }, "B", "C")
		h.subscribe("C", true)
		r.frame("C", rigChunk(g, 0))
		r.drain("B", nil)
		if got := r.n.joined("B", TypePayload); got != on {
			t.Errorf("JoinedByLink %v: B joined %v", on, got)
		}
		r.frame("B", Want{Group: g, Bits: bitsOf(0)})
		got := chunksTo(r, "B", g)
		if want := map[bool][]string{false: nil, true: {"g/0:answer"}}[on]; !slices.Equal(got, want) {
			t.Errorf("JoinedByLink %v: B got %q, want %q", on, got, want)
		}
	}
}

// TestOfferGroupsPerPeer: at one group per peer, with both groups' gates shut (not yet bound to an
// installed block), B's offer of a second group is not kept until its first group expires, and the
// offer not kept is counted (OfferUnadmitted), the one kept is not.
func TestOfferGroupsPerPeer(t *testing.T) {
	g1, g2 := rigGroup(1), rigGroup(2)
	cfg := askRigCfg()
	cfg.OfferGroupsPerPeer = 1
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(64, nil) }, "B")
	r.gateShut = true
	rules := countRules(r)
	r.n.Known(r.now, g1)
	r.n.Known(r.now, g2)
	r.frame("B", Have{Group: g1, Bits: bitsOf(0), Offer: true})
	r.frame("B", Have{Group: g2, Bits: bitsOf(0), Offer: true})
	if !r.n.offers.Offered("B", g1, 0) || r.n.offers.Offered("B", g2, 0) {
		t.Fatalf("kept: g1 %v, g2 %v; want g1 alone", r.n.offers.Offered("B", g1, 0), r.n.offers.Offered("B", g2, 0))
	}
	if n := rules[nrOfferUnadmitted]; n != 1 {
		t.Fatalf("OfferUnadmitted %d after g2's offer past the bound, want 1", n)
	}
	r.n.Expire(r.now, g1)
	r.frame("B", Have{Group: g2, Bits: bitsOf(0), Offer: true})
	if !r.n.offers.Offered("B", g2, 0) {
		t.Fatal("g2's offer not kept once g1 expired")
	}
	if n := rules[nrOfferUnadmitted]; n != 1 {
		t.Fatalf("OfferUnadmitted %d after g2's offer was kept, want still 1", n)
	}
}

// TestOfferBoundOpenGate: the bound counts only groups whose gate is shut (seacast.md §4.3's
// admitted, with seacast-lite.md §8.2's MAX_PENDING_GROUPS: "Every offer for an admitted group is
// kept"). At one group per peer with every gate open, B's offers of two groups are both kept, g2's
// chunk is asked of B, and nothing is counted as past the bound.
func TestOfferBoundOpenGate(t *testing.T) {
	g1, g2 := rigGroup(1), rigGroup(2)
	cfg := askRigCfg()
	cfg.OfferGroupsPerPeer = 1
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(64, nil) }, "B")
	rules := countRules(r)
	r.n.Known(r.now, g1)
	r.n.Known(r.now, g2)
	r.frame("B", Have{Group: g1, Bits: bitsOf(0), Offer: true})
	r.frame("B", Have{Group: g2, Bits: bitsOf(0), Offer: true})
	if !r.n.offers.Offered("B", g1, 0) || !r.n.offers.Offered("B", g2, 0) {
		t.Fatalf("kept: g1 %v, g2 %v; want both", r.n.offers.Offered("B", g1, 0), r.n.offers.Offered("B", g2, 0))
	}
	if q := r.queued("B"); !strings.Contains(q, "ask:"+string(g2)+"/0") {
		t.Errorf("queued to B: %q, want an ask of g2's chunk 0", q)
	}
	if n := rules[nrOfferUnadmitted]; n != 0 {
		t.Errorf("OfferUnadmitted %d, want 0", n)
	}
}

// TestOfferBoundFreedAtGate: a group stops counting against the bound when its gate opens. At one
// group per peer, B's offer of g1, gate shut, takes the place, and its offer of g2, gate shut too,
// is not kept. Once g1's gate opens, B's next offer of g2 is kept, and g1's offer stays.
func TestOfferBoundFreedAtGate(t *testing.T) {
	g1, g2 := rigGroup(1), rigGroup(2)
	cfg := askRigCfg()
	cfg.OfferGroupsPerPeer = 1
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(64, nil) }, "B")
	r.gateShut, r.gateOpen = true, map[GroupID]bool{}
	rules := countRules(r)
	r.n.Known(r.now, g1)
	r.n.Known(r.now, g2)
	r.frame("B", Have{Group: g1, Bits: bitsOf(0), Offer: true})
	r.frame("B", Have{Group: g2, Bits: bitsOf(0), Offer: true})
	if !r.n.offers.Offered("B", g1, 0) || r.n.offers.Offered("B", g2, 0) {
		t.Fatalf("kept: g1 %v, g2 %v; want g1 alone", r.n.offers.Offered("B", g1, 0), r.n.offers.Offered("B", g2, 0))
	}
	r.gateOpen[g1] = true
	r.frame("B", Have{Group: g2, Bits: bitsOf(0), Offer: true})
	if !r.n.offers.Offered("B", g1, 0) || !r.n.offers.Offered("B", g2, 0) {
		t.Fatalf("after g1's gate opened, kept: g1 %v, g2 %v; want both", r.n.offers.Offered("B", g1, 0), r.n.offers.Offered("B", g2, 0))
	}
	if n := rules[nrOfferUnadmitted]; n != 1 {
		t.Errorf("OfferUnadmitted %d, want 1 (g2's first offer)", n)
	}
}

// TestOfferTTL: B offers chunk 0, and the node asks B, its ask queued; C offers it 25 s later, while
// the ask's window of 60 s runs, so C is not asked. At 30 s B's offer has lapsed: the announcers
// leave B out before the sweep, and the sweep drops B's offer and its ask still queued, and runs the
// retry, once, for the chunk not held. C's offer stays.
func TestOfferTTL(t *testing.T) {
	g := rigGroup(1)
	cfg := askRigCfg()
	cfg.HostHeartbeat, cfg.OfferTTL, cfg.Window = true, 30*time.Second, time.Minute
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(64, nil) }, "B", "C")
	r.n.Known(r.now, g)
	r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
	if q := r.queued("B"); q != "ask:"+string(g)+"/0" {
		t.Fatalf("queued to B after its offer: %q, want its ask", q)
	}
	r.now = r.now.Add(25 * time.Second)
	r.frame("C", Have{Group: g, Bits: bitsOf(0), Offer: true})
	if q := r.queued("C"); q != "" {
		t.Fatalf("queued to C at its offer: %q, want nothing within the ask's window", q)
	}
	r.now = r.now.Add(5 * time.Second)
	r.n.now = r.now // as a node call at 30 s sets it
	if got := (nodeRetryEnv[string]{n: r.n}).Announcers(g, 0); slices.Contains(got, "B") || !slices.Contains(got, "C") {
		t.Errorf("announcers at 30 s %q, want C and not B", got)
	}
	rules := map[nodeRule]int{}
	r.n.hooks.rule = func(nr nodeRule) { rules[nr]++ }
	r.n.Heartbeat(r.now, BeatSweep)
	if rules[nrRetry] != 1 {
		t.Errorf("retries at the sweep: %d, want 1", rules[nrRetry])
	}
	if r.n.offers.Offered("B", g, 0) || !r.n.offers.Offered("C", g, 0) {
		t.Errorf("after the sweep: B's offer %v, C's %v; want C's alone", r.n.offers.Offered("B", g, 0), r.n.offers.Offered("C", g, 0))
	}
	if q := r.queued("B"); q != "" {
		t.Errorf("queued to B after the sweep: %q, want its ask dropped", q)
	}
}

// TestOfferTTLRenew: B's offer at 20 s renews its offers of the group: at 30 s they stay, and at 50 s
// they go.
func TestOfferTTLRenew(t *testing.T) {
	g := rigGroup(1)
	cfg := askRigCfg()
	cfg.HostHeartbeat, cfg.OfferTTL, cfg.Window = true, 30*time.Second, time.Minute
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(64, nil) }, "B")
	r.n.Known(r.now, g)
	r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
	r.now = r.now.Add(20 * time.Second)
	r.frame("B", Have{Group: g, Bits: bitsOf(1), Offer: true})
	r.now = r.now.Add(10 * time.Second)
	r.n.Heartbeat(r.now, BeatSweep)
	if !r.n.offers.Offered("B", g, 0) || !r.n.offers.Offered("B", g, 1) {
		t.Fatal("B's offers swept at 30 s, though renewed at 20 s")
	}
	r.now = r.now.Add(20 * time.Second)
	r.n.Heartbeat(r.now, BeatSweep)
	if r.n.offers.Offered("B", g, 0) || r.n.offers.Offered("B", g, 1) {
		t.Fatal("B's offers kept at 50 s")
	}
}

// TestOnPaceTickSkipHeld: as TestOnPaceTick, where a job whose every chunk the peer holds is passed
// over within the tick: q's first job goes; its second, and c's, c's holding being complete, are
// passed over, and r's goes in the second tick.
func TestOnPaceTickSkipHeld(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{7}, 0)
	t0, hb := time.Unix(10, 0), 700*time.Millisecond
	peers, pushed := peerHoldings[string]{}, pushes[string]{}
	var held, both Bits
	held.Set(0)
	both.Set(0)
	both.Set(1)
	peers.Absorb("q", g, held, false, false, 1)
	peers.Absorb("c", g, Bits{}, false, true, 1) // complete: holds every chunk
	env := fakePaceEnv{fakeGossipEnv: &fakeGossipEnv{}, gone: "x"}
	var pq paceQueue[string]
	pq.Push("x", []groupBits{{g, both}}, t0)
	pq.Push("q", []groupBits{{g, both}}, t0)
	pq.Push("q", []groupBits{{g, held}}, t0)
	pq.Push("c", []groupBits{{g, both}}, t0)
	pq.Push("r", []groupBits{{g, held}}, t0)
	var got []string
	for range 3 {
		env.offers = nil
		ok := onPaceTickSkipHeld(env, &pq, peers, pushed, t0.Add(50*time.Millisecond), hb)
		got = append(got, fmt.Sprintf("%v %q", ok, env.offers))
	}
	if want := []string{`true ["q [1]"]`, `true ["r [0]"]`, `false []`}; !slices.Equal(got, want) {
		t.Fatalf("ticks %q, want %q", got, want)
	}
}

// TestPaceSkipHeldNode: the node's pace tick takes PaceSkipHeld: D's job, all held, is passed over,
// and E's goes in the same tick; without it the tick is spent on D's.
func TestPaceSkipHeldNode(t *testing.T) {
	g := rigGroup(1)
	names := map[GroupID]string{g: "g"}
	for _, on := range []bool{false, true} {
		cfg := beatCfg(true)
		cfg.PacedGossip, cfg.PaceSkipHeld = true, on
		r := beatMeshRig(t, cfg)
		r.frame("B", rigChunk(g, 0))
		r.frame("D", Have{Group: g, Bits: bitsOf(0)})
		for _, p := range beatPeers {
			r.drain(p, names)
		}
		r.n.pace.Push("D", []groupBits{{g, bitsOf(0)}}, r.now)
		r.n.pace.Push("E", []groupBits{{g, bitsOf(0)}}, r.now)
		r.n.Heartbeat(r.now, BeatPace)
		got := r.drain("E", names)
		if want := map[bool]int{false: 0, true: 1}[on]; len(got) != want {
			t.Errorf("PaceSkipHeld %v: E got %q in the tick", on, got)
		}
	}
}

// TestHeldBackRetriedCounted: over the ask limit (MaxIHaveLength 1) B's offer of chunks 0 and 1 is
// asked for one and holds the other back; the next heartbeat's limits retry it, counted once as a
// held-back retry and once as a retry.
func TestHeldBackRetriedCounted(t *testing.T) {
	g := rigGroup(1)
	cfg := askRigCfg()
	cfg.HostHeartbeat, cfg.IHaveLimits, cfg.MaxIHaveMessages, cfg.MaxIHaveLength = true, true, 10, 1
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(64, nil) }, "B")
	r.n.Known(r.now, g)
	rules := map[nodeRule]int{}
	r.n.hooks.rule = func(nr nodeRule) { rules[nr]++ }
	r.frame("B", Have{Group: g, Bits: bitsOf(0, 1), Offer: true})
	if rules[nrHoldBack] != 1 || rules[nrHeldBackRetried] != 0 {
		t.Fatalf("at the offer: held back %d, retried %d; want 1 and 0", rules[nrHoldBack], rules[nrHeldBackRetried])
	}
	r.n.Heartbeat(r.now, BeatLimits)
	if rules[nrHeldBackRetried] != 1 || rules[nrRetry] != 1 {
		t.Errorf("at the heartbeat: held-back retries %d, retries %d; want 1 and 1", rules[nrHeldBackRetried], rules[nrRetry])
	}
}

// TestOutstandingCounted: B offers chunk 0 and is asked, the ask still queued. B's second offer of
// it is passed over, counted once as an ask outstanding; past the window the retry finds the ask
// still outstanding at the chunk's only announcer and is deferred, counted once.
func TestOutstandingCounted(t *testing.T) {
	g := rigGroup(1)
	r := newNodeRig(t, askRigCfg(), func() Queue { return NewQueue(8, nil) }, "B")
	r.n.Known(r.now, g)
	rules := map[nodeRule]int{}
	r.n.hooks.rule = func(nr nodeRule) { rules[nr]++ }
	r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
	if rules[nrAskOutstanding] != 0 || r.queued("B") != "ask:"+string(g)+"/0" {
		t.Fatalf("at the first offer: outstanding %d, queued %q; want 0 and the ask", rules[nrAskOutstanding], r.queued("B"))
	}
	r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
	if rules[nrAskOutstanding] != 1 {
		t.Fatalf("at the second offer: outstanding %d, want 1", rules[nrAskOutstanding])
	}
	r.retryAfterWindow(g, 0)
	if rules[nrRetryDeferred] != 1 || r.queued("B") != "ask:"+string(g)+"/0" {
		t.Errorf("after the window: retries deferred %d, queued %q; want 1 and the one ask", rules[nrRetryDeferred], r.queued("B"))
	}
}

// TestOfferDroppedCounted is drop_offer's counts. At the sweep, B's offer of chunk 0 goes with its
// ask still queued (one ask dropped) or with its ask written (one promise closed). A tie's drop of B's
// offer closes B's open promise, counted alike.
func TestOfferDroppedCounted(t *testing.T) {
	g := rigGroup(1)
	for _, c := range []struct {
		name            string
		write, tie      bool
		dropped, closed int
	}{
		{"sweep, ask queued", false, false, 1, 0},
		{"sweep, ask written", true, false, 0, 1},
		{"tie's drop, ask written", true, true, 0, 1},
	} {
		cfg := askRigCfg()
		cfg.HostHeartbeat, cfg.OfferTTL, cfg.Window = true, 30*time.Second, time.Minute
		r := newNodeRig(t, cfg, func() Queue { return NewQueue(64, nil) }, "B")
		r.n.Known(r.now, g)
		r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
		if c.write {
			b, ok := r.pop("B")
			if !ok {
				t.Fatalf("%s: no ask to write", c.name)
			}
			r.done("B", b)
			if !r.n.promises.Promised("B", g, 0) {
				t.Fatalf("%s: the written ask opened no promise", c.name)
			}
		}
		rules := map[nodeRule]int{}
		r.n.hooks.rule = func(nr nodeRule) { rules[nr]++ }
		if c.tie {
			nodeReleaseEnv[string]{n: r.n}.DropOffer("B", g, 0)
		} else {
			r.now = r.now.Add(30 * time.Second)
			r.n.Heartbeat(r.now, BeatSweep)
		}
		if rules[nrAskDroppedWithOffer] != c.dropped || rules[nrPromiseClosedWithOffer] != c.closed {
			t.Errorf("%s: asks dropped %d, promises closed %d; want %d and %d", c.name,
				rules[nrAskDroppedWithOffer], rules[nrPromiseClosedWithOffer], c.dropped, c.closed)
		}
		if r.n.promises.Promised("B", g, 0) || r.queued("B") != "" {
			t.Errorf("%s: after the drop promised %v, queued %q", c.name, r.n.promises.Promised("B", g, 0), r.queued("B"))
		}
	}
}

// TestStopPullDeclinedCounted: the node holds chunk 0 of g, whose pull then stops; B's offer of chunk
// 1 is declined by stop_pull, counted once, and not asked.
func TestStopPullDeclinedCounted(t *testing.T) {
	g := rigGroup(1)
	r := newNodeRig(t, askRigCfg(), func() Queue { return NewQueue(64, nil) }, "B", "C")
	r.n.Known(r.now, g)
	r.frame("C", rigChunk(g, 0))
	s := r.n.m.Lookup(g)
	if s == nil {
		t.Fatal("no group state after chunk 0")
	}
	s.StopPull = true
	r.drain("B", nil)
	rules := map[nodeRule]int{}
	r.n.hooks.rule = func(nr nodeRule) { rules[nr]++ }
	r.frame("B", Have{Group: g, Bits: bitsOf(1), Offer: true})
	if rules[nrStopPullDeclined] != 1 {
		t.Errorf("declined by stop_pull: %d, want 1", rules[nrStopPullDeclined])
	}
	if q := r.queued("B"); q != "" {
		t.Errorf("queued to B after its offer: %q, want no ask", q)
	}
}
