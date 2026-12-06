package seacast

import (
	"slices"
	"strings"
	"testing"
	"time"
)

// Rarest-first asks (Config.RarestAsks, EIP-8529's Request rule): of the indices of a group the node
// asks for together, those the fewest peers offered go first, ties keeping the order they had. With
// one ask per peer, the order decides which index a free peer is asked for.

// rarestRig is oneRig with RarestAsks set to on.
func rarestRig(t *testing.T, on bool, peers ...string) (*nodeRig, map[string]int) {
	cfg := askRigCfg()
	cfg.OneAskPerPeer = true
	cfg.RarestAsks = on
	return capRig(t, -1, cfg, peers...)
}

// busyOffering gives each of peers a first offer of its own index of g, which it is asked for, and
// then an offer of index 0, which it is busy for, so that 0 is held back with len(peers)
// announcers.
func busyOffering(r *nodeRig, g GroupID, peers ...string) {
	for k, p := range peers {
		r.frame(p, Have{Group: g, Bits: bitsOf(uint32(k + 1)), Offer: true}) // lint:ignore uintcast -- a few peers.
		r.asked(p, g)
		r.frame(p, Have{Group: g, Bits: bitsOf(0), Offer: true})
		if got := r.asked(p, g); len(got) != 0 {
			r.t.Fatalf("asked %s for %v while busy", p, got)
		}
	}
}

// TestRarestAsksOffer: B, C and D offered index 0, held back while each was busy; E offers 0 and 5.
// With RarestAsks E is asked for 5, which only E offered; off, for 0, the first drawn.
func TestRarestAsksOffer(t *testing.T) {
	g := rigGroup(1)
	for _, tc := range []struct {
		on   bool
		want []string
	}{{true, []string{"5"}}, {false, []string{"0"}}} {
		r, _ := rarestRig(t, tc.on, "B", "C", "D", "E")
		r.n.Known(r.now, g)
		busyOffering(r, g, "B", "C", "D")
		r.frame("E", Have{Group: g, Bits: bitsOf(0, 5), Offer: true})
		if got := r.asked("E", g); !slices.Equal(got, tc.want) {
			t.Errorf("RarestAsks %v: asked E for %v, want %v", tc.on, got, tc.want)
		}
	}
}

// TestRarestAsksRefill: B, busy with index 1, offers 0 and 6, both held back; C and D, busy too,
// offer 0. When B's chunk arrives, B is free for one of the indices held back: with RarestAsks 6,
// which only B offered; off, 0, the first held.
func TestRarestAsksRefill(t *testing.T) {
	g := rigGroup(1)
	for _, tc := range []struct {
		on   bool
		want []string
	}{{true, []string{"6"}}, {false, []string{"0"}}} {
		r, _ := rarestRig(t, tc.on, "B", "C", "D")
		r.n.Known(r.now, g)
		r.frame("B", Have{Group: g, Bits: bitsOf(1), Offer: true})
		r.asked("B", g)
		r.frame("B", Have{Group: g, Bits: bitsOf(0, 6), Offer: true})
		r.frame("C", Have{Group: g, Bits: bitsOf(2), Offer: true})
		r.frame("C", Have{Group: g, Bits: bitsOf(0), Offer: true})
		r.frame("D", Have{Group: g, Bits: bitsOf(3), Offer: true})
		r.frame("D", Have{Group: g, Bits: bitsOf(0), Offer: true})
		r.asked("C", g)
		r.asked("D", g)
		if got := r.asked("B", g); len(got) != 0 {
			t.Fatalf("RarestAsks %v: asked B for %v while busy", tc.on, got)
		}
		r.frame("B", rigChunk(g, 1))
		if got := r.asked("B", g); !slices.Equal(got, tc.want) {
			t.Errorf("RarestAsks %v: B came free and was asked for %v, want %v", tc.on, got, tc.want)
		}
	}
}

// TestRarestAsksRetryWaiting: two retries wait for a free announcer, 0 (offered by B, C and D) and
// then 6 (offered by B alone), while C and D are busy. When the waiting retries are asked, B, the
// one peer free, is asked for 6 with RarestAsks, and for 0 off, in the order they waited (takeUp,
// as at a chunk's arrival).
func TestRarestAsksRetryWaiting(t *testing.T) {
	g := rigGroup(1)
	for _, tc := range []struct {
		on   bool
		want []string
	}{{true, []string{"6"}}, {false, []string{"0"}}} {
		r, _ := rarestRig(t, tc.on, "B", "C", "D")
		r.n.Known(r.now, g)
		r.frame("C", Have{Group: g, Bits: bitsOf(2), Offer: true})
		r.frame("D", Have{Group: g, Bits: bitsOf(3), Offer: true})
		r.asked("C", g)
		r.asked("D", g)
		for _, p := range []string{"B", "C", "D"} {
			r.n.offers.Add(p, g, 0)
		}
		r.n.offers.Add("B", g, 6)
		r.n.oneWait = []cappedGroup{{g, []uint32{0, 6}}}
		r.n.takeUp(g)
		r.written()
		if got := r.asked("B", g); !slices.Equal(got, tc.want) {
			t.Errorf("RarestAsks %v: asked B for %v, want %v", tc.on, got, tc.want)
		}
		if got := append(r.asked("C", g), r.asked("D", g)...); len(got) != 0 {
			t.Errorf("RarestAsks %v: asked C and D for %v while busy", tc.on, got)
		}
	}
}

// TestRarestAsksTies: indices offered by as many peers keep the order they had, among more indices
// than a sort takes by insertion, given in descending order so that an index order would show: B
// offered 16 indices, C the odd ones; with RarestAsks the even ones, offered by B alone, go first,
// in the order given, then the odd ones. Both sorts: an offer's (rarestFirst) and the lists'
// (rarestWithin).
func TestRarestAsksTies(t *testing.T) {
	g := rigGroup(1)
	r, _ := rarestRig(t, true, "B", "C")
	r.count = 16
	var all, odd, even []uint32
	for i := uint32(15); ; i-- {
		all = append(all, i)
		if i%2 == 1 {
			odd = append(odd, i)
			r.n.offers.Add("C", g, i)
		} else {
			even = append(even, i)
		}
		r.n.offers.Add("B", g, i)
		if i == 0 {
			break
		}
	}
	want := append(slices.Clone(even), odd...)
	idx := slices.Clone(all)
	r.n.rarestFirst(g, idx)
	if !slices.Equal(idx, want) {
		t.Errorf("rarestFirst: ordered %v, want %v", idx, want)
	}
	keys := make([]chunkKey, len(all))
	for k, i := range all {
		keys[k] = chunkKey{g, i}
	}
	rarestWithin(keys, func(k chunkKey) chunkKey { return k }, r.n.offers.Count)
	for k, c := range keys {
		if c.i != want[k] {
			t.Fatalf("rarestWithin: ordered %v, want %v", keys, want)
		}
	}
	r.n.cfg.RarestAsks = false
	idx = slices.Clone(all)
	r.n.rarestFirst(g, idx)
	if !slices.Equal(idx, all) {
		t.Errorf("off: ordered %v, want %v", idx, all)
	}
}

// TestRarestWithin: items of two groups, interleaved, are ordered within each group, each group's
// items taking the places its items had: g's 5 (offered twice), 3 and 4 (once each) become 3, 4,
// 5 in g's places, and h's 1 (three times) and 0 (never) become 0, 1 in h's.
func TestRarestWithin(t *testing.T) {
	g, h := rigGroup(1), rigGroup(2)
	count := map[chunkKey]int{{g, 5}: 2, {g, 3}: 1, {g, 4}: 1, {h, 1}: 3, {h, 0}: 0}
	xs := []chunkKey{{g, 5}, {h, 1}, {g, 3}, {h, 0}, {g, 4}}
	calls := 0
	rarestWithin(xs, func(k chunkKey) chunkKey { return k }, func(g GroupID, i uint32) int {
		calls++
		return count[chunkKey{g, i}]
	})
	if want := []chunkKey{{g, 3}, {h, 0}, {g, 4}, {h, 1}, {g, 5}}; !slices.Equal(xs, want) {
		t.Errorf("ordered %v, want %v", xs, want)
	}
	if calls != len(xs) {
		t.Errorf("counted %d times, want %d, once a chunk", calls, len(xs))
	}
}

// TestRarestAsksTimeout: B was asked for 0, which C offered too while busy, and offered 6 while busy,
// so 6 is held back. When B's ask of 0 runs its window, B is free: with RarestAsks the retry of 0
// goes with the held-back 6, and B is asked for 6, which only B offered, while the retry waits for
// a free announcer; off, the retry goes first and B is asked for 0 again. Without the offer of 6,
// the retry asks B for 0 with RarestAsks too, an ask not counted as OneAskFreed. Promise is
// Window, as in the WOOF arm, so B's promise of 0 has closed when the retry runs, and B may be
// asked for 0 again.
func TestRarestAsksTimeout(t *testing.T) {
	g := rigGroup(1)
	for _, tc := range []struct {
		on, offer6            bool
		want                  []string
		wait                  []uint32
		held, freed, deferred int
	}{
		{true, true, []string{"6"}, []uint32{0}, 2, 1, 2}, // the retry of 0 waits: deferred twice, as off would
		{false, true, []string{"0"}, nil, 1, 0, 1},        // 6's refill waits for B
		{true, false, []string{"0"}, nil, 0, 0, 0},        // the retry asked: not counted freed
	} {
		r, counts := rarestRig(t, tc.on, "B", "C")
		r.n.cfg.Promise = r.n.cfg.Window
		r.n.Known(r.now, g)
		t0 := r.now
		r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
		if got := r.asked("B", g); !slices.Equal(got, []string{"0"}) {
			t.Fatalf("RarestAsks %v: asked B for %v, want [0]", tc.on, got)
		}
		r.now = t0.Add(100 * time.Millisecond)
		r.frame("C", Have{Group: g, Bits: bitsOf(2), Offer: true})
		r.frame("C", Have{Group: g, Bits: bitsOf(0), Offer: true})
		if tc.offer6 {
			r.frame("B", Have{Group: g, Bits: bitsOf(6), Offer: true})
		}
		if got := r.asked("C", g); !slices.Equal(got, []string{"2"}) {
			t.Fatalf("RarestAsks %v: asked C for %v, want [2]", tc.on, got)
		}
		if got := r.asked("B", g); len(got) != 0 {
			t.Fatalf("RarestAsks %v: asked B for %v while busy", tc.on, got)
		}
		r.advance(t0.Add(r.n.cfg.Window + r.n.cfg.RetrySlack + time.Millisecond).Sub(r.now)) // the retry of 0
		if got := r.asked("B", g); !slices.Equal(got, tc.want) {
			t.Errorf("RarestAsks %v: at the retry asked B for %v, want %v", tc.on, got, tc.want)
		}
		if got := r.asked("C", g); len(got) != 0 {
			t.Errorf("RarestAsks %v: asked C for %v while busy", tc.on, got)
		}
		var want []cappedGroup
		if tc.wait != nil {
			want = []cappedGroup{{g, tc.wait}}
		}
		if !waitingIs(r.n.oneWait, want) {
			t.Errorf("RarestAsks %v, 6 offered %v: waiting %v, want %v", tc.on, tc.offer6, r.n.oneWait, want)
		}
		if counts["Retry"] != 1 || counts["OneAskHeld"] != tc.held || counts["OneAskFreed"] != tc.freed ||
			counts["RetryDeferred"] != tc.deferred {
			t.Errorf("RarestAsks %v, 6 offered %v: Retry %d, want 1; OneAskHeld %d, want %d; OneAskFreed %d, want %d; "+
				"RetryDeferred %d, want %d", tc.on, tc.offer6, counts["Retry"], counts["OneAskHeld"], tc.held,
				counts["OneAskFreed"], tc.freed, counts["RetryDeferred"], tc.deferred)
		}
	}
}

// waitingIs says whether the waiting list l is want, groups and indices in order.
func waitingIs(l, want []cappedGroup) bool {
	return slices.EqualFunc(l, want, func(a, b cappedGroup) bool { return a.g == b.g && slices.Equal(a.idx, b.idx) })
}

// TestRarestAsksRetryDeferred: B, the only announcer of 0, was asked for it, and its promise is open
// when the ask's retry runs (Promise longer than Window + RetrySlack), so the retry waits. Off, the
// retry defers it and the waiting retries defer it again at once; with RarestAsks it is tried once
// and counted the same, RetryDeferred 2, so the counter means the same on and off. When 0 was waiting
// already, both try it twice, and count 2.
func TestRarestAsksRetryDeferred(t *testing.T) {
	g := rigGroup(1)
	for _, tc := range []struct {
		on, waiting bool
	}{{true, false}, {false, false}, {true, true}, {false, true}} {
		r, counts := rarestRig(t, tc.on, "B")
		r.n.Known(r.now, g)
		t0 := r.now
		r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
		if got := r.asked("B", g); !slices.Equal(got, []string{"0"}) {
			t.Fatalf("RarestAsks %v: asked B for %v, want [0]", tc.on, got)
		}
		if tc.waiting {
			r.n.holdIndex(&r.n.oneWait, g, 0)
		}
		r.advance(t0.Add(r.n.cfg.Window + r.n.cfg.RetrySlack + time.Millisecond).Sub(r.now)) // the retry of 0
		if got := r.asked("B", g); len(got) != 0 {
			t.Errorf("RarestAsks %v, waiting %v: asked B for %v with its promise open", tc.on, tc.waiting, got)
		}
		if !waitingIs(r.n.oneWait, []cappedGroup{{g, []uint32{0}}}) {
			t.Errorf("RarestAsks %v, waiting %v: waiting %v, want 0 once", tc.on, tc.waiting, r.n.oneWait)
		}
		if counts["RetryDeferred"] != 2 || counts["OneAskHeld"] != 1 {
			t.Errorf("RarestAsks %v, waiting %v: RetryDeferred %d, want 2; OneAskHeld %d, want 1", tc.on, tc.waiting,
				counts["RetryDeferred"], counts["OneAskHeld"])
		}
	}
}

// TestRarestAsksWaitingAndHeld: a retry of 0 waits for a free announcer (B and C offered it) and 6
// is held back (B alone offered it), while B and C are busy. When B comes free, at its chunk's
// arrival or, its ask's window run, at the heartbeat: with RarestAsks the waiting retry and the
// held-back index go together, and B is asked for 6; off, the waiting retry goes first, and B is
// asked for 0. With RarestAsks and 0 offered by B alone, the two tie, and the waiting retry goes
// first.
func TestRarestAsksWaitingAndHeld(t *testing.T) {
	g := rigGroup(1)
	for _, tc := range []struct {
		name      string
		on, cHas0 bool
		beat      bool
		want      []string
	}{
		{"arrival", true, true, false, []string{"6"}},
		{"arrival, off", false, true, false, []string{"0"}},
		{"heartbeat", true, true, true, []string{"6"}},
		{"heartbeat, off", false, true, true, []string{"0"}},
		{"tie", true, false, false, []string{"0"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, counts := rarestRig(t, tc.on, "B", "C")
			r.n.Known(r.now, g)
			r.frame("B", Have{Group: g, Bits: bitsOf(1), Offer: true})
			r.frame("C", Have{Group: g, Bits: bitsOf(2), Offer: true})
			r.asked("B", g)
			r.asked("C", g)
			r.frame("B", Have{Group: g, Bits: bitsOf(6), Offer: true})
			r.n.offers.Add("B", g, 0)
			if tc.cHas0 {
				r.n.offers.Add("C", g, 0)
			}
			r.n.holdIndex(&r.n.oneWait, g, 0)
			if len(r.n.capped) != 1 || !slices.Equal(r.n.capped[0].idx, []uint32{6}) {
				t.Fatalf("held back %v, want 6", r.n.capped)
			}
			freed := 1
			if tc.beat {
				r.now = r.now.Add(r.n.cfg.Window) // B's ask of 1 has run its window; its retry is not due
				r.n.Heartbeat(r.now, BeatLimits)
				r.written()
				freed = 0
			} else {
				r.frame("B", rigChunk(g, 1))
			}
			if got := r.asked("B", g); !slices.Equal(got, tc.want) {
				t.Errorf("B came free and was asked for %v, want %v", got, tc.want)
			}
			if counts["OneAskFreed"] != freed {
				t.Errorf("OneAskFreed %d, want %d", counts["OneAskFreed"], freed)
			}
		})
	}
}

// TestRarestAsksCapFull: with the ask cap at one more ask, g's held-back indices 0 (offered by B, C
// and D), 6 (by B) and 5 (by B and C) are taken up: with RarestAsks 6 is asked and the cap is full,
// so 5 and then 0 stay held, in the order of the sort; off, 0 is asked, and 6 and 5 stay held.
func TestRarestAsksCapFull(t *testing.T) {
	g := rigGroup(1)
	for _, tc := range []struct {
		on    bool
		asked string
		held  []uint32
	}{{true, "6", []uint32{5, 0}}, {false, "0", []uint32{6, 5}}} {
		cfg := askRigCfg()
		cfg.RarestAsks = tc.on
		r, _ := capRig(t, 0, cfg, "B", "C", "D") // K + h = 4
		r.n.Known(r.now, g)
		for _, i := range []uint32{1, 2, 3} {
			r.n.asks.MayAsk(g, i, "D", r.now, r.n.cfg.Window) // three asks open: room for one
		}
		for _, p := range []string{"B", "C", "D"} {
			r.n.offers.Add(p, g, 0)
		}
		r.n.offers.Add("B", g, 6)
		r.n.offers.Add("B", g, 5)
		r.n.offers.Add("C", g, 5)
		r.n.capped = []cappedGroup{{g, []uint32{0, 6, 5}}}
		r.n.takeUp(g)
		r.written()
		var got []string
		for _, p := range []string{"B", "C", "D"} {
			got = append(got, r.asked(p, g)...)
		}
		if !slices.Equal(got, []string{tc.asked}) {
			t.Errorf("RarestAsks %v: asked %v, want %s", tc.on, got, tc.asked)
		}
		if len(r.n.capped) != 1 || !slices.Equal(r.n.capped[0].idx, tc.held) {
			t.Errorf("RarestAsks %v: held back %v, want %v", tc.on, r.n.capped, tc.held)
		}
	}
}

// TestRarestAsksGateLedger: B offers 0 and 6, and C offers 0, while g's gate is shut. At its
// opening the ledger is retried: with RarestAsks 6, which only B offered, first, so that B is asked
// for 6 and C for 0; off, in index order, so that B is asked for 0 and 6 waits.
func TestRarestAsksGateLedger(t *testing.T) {
	g := rigGroup(1)
	for _, tc := range []struct {
		on         bool
		toB, toC   []string
		ledgerWant []uint32
	}{{true, []string{"6"}, []string{"0"}, []uint32{6, 0}}, {false, []string{"0"}, nil, []uint32{0, 6}}} {
		r, _ := rarestRig(t, tc.on, "B", "C")
		r.gateShut = true
		r.n.Known(r.now, g)
		r.frame("B", Have{Group: g, Bits: bitsOf(0, 6), Offer: true})
		r.frame("C", Have{Group: g, Bits: bitsOf(0), Offer: true})
		if got := append(r.asked("B", g), r.asked("C", g)...); len(got) != 0 {
			t.Fatalf("RarestAsks %v: asked %v with the gate shut", tc.on, got)
		}
		if got := (nodeGateEnv[string]{nodeReleaseEnv[string]{n: r.n}}).Ledger(g); !slices.Equal(got, tc.ledgerWant) {
			t.Errorf("RarestAsks %v: ledger %v, want %v", tc.on, got, tc.ledgerWant)
		}
		r.gateShut = false
		r.n.FinishGate(r.now, r.n.GroupKnown(r.now, g).Token)
		r.written()
		if got := r.asked("B", g); !slices.Equal(got, tc.toB) {
			t.Errorf("RarestAsks %v: asked B for %v, want %v", tc.on, got, tc.toB)
		}
		if got := r.asked("C", g); !slices.Equal(got, tc.toC) {
			t.Errorf("RarestAsks %v: asked C for %v, want %v", tc.on, got, tc.toC)
		}
	}
}

// TestRarestAsksSelectOffers: a host draws B's candidates g/0, h/3 and g/6 in that order, and
// another peer offered g/0 too. With RarestAsks SelectOffers asks g/6 in g's first place, then h/3,
// then g/0; off, in the order drawn. The host's slice is not changed.
func TestRarestAsksSelectOffers(t *testing.T) {
	g, h := rigGroup(1), rigGroup(2)
	for _, on := range []bool{true, false} {
		r, _ := newFTRigAuth(t, 4)
		r.n.cfg.RarestAsks = on
		r.n.offers.Add("X", g, 0)
		fr := r.n.Begin(r.now, r.n.ends["B"])
		fr.OfferLimits(true)
		cg := fr.RecordOffer(Offer{Topic: "seg/col/0", Bitmap: &Have{Group: g, Bits: bitsOf(0, 6), Offer: true}})
		ch := fr.RecordOffer(Offer{Topic: "seg/col/0", Bitmap: &Have{Group: h, Bits: bitsOf(3), Offer: true}})
		if len(cg) != 2 || len(ch) != 1 {
			t.Fatalf("candidates %v and %v", cg, ch)
		}
		drawn := []OfferCandidate{cg[0], ch[0], cg[1]}
		before := slices.Clone(drawn)
		var got []chunkKey
		for _, a := range fr.SelectOffers(nil, drawn) {
			got = append(got, chunkKey{a.Ask.Cell.Group, a.Ask.Cell.Index})
		}
		fr.End(HostParts{})
		want := []chunkKey{{g, 6}, {h, 3}, {g, 0}}
		if !on {
			want = []chunkKey{{g, 0}, {h, 3}, {g, 6}}
		}
		if !slices.Equal(got, want) {
			t.Errorf("RarestAsks %v: asked %v, want %v", on, got, want)
		}
		if !slices.Equal(drawn, before) {
			t.Errorf("RarestAsks %v: the host's candidates changed: %v, were %v", on, drawn, before)
		}
	}
}

// TestRarestAsksHeldBackBeat: with the IHAVE limits at one ask per heartbeat, B, busy with 1 and
// over its limit, offers 0 and then 6, both held back for the heartbeat; C, busy with 3, offered 0
// too. B's chunk 1 arrives, so B is free at the heartbeat: with RarestAsks the held-back 6, which
// only B offered, goes first and B is asked for it; off, in the order held, B is asked for 0.
func TestRarestAsksHeldBackBeat(t *testing.T) {
	g := rigGroup(1)
	for _, tc := range []struct {
		on   bool
		want []string
	}{{true, []string{"6"}}, {false, []string{"0"}}} {
		cfg := askRigCfg()
		cfg.OneAskPerPeer, cfg.RarestAsks = true, tc.on
		cfg.IHaveLimits, cfg.MaxIHaveMessages, cfg.MaxIHaveLength = true, 10, 1
		r, _ := capRig(t, -1, cfg, "B", "C")
		r.n.Known(r.now, g)
		r.frame("C", Have{Group: g, Bits: bitsOf(3), Offer: true})
		r.frame("B", Have{Group: g, Bits: bitsOf(1), Offer: true})
		r.asked("C", g)
		r.asked("B", g)
		r.n.offers.Add("C", g, 0)
		r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
		r.frame("B", Have{Group: g, Bits: bitsOf(6), Offer: true})
		if got := r.n.heldBack.order; !slices.Equal(got, []chunkKey{{g, 0}, {g, 6}}) {
			t.Fatalf("RarestAsks %v: held back %v, want 0 then 6", tc.on, got)
		}
		r.frame("B", rigChunk(g, 1))
		if got := r.asked("B", g); len(got) != 0 {
			t.Fatalf("RarestAsks %v: asked B for %v before the heartbeat", tc.on, got)
		}
		r.n.Heartbeat(r.now, BeatLimits)
		r.written()
		if got := r.asked("B", g); !slices.Equal(got, tc.want) {
			t.Errorf("RarestAsks %v: at the heartbeat asked B for %v, want %v", tc.on, got, tc.want)
		}
	}
}

// TestOffersCount: Count is every peer whose offer of the chunk is kept, beyond a chunk's ordered
// list: B, already in MaxListed lists, offers one more chunk, which C offered too; the chunk's list
// names C alone, and Count is 2. A dropped offer is not counted.
func TestOffersCount(t *testing.T) {
	var o Offers[string]
	g, h := rigGroup(1), rigGroup(2)
	for i := range uint32(MaxListed) {
		o.Add("B", g, i)
	}
	o.Add("C", h, 0)
	o.Add("B", h, 0)
	if l := strings.Join(o.List(h, 0), " "); l != "C" {
		t.Fatalf("h/0's list %q, want C alone", l)
	}
	if n := o.Count(h, 0); n != 2 {
		t.Errorf("Count(h/0) %d, want 2", n)
	}
	o.Drop("C", h, 0)
	if n := o.Count(h, 0); n != 1 {
		t.Errorf("after C's offer dropped: Count(h/0) %d, want 1", n)
	}
	if n := o.Count(h, 1); n != 0 {
		t.Errorf("Count(h/1) %d, want 0", n)
	}
}
