package seacast

import (
	"slices"
	"strings"
	"testing"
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
// one peer free, is asked for 6 with RarestAsks, and for 0 off, in the order they waited.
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
		r.n.retryWaiting(g)
		r.written()
		if got := r.asked("B", g); !slices.Equal(got, tc.want) {
			t.Errorf("RarestAsks %v: asked B for %v, want %v", tc.on, got, tc.want)
		}
		if got := append(r.asked("C", g), r.asked("D", g)...); len(got) != 0 {
			t.Errorf("RarestAsks %v: asked C and D for %v while busy", tc.on, got)
		}
	}
}

// TestRarestAsksTies: indices offered by as many peers keep the order drawn, among more indices
// than a sort takes by insertion: B, busy, offers 16 indices, of which C offered the odd ones;
// with RarestAsks the even ones, offered by B alone, go first, in index order, then the odd ones.
func TestRarestAsksTies(t *testing.T) {
	g := rigGroup(1)
	r, _ := rarestRig(t, true, "B", "C")
	r.count = 16
	var all, odd, even []uint32
	for i := range uint32(16) {
		all = append(all, i)
		if i%2 == 1 {
			odd = append(odd, i)
			r.n.offers.Add("C", g, i)
		} else {
			even = append(even, i)
		}
		r.n.offers.Add("B", g, i)
	}
	idx := slices.Clone(all)
	r.n.rarestFirst(g, idx)
	if want := append(even, odd...); !slices.Equal(idx, want) {
		t.Errorf("ordered %v, want %v", idx, want)
	}
	r.n.cfg.RarestAsks = false
	idx = slices.Clone(all)
	r.n.rarestFirst(g, idx)
	if !slices.Equal(idx, all) {
		t.Errorf("off: ordered %v, want %v", idx, all)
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
