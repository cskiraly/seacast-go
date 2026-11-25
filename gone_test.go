package seacast

import (
	"testing"
	"time"
)

// TestPeerGone: p and q each have a holding of A, a push of A, an offer of A1, a try (p of A1, q of
// A2), a place in the last resort's count of A1 (p alone in A2's), an open promise of A1 and an
// IHAVE frame; p has asked one IHAVE id besides, a park for B, and a tie to A1 (q to A2). p's
// connection closes: all of p's goes but its park, and so do A2's count, left empty, and A1's tries,
// left empty; q's all stays, and A1's time asked too, so another ask of it waits for the window.
func TestPeerGone(t *testing.T) {
	at := time.Unix(100, 0)
	s := PeerState[string]{Holdings: PeerHoldings[string]{}, Pushes: Pushes[string]{}, Offers: &Offers[string]{},
		Asks: &Asks[string]{}, LastResorts: &LastResorts[string]{}, Promises: &Promises[string]{},
		IHave: &IHaveLimits[string]{}, Ties: &Ties[string]{}}
	for _, p := range []string{"p", "q"} {
		s.Holdings.Entry(p, tieA).Bits.Set(1)
		s.Pushes.Entry(p, tieA)
		s.Offers.Add(p, tieA, 1)
		s.Promises.Open(tieA, 1, p, at)
		s.IHave.Frame(p)
	}
	s.Asks.MayAsk(tieA, 1, "p", at, time.Second)
	s.Asks.MayAsk(tieA, 2, "q", at, time.Second)
	s.LastResorts.asked = map[chunkKey]map[string]bool{{tieA, 1}: {"p": true, "q": true}, {tieA, 2}: {"p": true}}
	s.IHave.Ask("p")
	s.Promises.Open(tieB, 0, "p", at)
	s.Promises.Due(tieB, 0, "p", at, at.Add(time.Second), 10*time.Second)
	tieAll(t, s.Ties, newFakeTieEnv(), "p A 1", "q A 2")
	PeerGone(s, "p")
	now := at.Add(500 * time.Millisecond)
	if s.Holdings.Of("p", tieA) != nil || s.Pushes.Of("p", tieA) != nil || s.Holdings.Of("q", tieA) == nil ||
		s.Pushes.Of("q", tieA) == nil {
		t.Fatalf("holdings %v, pushes %v; want q's alone", s.Holdings, s.Pushes)
	}
	if s.Offers.Offered("p", tieA, 1) || !s.Offers.Offered("q", tieA, 1) || len(s.Offers.List(tieA, 1)) != 1 {
		t.Fatalf("offers of A1: p %v, q %v, list %q; want false, true, [q]", s.Offers.Offered("p", tieA, 1),
			s.Offers.Offered("q", tieA, 1), s.Offers.List(tieA, 1))
	}
	_, p1 := s.Asks.Tried(tieA, 1, "p")
	_, q2 := s.Asks.Tried(tieA, 2, "q")
	_, a1 := s.Asks.tried[chunkKey{tieA, 1}]
	if p1 || !q2 || a1 || s.Asks.MayAsk(tieA, 1, "r", now, time.Second) {
		t.Fatalf("tried: p of A1 %v, q of A2 %v, A1's kept %v; A1 asked again within the window; want false, "+
			"true, false, and no ask", p1, q2, a1)
	}
	_, a2 := s.LastResorts.asked[chunkKey{tieA, 2}]
	if s.LastResorts.Asked(tieA, 1, "p") || !s.LastResorts.Asked(tieA, 1, "q") || a2 {
		t.Fatalf("last resort's counts %v; want q's of A1 alone", s.LastResorts.asked)
	}
	if s.Promises.Promised("p", tieA, 1) || !s.Promises.Promised("q", tieA, 1) || !s.Promises.Parked("p", tieB, now) {
		t.Fatalf("promises of A1: p %v, q %v; p parked for B %v; want false, true, true",
			s.Promises.Promised("p", tieA, 1), s.Promises.Promised("q", tieA, 1), s.Promises.Parked("p", tieB, now))
	}
	if s.IHave.Over("p", 0, 1) || !s.IHave.Over("q", 0, 1) {
		t.Fatalf("IHAVE counts: p over %v, q over %v; want false, true", s.IHave.Over("p", 0, 1), s.IHave.Over("q", 0, 1))
	}
	if s.Ties.Tied("p", tieA, 1) || !s.Ties.Tied("q", tieA, 2) || len(s.Ties.slot) != 1 {
		t.Fatalf("ties %v, slots %v; want q's alone", s.Ties.tied, s.Ties.slot)
	}
}
