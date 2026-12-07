package seacast

import (
	"testing"
	"time"
)

// TestPromises: a promise opens once per chunk and peer while open; it falls due only as the
// promise it was, and then parks its peer for its group alone, until exactly PARK_TTL after the due
// time; a chunk's arrival closes every promise of it, CloseFrom one peer's, CloseBut every one but a
// peer's, and CloseGroup every promise of the group and of no other.
func TestPromises(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{8}, 0)
	h := NewGroupID(TypePayload, [32]byte{9}, 0)
	t0, ttl := time.Unix(100, 0), 30*time.Second
	t1 := t0.Add(400 * time.Millisecond)
	var s Promises[string]
	check := func(what string, got, want bool) {
		t.Helper()
		if got != want {
			t.Fatalf("%s: %v, want %v", what, got, want)
		}
	}

	check("a's promise of 0 opens", s.Open(g, 0, "a", t0), true)
	check("a's promise of 0 opens again while open", s.Open(g, 0, "a", t0.Add(time.Millisecond)), false)
	check("a promised 0", s.Promised("a", g, 0), true)
	check("b promised 0", s.Promised("b", g, 0), false)
	check("a promised 1", s.Promised("a", g, 1), false)
	check("due as a promise opened at another instant", s.Due(g, 0, "a", t0.Add(time.Millisecond), t1, ttl), false)
	check("a promised 0, after that", s.Promised("a", g, 0), true)
	check("a parked, after that", s.Parked("a", g, t1), false)

	check("due as the promise it was", s.Due(g, 0, "a", t0, t1, ttl), true)
	check("a promised 0, once due", s.Promised("a", g, 0), false)
	check("a parked for g", s.Parked("a", g, t1), true)
	check("a parked for g, the instant before the end", s.Parked("a", g, t1.Add(ttl-time.Nanosecond)), true)
	check("a parked for g, at the end", s.Parked("a", g, t1.Add(ttl)), false)
	check("a parked for h", s.Parked("a", h, t1), false)
	check("b parked for g", s.Parked("b", g, t1), false)
	check("due again", s.Due(g, 0, "a", t0, t1, ttl), false)
	check("a's promise of 0 opens after it fell due", s.Open(g, 0, "a", t1), true)

	s.Open(g, 1, "a", t0)
	s.Open(g, 1, "b", t0)
	s.Close(g, 1)
	check("a promised 1, once it arrived", s.Promised("a", g, 1), false)
	check("b promised 1, once it arrived", s.Promised("b", g, 1), false)
	check("b's closed promise falls due", s.Due(g, 1, "b", t0, t1, ttl), false)
	check("b parked, after that", s.Parked("b", g, t1), false)

	s.Open(g, 2, "a", t0)
	s.Open(g, 2, "b", t0)
	s.CloseFrom(g, 2, "a")
	check("a promised 2, once closed alone", s.Promised("a", g, 2), false)
	check("b promised 2, once a's closed", s.Promised("b", g, 2), true)

	s.Open(g, 4, "a", t0)
	s.Open(g, 4, "b", t0)
	s.CloseBut(g, 4, "a")
	check("b promised 4, once closed but for a", s.Promised("b", g, 4), false)
	check("a promised 4, once closed but for a", s.Promised("a", g, 4), true)
	check("a's promise kept by CloseBut falls due as it was", s.Due(g, 4, "a", t0, t1, ttl), true)
	s.CloseBut(g, 5, "a")
	check("a promised 5, closed but for a with none open", s.Promised("a", g, 5), false)

	s.Open(g, 3, "a", t0)
	s.Open(h, 3, "a", t0)
	check("CloseGroup(g) counts g's chunks with a promise open (0, 2, 3)", s.CloseGroup(g) == 3, true)
	check("b promised 2, once g closed", s.Promised("b", g, 2), false)
	check("a promised 3 of g, once g closed", s.Promised("a", g, 3), false)
	check("a promised 3 of h, once g closed", s.Promised("a", h, 3), true)
	check("a's closed promise of g falls due, past a's park", s.Due(g, 3, "a", t0, t1.Add(ttl), ttl), false)
	check("a parked for g, after that", s.Parked("a", g, t1.Add(ttl)), false)
}

// TestPromisesParkForgetGroupSweep: Park parks as a broken promise does; a group's expiry closes its
// promises and lifts its parks, and nothing of another group; the sweep drops a park at its end and
// not before; ForgetPeer counts the promises it closes.
func TestPromisesParkForgetGroupSweep(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{8}, 0)
	h := NewGroupID(TypePayload, [32]byte{9}, 0)
	t0, ttl := time.Unix(100, 0), 30*time.Second
	var s Promises[string]
	s.Park("a", g, t0.Add(ttl))
	s.Park("a", h, t0.Add(2*ttl))
	if !s.Parked("a", g, t0) || !s.Parked("a", h, t0) || s.Parked("b", g, t0) {
		t.Fatalf("parked: a for g %v, a for h %v, b for g %v; want true, true, false", s.Parked("a", g, t0),
			s.Parked("a", h, t0), s.Parked("b", g, t0))
	}
	s.Open(g, 0, "b", t0)
	s.Open(h, 0, "b", t0)
	s.ForgetGroup(g)
	if s.Parked("a", g, t0) || !s.Parked("a", h, t0) || s.Promised("b", g, 0) || !s.Promised("b", h, 0) {
		t.Fatalf("g expired: a parked for g %v, for h %v; b promised g0 %v, h0 %v; want false, true, false, true",
			s.Parked("a", g, t0), s.Parked("a", h, t0), s.Promised("b", g, 0), s.Promised("b", h, 0))
	}
	s.Park("c", g, t0.Add(ttl))
	s.Sweep(t0.Add(ttl - time.Nanosecond))
	if _, in := s.park["c"][g]; !in {
		t.Fatalf("c's park swept before its end")
	}
	s.Sweep(t0.Add(ttl))
	if _, in := s.park["c"]; in || !s.Parked("a", h, t0.Add(ttl)) {
		t.Fatalf("swept at c's end: c's kept %v, a parked for h %v; want false, true", in, s.Parked("a", h, t0.Add(ttl)))
	}
	s.Open(g, 1, "b", t0)
	s.Open(g, 2, "c", t0)
	if n := s.ForgetPeer("b"); n != 2 || s.Promised("b", h, 0) || !s.Promised("c", g, 2) {
		t.Fatalf("b gone: %d closed, b's h0 %v, c's g2 %v; want 2, false, true", n, s.Promised("b", h, 0), s.Promised("c", g, 2))
	}
}
