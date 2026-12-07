package seacast

import "time"

// The promises and the park (seacast-lite.md §6.1's promises, promise_due, parked and
// close_promises, as seacast.md §4.3 carries them for every object type). An ask written to a peer
// opens a promise, once per chunk and peer while one is open. If nothing closes it within PROMISE,
// the peer is parked for the chunk's group for PARK_TTL: one broken promise is enough. A promise is
// keyed by the chunk, so one key names it whatever form the ask took. The core keeps the promises
// and the park. The write, the timers, what an ask still queued counts for (outstanding), the
// connection's close and dropping parks past their expiry stay the binding's.

// Promises is promises and park. The zero value is ready to use.
type Promises[P comparable] struct {
	open map[chunkKey]map[P]time.Time
	park map[P]map[GroupID]time.Time
}

// Open is the promise of an ask of chunk i of g written to p at now. It opens only while none is
// open to p for the chunk, and says whether it did; the binding then arms Due for PROMISE later,
// with now as its at.
func (s *Promises[P]) Open(g GroupID, i uint32, p P, now time.Time) bool {
	k := chunkKey{g, i}
	if _, in := s.open[k][p]; in {
		return false
	}
	if s.open == nil {
		s.open = map[chunkKey]map[P]time.Time{}
	}
	if s.open[k] == nil {
		s.open[k] = map[P]time.Time{}
	}
	s.open[k][p] = now
	return true
}

// Due is promise_due: p's promise of chunk i of g, opened at at, falls due at now. If it is still
// that promise, it goes and p is parked for g until now + parkTTL, and Due says so. A promise
// closed, or closed and opened again, since does nothing.
func (s *Promises[P]) Due(g GroupID, i uint32, p P, at, now time.Time, parkTTL time.Duration) bool {
	k := chunkKey{g, i}
	if w, in := s.open[k][p]; !in || !w.Equal(at) {
		return false
	}
	s.drop(k, p)
	s.Park(p, g, now.Add(parkTTL))
	return true
}

// Park parks p for g until until, as a broken promise does. Due parks through it; a binding parks
// through it for a promise it keeps itself (seacast.md §4.6's probe).
func (s *Promises[P]) Park(p P, g GroupID, until time.Time) {
	if s.park == nil {
		s.park = map[P]map[GroupID]time.Time{}
	}
	if s.park[p] == nil {
		s.park[p] = map[GroupID]time.Time{}
	}
	s.park[p][g] = until
}

// Promised says whether p's promise of chunk i of g is open: outstanding's part that is the
// promises'.
func (s *Promises[P]) Promised(p P, g GroupID, i uint32) bool {
	_, in := s.open[chunkKey{g, i}][p]
	return in
}

// Parked is parked: whether p is parked for g at now.
func (s *Promises[P]) Parked(p P, g GroupID, now time.Time) bool {
	u, in := s.park[p][g]
	return in && now.Before(u)
}

// Unpark lifts p's park for g (park[p].pop(g)): its tie to the group's root was released (§4.2).
func (s *Promises[P]) Unpark(p P, g GroupID) {
	delete(s.park[p], g)
	if len(s.park[p]) == 0 {
		delete(s.park, p)
	}
}

// Close is close_promises(g, i): chunk i of g arrived, from anyone, and every promise of the chunk
// closes. The rest of close_promises (the offers, Asks.Forget, LastResorts.Forget) is the
// binding's.
func (s *Promises[P]) Close(g GroupID, i uint32) { delete(s.open, chunkKey{g, i}) }

// CloseBut is Close but for p's promise, which stays open: p is the claimant of a probe of the
// chunk still waiting, and only its own copy keeps its promise (seacast.md §4.6's probe_promise).
func (s *Promises[P]) CloseBut(g GroupID, i uint32, p P) {
	k := chunkKey{g, i}
	at, in := s.open[k][p]
	delete(s.open, k)
	if in {
		s.open[k] = map[P]time.Time{p: at}
	}
}

// CloseGroup is close_promises_of_group(g): g was claimed whole or decoded, so nobody owes the
// node a chunk of it, and every promise of the group closes. Nobody is parked for it. It returns how
// many chunks had a promise open.
func (s *Promises[P]) CloseGroup(g GroupID) int {
	n := 0
	for k := range s.open {
		if k.g == g {
			delete(s.open, k)
			n++
		}
	}
	return n
}

// ForgetGroup closes g's promises and lifts its parks: g expired (seacast-lite.md §8.1).
func (s *Promises[P]) ForgetGroup(g GroupID) {
	s.CloseGroup(g)
	for p, byGroup := range s.park {
		delete(byGroup, g)
		if len(byGroup) == 0 {
			delete(s.park, p)
		}
	}
}

// Sweep drops the parks that ended by now (PARK_TTL): Parked already reads them as ended.
func (s *Promises[P]) Sweep(now time.Time) {
	for p, byGroup := range s.park {
		for g, u := range byGroup {
			if !now.Before(u) {
				delete(byGroup, g)
			}
		}
		if len(byGroup) == 0 {
			delete(s.park, p)
		}
	}
}

// ForgetPeer closes every promise of p: its connection closed, and the asks or their answers went
// with it (seacast-lite.md §6.1, §8.1). p's parks stay: they are kept across reconnections. It
// returns how many promises it closed.
func (s *Promises[P]) ForgetPeer(p P) int {
	n := 0
	for k := range s.open {
		if _, in := s.open[k][p]; in {
			n++
		}
		s.drop(k, p)
	}
	return n
}

// CloseFrom is close_promises(g, i, of=p): p alone answered, with a copy that waits (§4.2), or its
// offers of the chunk were dropped. Its promise closes, and nothing else.
func (s *Promises[P]) CloseFrom(g GroupID, i uint32, p P) { s.drop(chunkKey{g, i}, p) }

func (s *Promises[P]) drop(k chunkKey, p P) {
	delete(s.open[k], p)
	if len(s.open[k]) == 0 {
		delete(s.open, k)
	}
}
