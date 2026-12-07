package seacast

import "cmp"

// The deferred store (seacast.md §4.2's defer, over seacast-lite.md §4.2, §8.1 and §8.2). A copy
// whose gate is closed waits under the root it names, in a store bounded by per-peer reservations,
// and its id is pending (pending_ids): another copy of it goes no further than a tie (onChunk).
// Kept or refused, the copy ties its sender (Ties.Tie). The gate's opening resumes the copies that
// waited, before the ties release; a copy whose group expires or whose slot leaves the live window
// goes at the heartbeat (drop_stale_waits), its reservation back. The core keeps the store and
// decides what a defer, a resume and a drop do. Level 1, the gate, the resumed copies' validation
// and the ledger's retry stay the binding's.

// Waiting is one copy kept while its gate is closed: Chunk, from Peer, under ID, naming Slot.
type Waiting[P comparable] struct {
	Peer  P
	Chunk Chunk
	ID    string
	Slot  uint64
}

// Pending is pending, by root, the copies kept in the order they came; pending_ids; and each
// peer's reservations. The zero value is empty.
type Pending[P cmp.Ordered] struct {
	byRoot map[[32]byte][]Waiting[P]
	ids    map[string]struct{}
	of     map[P]int
}

// DeferEnv is what defer reads of the node: a tie's reads, and level 1 again.
type DeferEnv[P cmp.Ordered] interface {
	TieEnv[P]
	// Verify is level 1, T.verify(c, T.header_of(c)): the gate may have opened meanwhile.
	Verify(c Chunk) Verdict
}

// LiveEnv is what drop_stale_waits reads of the node for the copies kept.
type LiveEnv interface {
	// Expired says whether g is past its active lifetime; Live whether slot is in the node's live
	// window (seacast-lite.md §8.1).
	Expired(g GroupID) bool
	Live(slot uint64) bool
}

// Has is pending_ids: whether a copy under mid waits.
func (s *Pending[P]) Has(mid string) bool {
	_, ok := s.ids[mid]
	return ok
}

// Len is the number of copies kept.
func (s *Pending[P]) Len() int { return len(s.ids) }

// Of is the number of copies kept from p: its reservations in use.
func (s *Pending[P]) Of(p P) int {
	return s.of[p]
}

// Defer is defer(p, c): c, under id mid, from p, whose gate was closed at level 1. Where level 1
// answers otherwise now, the gate opened meanwhile, and Defer returns that verdict with again true,
// for the caller's on_validated. Otherwise a group beyond p's unknown groups (Admitted) is ignored,
// neither kept nor tied. Else p is tied (Ties.Tie, within lim.UnknownGroupsPerPeer), and the copy
// is kept where p has a reservation left within lim.PendingPerPeer (0: none). A refused copy is not
// kept, so a later copy is evaluated afresh; p stays tied.
func (s *Pending[P]) Defer(env DeferEnv[P], ties *Ties[P], p P, c Chunk, mid string, lim Limits) (Verdict, bool) {
	if v := env.Verify(c); v != VerdictDefer {
		return v, true
	}
	if !env.Admitted(p, c.Group) {
		return VerdictDefer, false
	}
	ties.Tie(env, p, c, lim.UnknownGroupsPerPeer)
	if s.of[p] >= lim.PendingPerPeer {
		return VerdictDefer, false
	}
	if s.byRoot == nil {
		s.byRoot, s.ids, s.of = map[[32]byte][]Waiting[P]{}, map[string]struct{}{}, map[P]int{}
	}
	root := env.Root(c)
	s.byRoot[root] = append(s.byRoot[root], Waiting[P]{Peer: p, Chunk: c, ID: mid, Slot: env.Slot(c)})
	s.ids[mid] = struct{}{}
	s.of[p]++
	return VerdictDefer, false
}

// Resume is the gate's opening for root's copies (on_block_installed for the payload,
// on_header_validated for cells): the copies of the groups gate selects leave the store, with their
// ids and reservations, and are returned in the order they came, for the caller to resume level 1
// on each (on_validated) before the ties release. The others wait.
func (s *Pending[P]) Resume(root [32]byte, gate func(GroupID) bool) []Waiting[P] {
	var out, stay []Waiting[P]
	for _, w := range s.byRoot[root] {
		if gate(w.Chunk.Group) {
			out = append(out, w)
			s.release(w)
		} else {
			stay = append(stay, w)
		}
	}
	if len(stay) == 0 {
		delete(s.byRoot, root)
	} else {
		s.byRoot[root] = stay
	}
	return out
}

// DropStale is drop_stale_waits' copies, at each heartbeat: a copy whose group expired, or whose
// slot left the live window, goes, with its id and its reservation. It returns the copies dropped,
// whose bodies the binding keeps.
func (s *Pending[P]) DropStale(env LiveEnv) []Waiting[P] {
	var gone []Waiting[P]
	for root, ws := range s.byRoot {
		var stay []Waiting[P]
		for _, w := range ws {
			if env.Expired(w.Chunk.Group) || !env.Live(w.Slot) {
				s.release(w)
				gone = append(gone, w)
			} else {
				stay = append(stay, w)
			}
		}
		if len(stay) == 0 {
			delete(s.byRoot, root)
		} else {
			s.byRoot[root] = stay
		}
	}
	return gone
}

// ForgetRoot drops every copy kept under root, with its id and its reservation, and returns them:
// root's group expired or left the window, so drop_stale_waits would drop them at the next
// heartbeat. A binding whose expiry looks the root up again drops them at once instead.
func (s *Pending[P]) ForgetRoot(root [32]byte) []Waiting[P] {
	ws := s.byRoot[root]
	for _, w := range ws {
		s.release(w)
	}
	delete(s.byRoot, root)
	return ws
}

// Drop takes the copy kept under mid, of root, out of the store, with its id and its reservation, and
// returns it: the chunk was filled under that id some other way (the node's own publication), so the
// copy has nothing left to wait for. ok is false when no copy under mid waits under root.
func (s *Pending[P]) Drop(root [32]byte, mid string) (w Waiting[P], ok bool) {
	if !s.Has(mid) {
		return w, false
	}
	ws := s.byRoot[root]
	for k := range ws {
		if ws[k].ID != mid {
			continue
		}
		w = ws[k]
		s.release(w)
		if ws = append(ws[:k:k], ws[k+1:]...); len(ws) == 0 {
			delete(s.byRoot, root)
		} else {
			s.byRoot[root] = ws
		}
		return w, true
	}
	return w, false
}

// release takes w's id out of pending_ids and gives its sender's reservation back.
func (s *Pending[P]) release(w Waiting[P]) {
	delete(s.ids, w.ID)
	if s.of[w.Peer]--; s.of[w.Peer] <= 0 {
		delete(s.of, w.Peer)
	}
}
