package seacast

import (
	"cmp"
	"slices"
	"time"
)

// An offer arrives, and the node asks (seacast.md §4.3's on_offer, over seacast-lite.md §4.4's
// on_ihave and §6.1's pull). The core keeps when each chunk was last asked and of whom
// (asked_at, tried), and decides which offered indices to ask of the offerer now. What it doesn't
// hold yet stays the binding's: the offer table (offered, the ordered lists), the start delay's
// deferred offers, stop-pull and the gate, the ties, the park and its last resort, the open asks
// and promises, the IHAVE limits and the held-back asks, and the timers. The retry is retry.go's.

// chunkKey names one chunk: an index of a group.
type chunkKey struct {
	g GroupID
	i uint32
}

// Asks is seacast-lite.md §6.1's asked_at and tried: when each chunk was last asked, and when each
// peer was asked for it. The zero value is ready to use.
//
// # Experimental
//
// Notice: this type is for SEACAST's own bindings and research; no compatibility promise: it
// may change or be removed in any release.
type Asks[P comparable] struct {
	at    map[chunkKey]time.Time
	tried map[chunkKey]map[P]time.Time
}

// MayAsk is may_ask: whether chunk i of g may be asked of p now. It may not while an ask of it is
// in flight, less than window (IWANT_WINDOW) ago; otherwise the ask is recorded, as the chunk's
// and as p's, and the binding arms the retry for when the window has closed.
func (a *Asks[P]) MayAsk(g GroupID, i uint32, p P, now time.Time, window time.Duration) bool {
	k := chunkKey{g, i}
	if at, ok := a.at[k]; ok && now.Sub(at) < window {
		return false
	}
	if a.at == nil {
		a.at = map[chunkKey]time.Time{}
		a.tried = map[chunkKey]map[P]time.Time{}
	}
	a.at[k] = now
	t := a.tried[k]
	if t == nil {
		t = map[P]time.Time{}
		a.tried[k] = t
	}
	t[p] = now
	return true
}

// Tried is when p was last asked for chunk i of g, if it was.
func (a *Asks[P]) Tried(g GroupID, i uint32, p P) (time.Time, bool) {
	t, ok := a.tried[chunkKey{g, i}][p]
	return t, ok
}

// Beyond is drop_beyond's indices of g from the asks: those at or past n the node asked for and
// still keeps, in index order. A chunk tried has its time asked, so asked_at names every index
// tried does.
func (a *Asks[P]) Beyond(g GroupID, n uint32) []uint32 {
	var bits Bits
	for k := range a.at {
		if k.g == g && k.i >= n {
			bits.Set(k.i)
		}
	}
	return bits.Indices()
}

// ForgetPeer drops p's tries: its connection closed (seacast-lite.md §8.1). When each chunk was
// last asked stays: it is per ask, and the retry moves on to the other announcers.
func (a *Asks[P]) ForgetPeer(p P) {
	for k, t := range a.tried {
		delete(t, p)
		if len(t) == 0 {
			delete(a.tried, k)
		}
	}
}

// Forget drops what was kept to ask for chunk i of g, which has arrived (close_promises).
func (a *Asks[P]) Forget(g GroupID, i uint32) {
	k := chunkKey{g, i}
	delete(a.at, k)
	delete(a.tried, k)
}

// ForgetGroup drops what was kept to ask for g's chunks: g expired (seacast-lite.md §8.1).
func (a *Asks[P]) ForgetGroup(g GroupID) {
	for k := range a.at {
		if k.g == g {
			delete(a.at, k)
		}
	}
	for k := range a.tried {
		if k.g == g {
			delete(a.tried, k)
		}
	}
}

// Sweep ages the asks at now (seacast-lite.md §8.1): a try goes ttl after it was made (tried lives
// 30 s), and a chunk's time asked once window has run since and no try of the chunk is left, so
// that a chunk tried keeps its time asked, as Beyond reads it.
func (a *Asks[P]) Sweep(now time.Time, window, ttl time.Duration) {
	for k, t := range a.tried {
		for q, at := range t {
			if now.Sub(at) >= ttl {
				delete(t, q)
			}
		}
		if len(t) == 0 {
			delete(a.tried, k)
		}
	}
	for k, at := range a.at {
		if _, tried := a.tried[k]; !tried && now.Sub(at) >= window {
			delete(a.at, k)
		}
	}
}

// ownOrder is seacast-lite.md §6.1's own_order, the order of a chunk's announcers beyond its
// ordered list: by rank, larger first, then the larger peer. rank is the node's own, keyed by a
// secret it never sends. It sorts ps in place and returns it.
func ownOrder[P cmp.Ordered](ps []P, rank func(P) uint64) []P {
	slices.SortFunc(ps, func(a, b P) int {
		if c := cmp.Compare(rank(b), rank(a)); c != 0 {
			return c
		}
		return cmp.Compare(b, a)
	})
	return ps
}

// OfferEnv is what on_offer reads of the node and asks of it.
type OfferEnv[P comparable] interface {
	// Expired says whether g is past its active lifetime.
	Expired(g GroupID) bool
	// IndexCount is g's count of indices once its descriptor is known, else 0.
	IndexCount(g GroupID) int
	// Admitted says whether g is within p's unknown groups (seacast-lite.md §8.2's
	// MAX_PENDING_GROUPS).
	Admitted(p P, g GroupID) bool
	// Deferred records m as offers to ask once the type's START_DELAY has run since g became
	// known, and says whether it did (deferred_offers).
	Deferred(p P, m Have) bool
	// Wants says whether index i of g is in the node's interest.
	Wants(g GroupID, i uint32) bool
	// Holds says whether the node holds chunk i of g.
	Holds(g GroupID, i uint32) bool
	// AddOffer is add_offer: p's offer of chunk i of g goes into the offer table.
	AddOffer(p P, g GroupID, i uint32)
	// Gated says whether chunk i of g may not be pulled now: stop-pull holds it back, or g's gate
	// has not opened (authenticable).
	Gated(g GroupID, i uint32) bool
	// Tied says whether p's copy of chunk i of g waits for its gate (tied_to_root).
	Tied(p P, g GroupID, i uint32) bool
	// Parked says whether p is parked for g.
	Parked(p P, g GroupID) bool
	// LastResort is last_resort: every announcer of chunk i of g may be parked.
	LastResort(g GroupID, i uint32)
	// Outstanding says whether an ask of chunk i of g to p is open.
	Outstanding(p P, g GroupID, i uint32) bool
	// Intn is a draw in [0, n), for the candidates' order.
	Intn(n int) int
	// OverLimits says whether p is over an IHAVE limit (seacast-lite.md §8.2).
	OverLimits(p P) bool
	// HoldBack keeps the ask of chunk i of g to p for the next heartbeat (held_back).
	HoldBack(p P, g GroupID, i uint32)
	// Asked counts an ask in reply to p's offers (ihave_asked).
	Asked(p P)
	// Fault hands a fault against p to the node's score.
	Fault(p P, f Fault)
}

// onOffer is on_offer: m, an offer from p. It returns the indices to ask of p now, in the order
// drawn. The candidates are offerCandidates', taken in a random order (drawOrder): over an IHAVE
// limit each is held back, and otherwise it is asked if MayAsk allows.
func onOffer[P comparable](env OfferEnv[P], asks *Asks[P], p P, m Have, now time.Time, window time.Duration) []uint32 {
	cands := offerCandidates(env, p, m)
	drawOrder(cands, env)
	g := m.Group
	var out []uint32
	for _, i := range cands {
		if env.OverLimits(p) {
			env.HoldBack(p, g, i)
			continue
		}
		if asks.MayAsk(g, i, p, now, window) {
			out = append(out, i)
			env.Asked(p)
		}
	}
	return out
}

// offerCandidates is on_offer up to its draw: m, an offer from p, checked and recorded. It returns
// the candidates in index order. An offer of an expired group is ignored; one that fails validHave
// is ignored and is a fault; one beyond p's unknown groups is ignored; one within the type's start
// delay is deferred. Otherwise each index offered that the node wants and doesn't hold goes into
// the offer table and is a candidate, unless it may not be pulled, p's copy waits for its gate, p
// is parked for the group (then the last resort), or an ask of it to p is open.
func offerCandidates[P comparable](env OfferEnv[P], p P, m Have) []uint32 {
	g := m.Group
	if env.Expired(g) {
		return nil
	}
	if !validHave(m, env.IndexCount(g)) {
		env.Fault(p, FaultInvalidOffer)
		return nil
	}
	if !env.Admitted(p, g) {
		if c, ok := env.(unadmittedCounter); ok {
			c.offerUnadmitted()
		}
		return nil
	}
	if env.Deferred(p, m) {
		return nil
	}
	o, ok := env.(outstandingFirst)
	first := ok && o.outstandingFirst()
	var cands []uint32
	for _, i := range m.Bits.Indices() {
		if !env.Wants(g, i) || env.Holds(g, i) {
			continue
		}
		env.AddOffer(p, g, i)
		if env.Gated(g, i) || env.Tied(p, g, i) {
			continue
		}
		if first && env.Outstanding(p, g, i) {
			continue
		}
		if env.Parked(p, g) {
			env.LastResort(g, i)
			continue
		}
		if env.Outstanding(p, g, i) {
			continue
		}
		cands = append(cands, i)
	}
	return cands
}

// unadmittedCounter is an OfferEnv that counts an offer it did not admit (OfferUnadmitted).
type unadmittedCounter interface {
	offerUnadmitted()
}

// outstandingFirst is an OfferEnv that passes over an index with an ask of it open to the peer
// before it reads the peer's park, so that such an index arms no last resort.
type outstandingFirst interface {
	outstandingFirst() bool
}

// drawOrder puts xs in the random order on_offer takes its candidates in, drawn from r.
func drawOrder[T any](xs []T, r interface{ Intn(k int) int }) {
	for k := len(xs) - 1; k > 0; k-- {
		j := r.Intn(k + 1)
		xs[k], xs[j] = xs[j], xs[k]
	}
}

// rarestFirst orders idx, indices of g, by how many peers offered each, fewest first, keeping the
// order of ties, with RarestAsks (EIP-8529's Request rule). It sorts idx in place.
func (n *Node[P]) rarestFirst(g GroupID, idx []uint32) {
	if !n.cfg.RarestAsks || len(idx) < 2 {
		return
	}
	count := make(map[uint32]int, len(idx))
	for _, i := range idx {
		count[i] = n.offers.Count(g, i)
	}
	slices.SortStableFunc(idx, func(a, b uint32) int { return cmp.Compare(count[a], count[b]) })
}
