package seacast

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"slices"
	"time"
)

// Forwarding (seacast.md §4.4, over seacast-lite.md §5.2 and §5.3): a forwarding node pushes each
// chunk it accepts to at most a budget of the peers in the chunk's push relation that don't hold
// it, chosen furthest behind first, and offers it to the others. Writing the pushes and the offers,
// and noting each push, is the binding's.

// PushChoice is what choose_push reads besides the peers' holdings and the node's pushes.
//
// # Experimental
//
// Notice: this type is for SEACAST's own bindings and research; no compatibility promise: it
// may change or be removed in any release.
type PushChoice[P cmp.Ordered] struct {
	// Rank is the tie-break: a hash of the chunk's id and the peer, finalised. Larger goes first,
	// then the larger peer.
	Rank func(p P) uint64
	// Intn draws an int in [0, n) for the lower-half draw.
	Intn func(n int) int
	// Now, GuardGrace and GuardPushes are the proof guard's: a peer we chose to push at least
	// GuardPushes chunks of the group (R_NODE), the first more than GuardGrace (GUARD_GRACE)
	// before Now, and that has said nothing of the group, ranks last. A zero GuardGrace is no guard.
	Now         time.Time
	GuardGrace  time.Duration
	GuardPushes int
	// Demoted, when set, hears the first time the guard demotes each peer for the group.
	Demoted func(p P)
}

// Known is what choose_push counts of p for g: the chunks p told us it holds and those we chose to
// push it, as one union.
//
// # Experimental
//
// Notice: this function is for SEACAST's own bindings and research; no compatibility promise: it
// may change or be removed in any release.
func Known[P comparable](peers PeerHoldings[P], pushed Pushes[P], p P, g GroupID) int {
	var u Bits
	if e := peers.Of(p, g); e != nil {
		u.Or(e.Bits)
	}
	if e := pushed.Of(p, g); e != nil {
		u.Or(e.Bits)
	}
	return u.Count()
}

// GuardFails is guard_fails: the proof guard demotes p for g. The first demotion of the pair is
// marked on the push record and told to c.Demoted.
//
// # Experimental
//
// Notice: this function is for SEACAST's own bindings and research; no compatibility promise: it
// may change or be removed in any release.
func GuardFails[P cmp.Ordered](peers PeerHoldings[P], pushed Pushes[P], p P, g GroupID, c PushChoice[P]) bool {
	if c.GuardGrace <= 0 {
		return false
	}
	e := pushed.Of(p, g)
	if e == nil || e.Bits.Count() < c.GuardPushes || c.Now.Sub(e.First) <= c.GuardGrace {
		return false
	}
	if peers.Of(p, g) != nil {
		return false // anything from p for g is the proof
	}
	if !e.Demoted {
		e.Demoted = true
		if c.Demoted != nil {
			c.Demoted(p)
		}
	}
	return true
}

// RankPush is choose_push's ranking of cands for g: the peers the guard demotes last, the others
// by Known, fewest first, ties by Rank, larger first, then the larger peer. It returns the order,
// and each candidate's count and demotion.
//
// # Experimental
//
// Notice: this function is for SEACAST's own bindings and research; no compatibility promise: it
// may change or be removed in any release.
func RankPush[P cmp.Ordered](peers PeerHoldings[P], pushed Pushes[P], g GroupID, cands []P, c PushChoice[P]) ([]P, map[P]int, map[P]bool) {
	known := make(map[P]int, len(cands))
	demoted := make(map[P]bool, len(cands))
	for _, p := range cands {
		known[p] = Known(peers, pushed, p, g)
		demoted[p] = GuardFails(peers, pushed, p, g, c)
	}
	order := slices.Clone(cands)
	slices.SortFunc(order, func(a, b P) int {
		if da, db := demoted[a], demoted[b]; da != db {
			if da {
				return 1
			}
			return -1
		}
		if ka, kb := known[a], known[b]; ka != kb {
			return cmp.Compare(ka, kb)
		}
		return cmp.Or(cmp.Compare(c.Rank(b), c.Rank(a)), cmp.Compare(b, a))
	})
	return order, known, demoted
}

// ChoosePush is choose_push (seacast-lite.md §5.3, card 16's safer form; PushFewestHeld, the only
// PushOrder): cands in the order the node takes them, its first budget the push targets (a relay's
// forward returns the rest as the peers to offer to instead; the source's plan keeps only its
// targets). When the budget covers them all they come back as given. Otherwise they are ranked
// (RankPush); away from the source, with a budget above 0 and a peer not demoted, the first places
// are then drawn at random among the peers not demoted whose count is at or below their median, the
// rest following in rank order (lowerHalf). At the source the ranking is the order.
//
// # Experimental
//
// Notice: this function is for SEACAST's own bindings and research; no compatibility promise: it
// may change or be removed in any release.
func ChoosePush[P cmp.Ordered](peers PeerHoldings[P], pushed Pushes[P], g GroupID, cands []P, budget int, atSource bool, c PushChoice[P]) []P {
	if budget >= len(cands) {
		return cands
	}
	order, known, demoted := RankPush(peers, pushed, g, cands, c)
	if atSource {
		return order
	}
	return lowerHalf(order, known, demoted, budget, c.Intn)
}

// lowerHalf is the draw: k = min(budget, pool) places, each drawn uniformly from what is left of
// the pool, the rest of order behind them in its own order.
func lowerHalf[P cmp.Ordered](order []P, known map[P]int, demoted map[P]bool, budget int, intn func(int) int) []P {
	fast := 0
	for fast < len(order) && !demoted[order[fast]] {
		fast++
	}
	if fast == 0 || budget <= 0 {
		return order
	}
	median := known[order[(fast-1)/2]]
	e := 0
	for e < fast && known[order[e]] <= median {
		e++
	}
	pool := slices.Clone(order[:e])
	k := min(budget, len(pool))
	chosen := make(map[P]bool, k)
	out := make([]P, 0, len(order))
	for i := range k {
		j := i + intn(len(pool)-i)
		pool[i], pool[j] = pool[j], pool[i]
		chosen[pool[i]] = true
		out = append(out, pool[i])
	}
	for _, p := range order {
		if !chosen[p] {
			out = append(out, p)
		}
	}
	return out
}

// forward is §4.4's forward of chunk i of g at a node whose duty on g is FORWARD. pushers is the
// push relation for the chunk's colour; from is the peer the chunk came from; wants says whether
// a peer's interest has i. Each pusher known to hold i takes one from rNode (R_NODE; 0 for a type
// that only offers); the candidates are the other pushers but from that want i and are not
// complete. It returns the candidates to push, in order, and those to offer instead.
func forward[P cmp.Ordered](peers PeerHoldings[P], pushed Pushes[P], g GroupID, i uint32, from P, pushers []P, rNode int, wants func(P) bool, c PushChoice[P]) (push, offer []P) {
	cands, budget := ForwardCandidates(peers, g, i, from, pushers, rNode, wants)
	order := ChoosePush(peers, pushed, g, cands, budget, false, c)
	n := min(budget, len(order))
	return order[:n], order[n:]
}

// ForwardCandidates is forward's first half: each pusher known to hold i takes one from rNode, and
// the candidates are the other pushers but from that want i and are not complete, in pushers'
// order. It returns them with the budget left, for a binding that orders them its own way.
//
// # Experimental
//
// Notice: this function is for SEACAST's own bindings and research; no compatibility promise: it
// may change or be removed in any release.
func ForwardCandidates[P cmp.Ordered](peers PeerHoldings[P], g GroupID, i uint32, from P, pushers []P, rNode int, wants func(P) bool) (cands []P, budget int) {
	holding := 0
	for _, q := range pushers {
		h := peers.Of(q, g)
		switch {
		case h != nil && h.Bits.Has(i):
			holding++
		case q == from || !wants(q) || h != nil && h.Complete:
		default:
			cands = append(cands, q)
		}
	}
	return cands, max(0, rNode-holding)
}

// offerBits is what announce offers p of bits in g: not what we chose to push it, not what it
// holds, and within its interest (nil: all). An empty result is not sent.
func offerBits[P comparable](peers PeerHoldings[P], pushed Pushes[P], p P, g GroupID, bits Bits, interest *Bits) Bits {
	var b Bits
	for _, i := range bits.Indices() {
		if e := pushed.Of(p, g); e != nil && e.Bits.Has(i) {
			continue
		}
		if h := peers.Of(p, g); h != nil && h.Bits.Has(i) {
			continue
		}
		if interest != nil && !interest.Has(i) {
			continue
		}
		b.Set(i)
	}
	return b
}

// pushChoice is choose_push's draws for chunk i of g, the Draws authority's or the node's own, with
// TieHash's rank in place of theirs when Config.PushTieBreak is TieHash. A peer's rank is hashed at
// most once per choice, when the choice first asks for it.
func (n *Node[P]) pushChoice(g GroupID, i uint32) PushChoice[P] {
	c := n.draws.PushChoice(g, i)
	if n.cfg.PushTieBreak == TieHash {
		memo := map[P]uint64{}
		c.Rank = func(p P) uint64 {
			r, ok := memo[p]
			if !ok {
				r = n.hashRank(g, i, p)
				memo[p] = r
			}
			return r
		}
	}
	return c
}

// hashRank is TieHash's rank of p for chunk i of g: the first 8 bytes, big-endian, of
// SHA-256(g ‖ i as 4 bytes big-endian ‖ p's node id), or 0 when the host doesn't know p's node id.
func (n *Node[P]) hashRank(g GroupID, i uint32, p P) uint64 {
	id, ok := n.nodeIDs.NodeID(p)
	if !ok {
		return 0
	}
	h := sha256.New()
	h.Write([]byte(g))
	var idx [4]byte
	binary.BigEndian.PutUint32(idx[:], i)
	h.Write(idx[:])
	h.Write(id[:])
	var sum [sha256.Size]byte
	return binary.BigEndian.Uint64(h.Sum(sum[:0]))
}
