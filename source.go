package seacast

import "cmp"

// The source's pushes (seacast.md §4.7's publish, over seacast-lite.md §5.3): for each chunk, in
// index order, the source chooses R targets among the peers that want it, fewest known first, each
// chunk's choice seeing the pushes chosen before it, and it sends the first copy of every chunk
// before any second ([c2]). The core chooses and orders. The pool (every link when the source
// stripes, [c13], else the relation), the lead, the sends, a refused push (unpush) and the offers
// stay the binding's.

// SourceSend is one push of the source's plan: chunk Index to Peer.
type SourceSend[P comparable] struct {
	Peer  P
	Index uint32
}

// SourceEnv is what the source's plan reads of the node and the client.
type SourceEnv[P cmp.Ordered] interface {
	// Pool is the peers the source may push chunk i to: every link when it stripes, else
	// source_pool, the push relation for the chunk's colour, or the links when that is empty.
	Pool(i uint32) []P
	// Interest is p's interest in the group (interest_of_peer; nil: all).
	Interest(p P) *Bits
	// Choice is choose_push's tie-break and draw for chunk i.
	Choice(i uint32) PushChoice[P]
	// NotePush is note_push(p, g, i): the push joins pushed, so the next chunk's choice counts it.
	NotePush(p P, i uint32)
}

// WantsFromMe says whether p wants chunk i of g from the node (wants_from_me): it hasn't claimed
// the group complete, and i is not held by it, not pushed to it, and within its interest.
//
// # Experimental
//
// Notice: this function is for SEACAST's own bindings and research; no compatibility promise: it
// may change or be removed in any release.
func WantsFromMe[P comparable](peers PeerHoldings[P], pushed Pushes[P], p P, g GroupID, i uint32, interest *Bits) bool {
	if h := peers.Of(p, g); h != nil && h.Complete {
		return false
	}
	var b Bits
	b.Set(i)
	return offerBits(peers, pushed, p, g, b, interest).Has(i)
}

// sourcePlan is publish's plan for the n chunks of g: chunk i goes to the first r peers that
// ChoosePush, at the source, ranks among the pool's peers that want it (candidates_for_source),
// and each push is noted before the next chunk is chosen. It returns each chunk's targets and the
// sends in copyOrder.
func sourcePlan[P cmp.Ordered](env SourceEnv[P], peers PeerHoldings[P], pushed Pushes[P], g GroupID, n uint32,
	r int) (targets [][]P, sends []SourceSend[P]) {
	targets = make([][]P, n)
	for i := range n {
		var cands []P
		for _, p := range env.Pool(i) {
			if WantsFromMe(peers, pushed, p, g, i, env.Interest(p)) {
				cands = append(cands, p)
			}
		}
		order := ChoosePush(peers, pushed, g, cands, r, true, env.Choice(i))
		targets[i] = order[:min(r, len(order))]
		for _, p := range targets[i] {
			env.NotePush(p, i)
		}
	}
	return targets, copyOrder(targets)
}

// copyOrder is the order of the source's sends ([c2]): the first copy of every chunk, in index
// order, then the second copy of every chunk that has one, and so on. targets is each chunk's
// peers, by index, in the order chosen.
func copyOrder[P comparable](targets [][]P) []SourceSend[P] {
	var sends []SourceSend[P]
	for c := 0; ; c++ {
		more := false
		for k, t := range targets {
			if c < len(t) {
				more = true
				i := uint32(k) // lint:ignore uintcast -- a chunk index, below the group's count.
				sends = append(sends, SourceSend[P]{Peer: t[c], Index: i})
			}
		}
		if !more {
			return sends
		}
	}
}
