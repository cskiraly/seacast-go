package seacast

import (
	"cmp"
	"slices"
)

// The order of the node's asks (Config.AskOrder) is read here alone: each list of asks the node
// orders goes through one of these functions, which switch on it. The lists are an offer's
// candidates, after their draw (orderAsks) or the host's (SelectOffers, orderAsksWithin), a gate's
// ledger (orderAsks), StartDelay's ledger (orderStartLedger), the IHAVE limits' held-back asks at
// the heartbeat (orderAsksWithin), and a group's waiting retries and held-back indices
// (takeUpTogether). The retries of OfferTTL's sweep and the last resort's asks keep their own order
// whatever AskOrder is. A new AskOrder gives each of these functions its case.

// orderAsks orders idx, indices of g the node asks for together, in place: with AskRarest the
// fewest offered first, ties keeping their order (rarestFirst); with AskAsListed as they are.
func (n *Node[P]) orderAsks(g GroupID, idx []uint32) {
	switch n.cfg.AskOrder {
	case AskRarest:
		n.rarestFirst(g, idx)
	}
}

// orderStartLedger orders idx, the ledger of g that StartDelay's end asks, in place: with AskRarest
// in the order the node draws, then the fewest offered first (seacast-rs 4d3a340d47's shuffle, then
// rarest_first); with AskAsListed in index order, as the ledger comes.
func (n *Node[P]) orderStartLedger(g GroupID, idx []uint32) {
	switch n.cfg.AskOrder {
	case AskRarest:
		drawOrder(idx, nodeOfferEnv[P]{n})
		n.rarestFirst(g, idx)
	}
}

// orderAsksWithin orders xs, each the chunk key names, within each group, a group's items taking
// the places its items had: with AskRarest the fewest offered first, ties keeping their order
// (rarestWithin); with AskAsListed as they are. It orders xs in place, or, with keep, a copy, so
// that the caller's slice stays as it was; it returns the slice it ordered, and with AskAsListed
// xs itself, keep or not.
func orderAsksWithin[T any, P cmp.Ordered](n *Node[P], xs []T, key func(T) chunkKey, keep bool) []T {
	switch n.cfg.AskOrder {
	case AskRarest:
		if keep {
			xs = slices.Clone(xs)
		}
		rarestWithin(xs, key, n.offers.Count)
	}
	return xs
}

// takeUpTogether says whether a group's take-up asks its due retries, its waiting retries and its
// held-back indices as one list in AskOrder's order (takeUpRarest), where AskAsListed asks them
// list by list, each in the order held (takeUp): with AskRarest.
func (n *Node[P]) takeUpTogether() bool {
	switch n.cfg.AskOrder {
	case AskRarest:
		return true
	}
	return false
}
