package seacast

import "cmp"

// A connection's close (seacast-lite.md §8.1: "Per-connection state is reset when the connection
// closes"): what the core keeps per connection goes with it. The park stays, as scores do, and so do
// the asks' times (per ask) and the copies kept for a block (per root). The relations
// (Relations.Close), the window's line (Window.Close), the queue and the stock state stay the
// binding's to close.

// PeerState is the core's per-connection state of a node, as the binding holds it.
type PeerState[P cmp.Ordered] struct {
	Holdings    PeerHoldings[P]
	Pushes      Pushes[P]
	Offers      *Offers[P]
	Asks        *Asks[P]
	LastResorts *LastResorts[P]
	Promises    *Promises[P]
	IHave       *IHaveLimits[P]
	Ties        *Ties[P]
}

// peerGone is p's connection closing: what p told the node of its holdings and what the node pushed
// it, p's offers, tries and places in the last resort's counts, its open promises (its parks kept),
// its IHAVE counts for the heartbeat, and its ties and slots. It returns how many promises it closed.
func peerGone[P cmp.Ordered](s PeerState[P], p P) int {
	s.Holdings.Forget(p)
	s.Pushes.Forget(p)
	s.Offers.Forget(p)
	s.Asks.ForgetPeer(p)
	s.LastResorts.ForgetPeer(p)
	closed := s.Promises.ForgetPeer(p)
	s.IHave.Forget(p)
	s.Ties.Forget(p)
	return closed
}
