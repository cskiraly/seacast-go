package seacast

import "cmp"

// Node is one SEACAST node: its state and, as they move in, the rules that change it (seacast.md
// §4). A binding gives it the node's events and carries what it sends. P is the binding's peer
// identity, ordered because the rules break ties by the larger peer id and walk peers in a fixed
// order.
//
// A Node runs on one goroutine and is not safe for concurrent use.
type Node[P cmp.Ordered] struct {
	// mine is what the node holds, by group; peers and pushed are what each peer holds and what
	// the node pushed it.
	mine   Holdings
	peers  PeerHoldings[P]
	pushed Pushes[P]
	// asks are the asks the node has open, served the indices each peer was answered.
	asks   Asks[P]
	served Served[P]
	// origin is the groups the node publishes, with its paced source.
	origin map[GroupID]*Origin[P]
	// offers is the offer table: each link's offers, and each chunk's offerers in the order they
	// offered it, until it arrives.
	offers Offers[P]
	// promises is the asks written and not answered, and the parks; lastResorts the last
	// resort's count and timers.
	promises    Promises[P]
	lastResorts LastResorts[P]
	// ihave and heldBack are this heartbeat's IHAVE counts per peer and the asks they held back;
	// beat says whether the next heartbeat is armed.
	ihave    IHaveLimits[P]
	heldBack HeldBack
	beat     bool
	// history is the chunks forwarded or published in the last heartbeats, and draw where the
	// gossip's next draw starts among the eligible links.
	history GossipHistory
	draw    int
	// pace is the jobs the heartbeats queued for the paced gossip, and ticking says whether the
	// next tick is armed.
	pace    PaceQueue[P]
	ticking bool
	// ties is the copies tied to a group whose gate is closed, and pending the copies kept.
	ties    Ties[P]
	pending Pending[P]
	// m is the group machine; rel the node's relations.
	m   *Machine[struct{}]
	rel *Relations[P]
}

// newNode is a node that knows nothing yet.
func newNode[P cmp.Ordered]() *Node[P] {
	return &Node[P]{mine: Holdings{}, peers: PeerHoldings[P]{}, pushed: Pushes[P]{}, served: Served[P]{},
		origin: map[GroupID]*Origin[P]{}, m: NewMachine[struct{}](), rel: NewRelations[P]()}
}
