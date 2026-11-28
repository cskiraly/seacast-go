package seacast

import "cmp"

// MigrationTables are a binding's own tables, for a node that works on them while the binding's
// rules move into it one event at a time: the binding's handlers and the node's rules then update
// the same instance, on the binding's event loop. The maps are shared as they are, the others by
// pointer. A table left nil is the node's own. Temporary: it goes before the release that
// carries the node.
type MigrationTables[P cmp.Ordered] struct {
	Holdings     Holdings
	PeerHoldings PeerHoldings[P]
	Pushes       Pushes[P]
	Served       Served[P]
	Offers       *Offers[P]
	Asks         *Asks[P]
	Promises     *Promises[P]
	LastResorts  *LastResorts[P]
	Pending      *Pending[P]
	Ties         *Ties[P]
	IHaveLimits  *IHaveLimits[P]
	HeldBack     *HeldBack
}

// NewMigratingNode is NewNode over t's tables: each one set takes the place of the node's own.
// Temporary, as MigrationTables is.
func NewMigratingNode[P cmp.Ordered](cfg Config, host Host, w *Writer, reg Registry, t MigrationTables[P]) *Node[P] {
	n := NewNode[P](cfg, host, w, reg)
	if t.Holdings != nil {
		n.mine = t.Holdings
	}
	if t.PeerHoldings != nil {
		n.peers = t.PeerHoldings
	}
	if t.Pushes != nil {
		n.pushed = t.Pushes
	}
	if t.Served != nil {
		n.served = t.Served
	}
	if t.Offers != nil {
		n.offers = t.Offers
	}
	if t.Asks != nil {
		n.asks = t.Asks
	}
	if t.Promises != nil {
		n.promises = t.Promises
	}
	if t.LastResorts != nil {
		n.lastResorts = t.LastResorts
	}
	if t.Pending != nil {
		n.pending = t.Pending
	}
	if t.Ties != nil {
		n.ties = t.Ties
	}
	if t.IHaveLimits != nil {
		n.ihave = t.IHaveLimits
	}
	if t.HeldBack != nil {
		n.heldBack = t.HeldBack
	}
	return n
}
