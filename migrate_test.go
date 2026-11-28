package seacast

import "testing"

// TestNewMigratingNode: a node over a binding's tables works on them. Its publication shows in the
// binding's holdings and pushes, a peer's holding in the binding's peer table, and its struct
// tables are the binding's own instances. A table left out stays the node's.
func TestNewMigratingNode(t *testing.T) {
	cfg := Config{RNode: 2}
	r := newNodeRig(t, cfg, nil)
	tables := MigrationTables[string]{Holdings: Holdings{}, PeerHoldings: PeerHoldings[string]{}, Pushes: Pushes[string]{},
		Served: Served[string]{}, Offers: &Offers[string]{}, Asks: &Asks[string]{}, Promises: &Promises[string]{},
		LastResorts: &LastResorts[string]{}, Pending: &Pending[string]{}, Ties: &Ties[string]{},
		IHaveLimits: &IHaveLimits[string]{}}
	r.n = NewMigratingNode[string](cfg, r, r.n.w, rigReg{r}, tables)
	for _, p := range []string{"p", "q"} {
		r.refs[p] = r.n.AttachQueue(r.now, r.n.LinkUp(r.now, p, ConnUnknown, nil).End(), NewQueue(8, nil))
	}
	g := rigGroup(1)
	r.n.Publish(r.now, PublishInput{Shards: []Chunk{rigChunk(g, 0), rigChunk(g, 1)}})
	if h := tables.Holdings[g]; h == nil || h.Bits.Count() != 2 {
		t.Errorf("the binding's holdings of g: %v, want both chunks", h)
	}
	if e := tables.Pushes.Of("q", g); e == nil || e.Bits.Count() == 0 {
		t.Errorf("the binding's pushes to q: %v, want the publication's", e)
	}
	r.frame("p", Have{Group: g, Bits: bitsOf(0, 1)})
	if e := tables.PeerHoldings.Of("p", g); e == nil || e.Bits.Count() != 2 {
		t.Errorf("the binding's record of p's holding: %v, want both chunks", e)
	}
	if r.n.offers != tables.Offers || r.n.asks != tables.Asks || r.n.promises != tables.Promises ||
		r.n.lastResorts != tables.LastResorts || r.n.pending != tables.Pending || r.n.ties != tables.Ties ||
		r.n.ihave != tables.IHaveLimits {
		t.Error("a struct table is not the binding's instance")
	}
	if r.n.heldBack == nil {
		t.Error("the table left out is nil, want the node's own")
	}
}
