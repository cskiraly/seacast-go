package seacast

import (
	"slices"
	"strings"
	"testing"
	"time"
)

// TestNodeLateUnpushClearsEveryGroup: the node pushes q the cell at index 1 of column 3, which it
// notes under the column and under row 1. q's queue then evicts the push for a holding of another
// group. The push is no longer the node's, under the column or under the row (unpush, R4).
func TestNodeLateUnpushClearsEveryGroup(t *testing.T) {
	cfg := Config{Duties: map[TypeID]Duty{TypeColumn: DutyForward, TypeRow: DutyNone}, RNode: 2}
	r := newNodeRig(t, cfg, func() Queue { return newEvictQueue(3) }, "p", "q")
	r.types, r.cells, r.count, r.threshold = []TypeID{TypeColumn, TypeRow}, true, 4, 1
	var key [32]byte
	key[0] = 7
	gc, gr := NewGroupID(TypeColumn, key, 3), NewGroupID(TypeRow, key, 1)
	r.frame("p", rigCell(gc, 1))
	for _, x := range []Projection{{gc, 1}, {gr, 3}} {
		if e := r.n.pushed.Of("q", x.Group); e == nil || !e.Bits.Has(x.Index) {
			t.Fatalf("q's push of chunk %d of %x is not recorded", x.Index, x.Group.Type())
		}
	}
	r.frame("p", rigCell(NewGroupID(TypeColumn, key, 4), 1)) // its holdings to q evict the push
	if r.n.w.pushedTo(r.n.ends["q"], gc, 1) {
		t.Fatal("the push to q was not evicted")
	}
	for _, x := range []Projection{{gc, 1}, {gr, 3}} {
		if e := r.n.pushed.Of("q", x.Group); e != nil && e.Bits.Has(x.Index) {
			t.Errorf("q's evicted push of chunk %d of %x is still recorded", x.Index, x.Group.Type())
		}
	}
}

// TestNodeHostMeshCellJoined: on a host's mesh, p offers the cell at index 1 of column 3. While p
// subscribes to a column topic, its link has joined the column type, and the node asks for the
// cell; without the subscription the offer is ignored, as one from a link that never joined.
func TestNodeHostMeshCellJoined(t *testing.T) {
	for _, sub := range []bool{false, true} {
		var h *meshHost
		r := newNodeRigWith(t, Config{AskOnOffer: true, Window: 200 * time.Millisecond},
			func(nr *nodeRig) Host { h = newMeshHost(nr); return h }, func() Queue { return NewQueue(16, nil) }, "p")
		r.types, r.cells, r.count, r.threshold = []TypeID{TypeColumn, TypeRow}, true, 4, 1
		if sub {
			r.n.Subscribed(r.now, Link{end: r.n.ends["p"]}, Subscription{Topic: "col/3", On: true,
				Join: Join{ObjectType: TypeColumn, Interest: InterestAll, Duty: DutyForward}})
		}
		var key [32]byte
		key[0] = 7
		gc := NewGroupID(TypeColumn, key, 3)
		r.frame("p", Have{Group: gc, Bits: bitsOf(1), Offer: true})
		w := r.drain("p", map[GroupID]string{gc: "c"})
		if asked := slices.Contains(w, "ask:c/1"); asked != sub {
			t.Errorf("subscribed %v: written to p %q, asked %v, want %v", sub, w, asked, sub)
		}
	}
}

// TestNodeHostMeshJoinPushFamily: with JoinPush on a host's mesh, the node stores a cell of column 1
// and one of column 2. The mesh opens p's relation for the column type's family 1: p is offered
// column 1's cell only (join_push over the relation's family).
func TestNodeHostMeshJoinPushFamily(t *testing.T) {
	var h *meshHost
	r := newNodeRigWith(t, Config{JoinPush: true}, func(nr *nodeRig) Host { h = newMeshHost(nr); return h },
		func() Queue { return NewQueue(16, nil) }, "p")
	r.types, r.cells, r.count, r.threshold = []TypeID{TypeColumn, TypeRow}, true, 4, 1
	r.n.Subscribed(r.now, Link{end: r.n.ends["p"]}, Subscription{Topic: "col/1", On: true,
		Join: Join{ObjectType: TypeColumn, Interest: InterestAll, Duty: DutyForward}})
	var key [32]byte
	key[0] = 7
	g1, g2 := NewGroupID(TypeColumn, key, 1), NewGroupID(TypeColumn, key, 2)
	names := map[GroupID]string{g1: "c1", g2: "c2"}
	r.n.hold(rigCell(g1, 0))
	r.n.hold(rigCell(g2, 0))
	r.drain("p", names)
	h.mesh["p"] = true
	r.n.RelationOpened(r.now, Link{end: r.n.ends["p"]}, RelationKey{Topic: "col/1", Type: TypeColumn, Family: 1},
		OpenHeartbeat)
	if w := r.drain("p", names); !slices.Equal(w, []string{"offer:c1[0]"}) {
		t.Errorf("written to p at the open: %q, want the offer of column 1's cell only", w)
	}
}

// TestNodeRowOffersOnly: the node forwards on the rows only, and the row type is not EAGER: its
// R_NODE is zero (RNodes). The cell at index 1 of column 3 comes from p, and acts on row 1 at 3: q
// is offered it, not pushed it (seacast.md §4.4: rows, offers only). The control has no RNodes:
// q is pushed the cell.
func TestNodeRowOffersOnly(t *testing.T) {
	for _, eager := range []bool{true, false} {
		cfg := Config{Duties: map[TypeID]Duty{TypeColumn: DutyNone, TypeRow: DutyForward}, RNode: 2}
		if !eager {
			cfg.RNodes = map[TypeID]int{TypeRow: 0}
		}
		r := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "p", "q")
		r.types, r.cells, r.count, r.threshold = []TypeID{TypeColumn, TypeRow}, true, 4, 1
		var key [32]byte
		key[0] = 7
		gc, gr := NewGroupID(TypeColumn, key, 3), NewGroupID(TypeRow, key, 1)
		r.frame("p", rigCell(gc, 1))
		w := r.drain("q", map[GroupID]string{gc: "c", gr: "r"})
		pushed := slices.Contains(w, "c/1")
		offered := slices.ContainsFunc(w, func(s string) bool { return strings.HasPrefix(s, "offer:r[") })
		if pushed != eager || offered == eager {
			t.Errorf("eager %v: written to q %q, pushed %v, offered %v", eager, w, pushed, offered)
		}
	}
}
