package seacast

import (
	"slices"
	"testing"
)

// A chunk of a cell type fills each group it projects into (R4): its column and its row.

// cellRig is a node with the cell types: forwarding on the columns and not on the rows, four
// indices per group, complete at one. p sends, and q is the node's other link.
func cellRig(t *testing.T) *nodeRig {
	cfg := Config{Duties: map[TypeID]Duty{TypeColumn: DutyForward, TypeRow: DutyNone}, RNode: 2}
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "p", "q")
	r.types, r.cells, r.count, r.threshold = []TypeID{TypeColumn, TypeRow}, true, 4, 1
	return r
}

// TestNodeCellFillsColumnAndRow: the cell at index 1 of column 3 comes from p. It fills column 3
// at 1 and row 1 at 3, and the node acknowledges it in each, to p and q. It is forwarded once, on
// the column's axis, where the node's duty is FORWARD: q is pushed it, and the push counts in
// both groups. Each group completes.
func TestNodeCellFillsColumnAndRow(t *testing.T) {
	r := cellRig(t)
	var key [32]byte
	key[0] = 7
	gc, gr := NewGroupID(TypeColumn, key, 3), NewGroupID(TypeRow, key, 1)
	f := rigCell(gc, 1)
	r.frame("p", f)
	for _, x := range []Projection{{gc, 1}, {gr, 3}} {
		if c, ok := r.n.chunk(x.Group, x.Index); !ok || c.Group != gc || c.Index != 1 {
			t.Errorf("the node's chunk %d of %x: %v, %v; want the cell", x.Index, x.Group.Type(), c, ok)
		}
	}
	names := map[GroupID]string{gc: "c", gr: "r"}
	if w, want := r.drain("p", names), []string{"have:c[1]", "have:r[3]"}; !sameSet(w, want) {
		t.Errorf("written to p: %q, want %q", w, want)
	}
	if w, want := r.drain("q", names), []string{"have:c[1]", "have:r[3]", "c/1"}; !sameSet(w, want) {
		t.Errorf("written to q: %q, want %q", w, want)
	}
	for _, x := range []Projection{{gc, 1}, {gr, 3}} {
		if e := r.n.pushed.Of("q", x.Group); e == nil || !e.Bits.Has(x.Index) {
			t.Errorf("q's push of chunk %d of %x is not recorded", x.Index, x.Group.Type())
		}
	}
	for _, g := range []GroupID{gc, gr} {
		if s := r.n.m.Lookup(g); s == nil || s.State != Complete {
			t.Errorf("group of type %x: state %v, want complete", g.Type(), s)
		}
	}
}

// rigCell is the cell at index i of g, column or row, with the sizes of a cell and its proof.
func rigCell(g GroupID, i uint32) Chunk {
	col, row, _ := idCell(g, i)
	data := make([]byte, BytesPerCell)
	data[0], data[1] = byte(col.Index()), byte(row)
	return Chunk{Group: g, Index: i, Data: data, Proof: make([]byte, KZGProofLen)}
}

// sameSet says whether a and b hold the same strings, in any order.
func sameSet(a, b []string) bool {
	a, b = slices.Clone(a), slices.Clone(b)
	slices.Sort(a)
	slices.Sort(b)
	return slices.Equal(a, b)
}
