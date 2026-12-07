package seacast

import "testing"

// TestRowThroughColumnExpires: with a live window of 2 slots and no HoldTTL, p's cell 1 of column 3
// is stored through its projection as cell 3 of row 1, a row the node meets no other way. The row
// is registered, and when the window passes its slot it goes like the column: its chunks, its
// holding and its open state.
func TestRowThroughColumnExpires(t *testing.T) {
	r := phaseCellRig(t, Config{LiveWindow: 2})
	var key [32]byte
	key[0] = 7
	gc, gr := NewGroupID(TypeColumn, key, 3), NewGroupID(TypeRow, key, 1)
	r.slots = map[GroupID]uint64{gc: 10, gr: 10}
	r.n.AdvanceSlot(r.now, 10)
	r.frame("p", rigCell(gc, 1))
	if !r.n.mine.Held(gr, 3) || !r.n.open[gr] {
		t.Fatalf("the row's cell held %v, the row open %v; want both", r.n.mine.Held(gr, 3), r.n.open[gr])
	}
	if _, ok := r.n.regSlot[gr]; !ok {
		t.Error("the row was not registered")
	}
	for _, tc := range []struct {
		slot uint64
		live bool
	}{{11, true}, {12, false}} {
		r.n.AdvanceSlot(r.now, tc.slot)
		for _, x := range []struct {
			name string
			g    GroupID
			i    uint32
		}{{"column", gc, 1}, {"row", gr, 3}} {
			_, stored := r.n.chunk(x.g, x.i)
			held, open := r.n.mine[x.g] != nil, r.n.open[x.g]
			if stored != tc.live || held != tc.live || open != tc.live {
				t.Errorf("slot %d, the %s: stored %v, holding %v, open %v; want %v", tc.slot, x.name, stored, held, open, tc.live)
			}
		}
	}
}
