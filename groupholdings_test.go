package seacast

import "testing"

// TestHoldings is §1.5's interest_satisfied over the node's holdings: an interest of every index
// at K distinct chunks held, any other interest at every wanted index held; no interest and no
// holding are never satisfied; Held and Count read one group only.
func TestHoldings(t *testing.T) {
	var k1, k2 [32]byte
	k2[0] = 1
	g, other := NewGroupID(TypePayload, k1, 0), NewGroupID(TypePayload, k2, 0)
	bits := func(idx ...uint32) *Bits {
		var b Bits
		for _, i := range idx {
			b.Set(i)
		}
		return &b
	}
	h := Holdings{g: {Bits: *bits(0, 2, 5)}, other: {Bits: *bits(1)}}
	if !h.Held(g, 5) || h.Held(g, 1) || h.Count(g) != 3 || h.Count(other) != 1 || h.Count(NewGroupID(TypeColumn, k1, 0)) != 0 {
		t.Fatal("Held or Count read across groups")
	}
	all := bits(0, 1, 2, 3, 4, 5, 6, 7)
	for _, c := range []struct {
		name string
		want *Bits
		n, k int
		sat  bool
	}{
		{"every index, K held", all, 8, 3, true},
		{"every index, short of K", all, 8, 4, false},
		{"some indices, all held", bits(0, 5), 8, 8, true},
		{"some indices, one missing", bits(0, 1), 8, 1, false},
		{"no interest", nil, 8, 1, false},
		{"empty interest", bits(), 8, 1, false},
	} {
		if got := h.InterestSatisfied(g, c.want, c.n, c.k); got != c.sat {
			t.Errorf("%s: satisfied %v, want %v", c.name, got, c.sat)
		}
	}
	if h.InterestSatisfied(NewGroupID(TypeRow, k1, 0), all, 8, 0) {
		t.Error("a group the node holds nothing of satisfied")
	}
}
