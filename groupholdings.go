package seacast

// Holding is the node's holding of one group: the indices it holds, and its age, the binding's
// count of heartbeats before an idle holding goes.
type Holding struct {
	Bits Bits
	TTL  int
}

// Holdings is the node's holdings, by group. The binding adds to them as chunks arrive or are
// rebuilt, and ages them; the group machine reads them.
type Holdings map[GroupID]*Holding

// Held says whether the node holds index i of g.
func (h Holdings) Held(g GroupID, i uint32) bool {
	e := h[g]
	return e != nil && e.Bits.Has(i)
}

// Count is how many indices of g the node holds.
func (h Holdings) Count(g GroupID) int {
	if e := h[g]; e != nil {
		return e.Bits.Count()
	}
	return 0
}

// InterestSatisfied is §1.5's interest_satisfied(g) for an interest want over a group of n indices
// that decodes from k: k distinct chunks held for an interest of every index, else every wanted
// index held. An empty interest is never satisfied.
func (h Holdings) InterestSatisfied(g GroupID, want *Bits, n, k int) bool {
	held := h[g]
	if want == nil || want.Count() == 0 || held == nil {
		return false
	}
	if want.Count() >= n {
		return held.Bits.Count() >= k
	}
	for i := range n {
		idx := uint32(i) // lint:ignore uintcast -- an index below the group's count.
		if want.Has(idx) && !held.Bits.Has(idx) {
			return false
		}
	}
	return true
}
