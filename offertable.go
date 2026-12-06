package seacast

import (
	"cmp"
	"slices"
)

// The offer table (seacast-lite.md §6.1's offered and offers, with add_offer, announcers, ledger and
// the offers' parts of close_promises and drop_offer, within §8.2's limits). Every offer is kept,
// per connection and group, in a bitmap; the first MaxAnnouncers announcers of a chunk, in
// announcement order, are its ordered list, tried first, and an announcer is in at most MaxListed
// lists. The core keeps the table. Admission of an offer's group, the queued asks drop_offer also
// removes, the promises and the tries stay with their owners: the binding, Promises and Asks.

const (
	// MaxAnnouncers is the length of a chunk's ordered list (§8.2: 16 announcers per id).
	MaxAnnouncers = 16
	// MaxListed is the number of ordered lists an announcer may be in (§8.2: at most 256).
	MaxListed = 256
)

// Offers is offered, by peer and group, the indices each peer offered; and offers, by chunk, its
// ordered list. The zero value is empty.
type Offers[P cmp.Ordered] struct {
	offered map[P]map[GroupID]*Bits
	lists   map[chunkKey][]P
	listed  map[P]int
}

// Add is add_offer: p offers chunk i of g. Its offer is kept in its bitmap for g, and p joins the
// chunk's ordered list, if not in it, while the list is shorter than MaxAnnouncers and p is in
// fewer than MaxListed lists. An index no group can have (MaxPlainChunks or more, which valid_id
// refuses) is not kept, so that no list names an index its bitmap cannot.
func (o *Offers[P]) Add(p P, g GroupID, i uint32) {
	if i >= MaxPlainChunks {
		return
	}
	if o.offered == nil {
		o.offered, o.lists, o.listed = map[P]map[GroupID]*Bits{}, map[chunkKey][]P{}, map[P]int{}
	}
	byGroup := o.offered[p]
	if byGroup == nil {
		byGroup = map[GroupID]*Bits{}
		o.offered[p] = byGroup
	}
	b := byGroup[g]
	if b == nil {
		b = &Bits{}
		byGroup[g] = b
	}
	b.Set(i)
	k := chunkKey{g, i}
	if l := o.lists[k]; !slices.Contains(l, p) && len(l) < MaxAnnouncers && o.listed[p] < MaxListed {
		o.lists[k] = append(l, p)
		o.listed[p]++
	}
}

// Offered says whether p offered chunk i of g (offered[p][g].has(i)).
func (o *Offers[P]) Offered(p P, g GroupID, i uint32) bool {
	b := o.offered[p][g]
	return b != nil && b.Has(i)
}

// List is offers[a]: chunk i of g's ordered list, in announcement order.
func (o *Offers[P]) List(g GroupID, i uint32) []P { return o.lists[chunkKey{g, i}] }

// Announcers is announcers(a): chunk i of g's ordered list, then every other peer of peers (the
// connected topic peers) that offered it, in the node's own order (ownOrder by rank).
func (o *Offers[P]) Announcers(g GroupID, i uint32, peers []P, rank func(P) uint64) []P {
	l := o.lists[chunkKey{g, i}]
	var rest []P
	for _, q := range peers {
		if !slices.Contains(l, q) && o.Offered(q, g, i) {
			rest = append(rest, q)
		}
	}
	return append(slices.Clone(l), ownOrder(rest, rank)...)
}

// Ledger is ledger(g)'s indices: those of g a peer of peers offered, and the node does not hold,
// in index order.
func (o *Offers[P]) Ledger(g GroupID, peers []P, held func(uint32) bool) []uint32 {
	var bits Bits
	for _, q := range peers {
		if b := o.offered[q][g]; b != nil {
			for _, i := range b.Indices() {
				bits.Set(i)
			}
		}
	}
	var out []uint32
	for _, i := range bits.Indices() {
		if !held(i) {
			out = append(out, i)
		}
	}
	return out
}

// Beyond is drop_beyond's indices of g from the offers: those at or past n that any peer offered,
// in index order. Every listed announcer has its bit, so the bitmaps name every index the lists
// do.
func (o *Offers[P]) Beyond(g GroupID, n uint32) []uint32 {
	var bits Bits
	for _, byGroup := range o.offered {
		if b := byGroup[g]; b != nil {
			for _, i := range b.Indices() {
				if i >= n {
					bits.Set(i)
				}
			}
		}
	}
	return bits.Indices()
}

// Close is close_promises(g, i)'s part for the offers: chunk i of g arrived, so its ordered list
// goes, and every peer's offer of it.
func (o *Offers[P]) Close(g GroupID, i uint32) {
	k := chunkKey{g, i}
	for _, q := range o.lists[k] {
		o.unlist(q)
	}
	delete(o.lists, k)
	for q := range o.offered {
		o.clear(q, g, i)
	}
}

// Drop is drop_offer(g, i, p)'s part for the offers: p's offer of chunk i of g goes, from its
// bitmap and from the chunk's ordered list.
func (o *Offers[P]) Drop(p P, g GroupID, i uint32) {
	o.clear(p, g, i)
	k := chunkKey{g, i}
	l := o.lists[k]
	if j := slices.Index(l, p); j >= 0 {
		l = slices.Delete(l, j, j+1)
		o.unlist(p)
		if len(l) == 0 {
			delete(o.lists, k)
		} else {
			o.lists[k] = l
		}
	}
}

// Forget drops p's offers: its connection closed (seacast-lite.md §8.1).
func (o *Offers[P]) Forget(p P) {
	delete(o.offered, p)
	for k, l := range o.lists {
		if j := slices.Index(l, p); j >= 0 {
			l = slices.Delete(l, j, j+1)
			if len(l) == 0 {
				delete(o.lists, k)
			} else {
				o.lists[k] = l
			}
		}
	}
	delete(o.listed, p)
}

// Count is the number of peers whose offer of chunk i of g is kept, in a chunk's ordered list or
// not.
func (o *Offers[P]) Count(g GroupID, i uint32) int {
	k := 0
	for _, byGroup := range o.offered {
		if b := byGroup[g]; b != nil && b.Has(i) {
			k++
		}
	}
	return k
}

// Indices is offered[p][g]: the indices of g that p offered, in index order.
func (o *Offers[P]) Indices(p P, g GroupID) []uint32 {
	if b := o.offered[p][g]; b != nil {
		return b.Indices()
	}
	return nil
}

// ForgetGroup drops every offer of g, with its chunks' ordered lists: g expired (seacast-lite.md
// §8.1).
func (o *Offers[P]) ForgetGroup(g GroupID) {
	for k, l := range o.lists {
		if k.g == g {
			for _, q := range l {
				o.unlist(q)
			}
			delete(o.lists, k)
		}
	}
	for q, byGroup := range o.offered {
		delete(byGroup, g)
		if len(byGroup) == 0 {
			delete(o.offered, q)
		}
	}
}

// Empty says whether the table holds no offer and no ordered list.
func (o *Offers[P]) Empty() bool { return len(o.offered) == 0 && len(o.lists) == 0 }

// clear takes chunk i of g out of q's bitmap, and the bitmap out of the table once empty.
func (o *Offers[P]) clear(q P, g GroupID, i uint32) {
	b := o.offered[q][g]
	if b == nil {
		return
	}
	b.Clear(i)
	if b.Count() == 0 {
		delete(o.offered[q], g)
		if len(o.offered[q]) == 0 {
			delete(o.offered, q)
		}
	}
}

// unlist counts one ordered list fewer for q.
func (o *Offers[P]) unlist(q P) {
	if o.listed[q]--; o.listed[q] <= 0 {
		delete(o.listed, q)
	}
}

// Groups is the groups of which some peer has an offer that in selects, in order.
func (o *Offers[P]) Groups(in func(GroupID) bool) []GroupID {
	var gs []GroupID
	for _, m := range o.offered {
		for g := range m {
			if in(g) && !slices.Contains(gs, g) {
				gs = append(gs, g)
			}
		}
	}
	slices.Sort(gs)
	return gs
}
