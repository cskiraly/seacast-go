package seacast

import "slices"

// A source paces its holding of a group it publishes (seacast.md §4.7, [P4], at SOURCE_OFFERS =
// ACK). Its holding names the chunks acknowledged so far. Each peer it pushes hears, just before
// its first chunk, a holding that names that chunk (the lead). A chunk is acknowledged at the
// first holding that names it, or at the first window timeout of a copy; it then joins the
// holding, which goes to the suppression scope, and is offered to the peers of the source's pool
// not planned to be pushed it. The core keeps the chunks acknowledged, the plan and the peers led.
// The choice of whom to push, the pool, the sends and the window's timeouts stay the binding's.
// At SOURCE_OFFERS = PUBLISH (Config.SourceOffersPublish) the holding names the chunks written so
// far instead (Written), the offers leave at publish, and an acknowledgement does nothing.

// Origin is the source's state for one group it publishes (origin[g], planned[g] and led). The
// zero value is ready to use.
type Origin[P comparable] struct {
	acked   Bits
	planned map[uint32][]P
	led     map[P]bool
}

// Plan records the peers chunk i is to be pushed to.
func (o *Origin[P]) Plan(i uint32, targets []P) {
	if o.planned == nil {
		o.planned = map[uint32][]P{}
	}
	o.planned[i] = slices.Clone(targets)
}

// Lead is the holding to send p just before its first chunk from the source, chunk i: the chunks
// acknowledged and i. ok is false once p has had its lead: it goes once per peer, whether or not
// the queue admits it.
func (o *Origin[P]) Lead(p P, i uint32) (b Bits, ok bool) {
	if o.led[p] {
		return nil, false
	}
	if o.led == nil {
		o.led = map[P]bool{}
	}
	o.led[p] = true
	b = slices.Clone(o.acked)
	b.Set(i)
	return b, true
}

// Ack is origin_acked(g, i): chunk i is acknowledged. newly is false for a chunk acknowledged
// before, which does nothing more. A chunk newly acknowledged joins the holding, which the binding
// sends to the suppression scope, and is offered to the peers of pool not planned to be pushed it.
func (o *Origin[P]) Ack(i uint32, pool []P) (offer []P, newly bool) {
	if o.acked.Has(i) {
		return nil, false
	}
	o.acked.Set(i)
	for _, p := range pool {
		if !slices.Contains(o.planned[i], p) {
			offer = append(offer, p)
		}
	}
	return offer, true
}

// Written is origin_written(g, i) at SOURCE_OFFERS = PUBLISH: chunk i left for the first time, and
// joins the holding. newly is false for a chunk the holding names already.
func (o *Origin[P]) Written(i uint32) (newly bool) {
	if o.acked.Has(i) {
		return false
	}
	o.acked.Set(i)
	return true
}

// DropBeyond is drop_beyond for the group's state once its count n is known: an acknowledgement
// or a plan of an index at or beyond n goes, so the holding names no index the group lacks.
func (o *Origin[P]) DropBeyond(n uint32) {
	for _, i := range o.acked.Indices() {
		if i >= n {
			o.acked.Clear(i)
		}
	}
	for i := range o.planned {
		if i >= n {
			delete(o.planned, i)
		}
	}
	o.acked = o.acked.Trim()
}

// Acked is the holding's bitmap, a copy: the chunks acknowledged so far.
func (o *Origin[P]) Acked() Bits { return slices.Clone(o.acked) }

// originClaims is holding_of's two claims (§1.5) for a holding bits of a group of n indices the
// node publishes: both once it names every chunk, neither before, nor while n is unknown (0). It
// tests each index below n, so a bit at or beyond n counts for nothing.
func originClaims(bits Bits, n int) (claimAll, complete bool) {
	if n <= 0 {
		return false, false
	}
	for i := range n {
		if !bits.Has(uint32(i)) { // lint:ignore uintcast -- an index below the group's count.
			return false, false
		}
	}
	return true, true
}
