package seacast

import "cmp"

// drop_beyond (seacast-lite.md §4.2, §8.2): once a group's count is known, what named an index of
// it the count has not, while the count was unknown, goes. That is the offers of the index, an ask
// of it still queued, its promises, its tries and the last resort's count, under every key that
// names it, and the ties to it. The binding calls it where the count becomes known (seacast.md's
// fill). The queue and the binding's part of close_promises stay the binding's.

// beyondEnv is what drop_beyond asks of the binding.
type beyondEnv interface {
	// Unqueue removes an ask of chunk i of g still queued to any connection (drop_offer's part
	// that is the queue's, for every connection).
	Unqueue(g GroupID, i uint32)
	// ClosePromises is close_promises(g, i), as on_chunk calls it: every promise of the chunk
	// closes, and its offers and the last resort's count go.
	ClosePromises(g GroupID, i uint32)
}

// dropBeyond is drop_beyond(g), g's count n now known: each index of g at or past n that a peer
// offered or the node asked for, in index order, leaves the queue, its tries go and its promises
// close; then every tie to an index of g at or past n goes.
func dropBeyond[P cmp.Ordered](env beyondEnv, offers *Offers[P], asks *Asks[P], ties *Ties[P], g GroupID, n uint32) {
	var idx Bits
	for _, i := range offers.Beyond(g, n) {
		idx.Set(i)
	}
	for _, i := range asks.Beyond(g, n) {
		idx.Set(i)
	}
	for _, i := range idx.Indices() {
		env.Unqueue(g, i)
		asks.Forget(g, i)
		env.ClosePromises(g, i)
	}
	ties.DropBeyond(g, n)
}
