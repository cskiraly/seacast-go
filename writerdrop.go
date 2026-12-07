package seacast

import (
	"slices"
)

// discardQueued is discard_queued(g) (seacast-lite.md §4.6): g's chunks, offers and asks leave every
// queue, and the offers and answers owed of g go; its holdings stay, unless holdings is set
// (Config.DiscardHoldings), when they leave too. It returns the entries it changed. A writer
// waiting for room keeps waiting.
func (w *Writer) discardQueued(g GroupID, holdings bool) int {
	of := func(it EntryItem) bool {
		switch m := it.Msg.(type) {
		case Chunk:
			return m.Group == g
		case Have:
			return (m.Offer || holdings) && m.Group == g
		}
		return it.Ask != nil && !it.Ask.Ask.Stock && it.Ask.Ask.Cell.Group == g
	}
	n := 0
	for _, we := range w.endList() {
		we.mu.Lock()
		delete(we.owed, g)
		delete(we.pushed, g) // its pushes queued go unwritten
		we.owedAnswers = slices.DeleteFunc(we.owedAnswers, func(it EntryItem) bool { return it.Msg.(Chunk).Group == g })
		n += takeQueued(we, of, nil)
		we.mu.Unlock()
	}
	return n
}

// endList is the writer's ends now.
func (w *Writer) endList() []*writerEnd {
	w.mu.Lock()
	defer w.mu.Unlock()
	ends := make([]*writerEnd, 0, len(w.ends))
	for _, we := range w.ends {
		ends = append(ends, we)
	}
	return ends
}

// takeQueued takes the items that of names out of we's queue, under we's lock, and passes each to
// taken when it is set. An entry left with no item leaves the queue; one left with some is replaced
// by a copy, so an adapter's array is not edited. A take wakes the writer, whose entry may now fit
// the room it waited for, or be gone. It returns the entries changed.
func takeQueued(we *writerEnd, of func(EntryItem) bool, taken func(EntryItem)) int {
	q := we.q
	if q == nil {
		return 0
	}
	n := 0
	defer func() {
		if n > 0 {
			we.signal()
		}
	}()
	q.Lock()
	defer q.Unlock()
	for _, lane := range [2]Lane{LaneUrgent, LaneNormal} {
		for k := q.Len(lane) - 1; k >= 0; k-- {
			e := q.At(lane, k)
			var kept []EntryItem
			changed := false
			for j, it := range e.Items {
				if !of(it) {
					if changed {
						kept = append(kept, it)
					}
					continue
				}
				if !changed {
					changed = true
					kept = append(make([]EntryItem, 0, len(e.Items)-1), e.Items[:j]...)
				}
				if taken != nil {
					taken(it)
				}
			}
			if !changed {
				continue
			}
			n++
			if len(kept) == 0 {
				q.Remove(lane, k)
			} else {
				e.Items = kept
				q.Replace(lane, k, e)
			}
		}
	}
	return n
}

// endAsk is an ask item that was queued to end.
type endAsk struct {
	end End
	ask AskItem
}

// dropAsks takes the node's asks that drop names out of the queues of ends, unwritten, and returns
// them. The host's asks stay.
func dropAsks(ends []*writerEnd, drop func(AskItem) bool) []endAsk {
	var out []endAsk
	for _, we := range ends {
		we.mu.Lock()
		takeQueued(we, func(it EntryItem) bool {
			return it.Ask != nil && !it.Ask.Ask.Stock && drop(*it.Ask)
		}, func(it EntryItem) { out = append(out, endAsk{we.end, *it.Ask}) })
		we.mu.Unlock()
	}
	return out
}

// dropStopAsks takes the node's asks of g that stop-pull drops (stopAskGroup), and that drop names
// besides, out of the queues of ends, unwritten, and returns them. A queue whose asked lacks g holds
// none and is passed by. With whole, drop names every one of them, and g leaves the asked of each
// queue it took them from.
func dropStopAsks(ends []*writerEnd, g GroupID, drop func(AskItem) bool, whole bool) []endAsk {
	var out []endAsk
	for _, we := range ends {
		we.mu.Lock()
		if _, ok := we.asked[g]; ok {
			takeQueued(we, func(it EntryItem) bool {
				ag, ok := stopAskGroup(it)
				return ok && ag == g && drop(*it.Ask)
			}, func(it EntryItem) { out = append(out, endAsk{we.end, *it.Ask}) })
			if whole {
				delete(we.asked, g)
			}
		}
		we.mu.Unlock()
	}
	return out
}

// dropQueuedAsks is stop_pull at the writers: the node's asks of g leave every queue unwritten, a
// probe's excepted (gated, seacast.md §4.6, which exempts the probe's asks). It returns the asks
// taken.
func (w *Writer) dropQueuedAsks(g GroupID) []endAsk {
	return dropStopAsks(w.endList(), g, func(AskItem) bool { return true }, true)
}

// dropCellAsks takes the node's asks of chunk i of g out of every queue, unwritten, a probe's
// excepted: the cell passed stop-pull while our probe of it waited, and is pulled from nobody once
// the probe is settled (gated, seacast.md §4.6). It returns the asks taken.
func (w *Writer) dropCellAsks(g GroupID, i uint32) []endAsk {
	return dropStopAsks(w.endList(), g, func(a AskItem) bool { return a.Ask.Cell.Index == i }, false)
}

// dropTiedAsks takes the node's asks of chunk i of g out of end's queue, unwritten, a probe's too: the
// peer's copy of the chunk waits in a tie (filter_entry's tied_to_root, seacast-lite.md §7.2). It
// returns the asks taken.
func (w *Writer) dropTiedAsks(end End, g GroupID, i uint32) []endAsk {
	w.mu.Lock()
	we := w.ends[end]
	w.mu.Unlock()
	if we == nil {
		return nil
	}
	return dropAsks([]*writerEnd{we}, func(a AskItem) bool { return a.Ask.Cell.Group == g && a.Ask.Cell.Index == i })
}

// DropStockAsks takes the asks of stock message id out of end's queue, unwritten, as the host drops
// the offer they answered (seacast.md §4.2's bullet): each stock ask of id (an AskItem with Stock)
// with its item, and, through strip, those the host's own parts carry (an item's Wire), in the
// queue and in the answers and relations owed for a replay. strip returns the part without id's
// asks and how many it took, nil when nothing else is left in it; nil strip leaves the parts alone.
// strip runs under the end's and the queue's locks: it must not call the writer, and it returns a
// new part instead of changing one in place, which another queue may share. An item left with
// nothing goes, and an entry left with no item; an owed answer or relation keeps its item. The
// node's own asks stay, which the node drops itself, and so does a batch the writer has popped. A
// drop that took any wakes the writer, whose entry may now fit the room it waited for. It returns
// how many asks it took.
func (w *Writer) DropStockAsks(end End, id string, strip func(wire any) (rest any, took int)) int {
	w.mu.Lock()
	we := w.ends[end]
	w.mu.Unlock()
	if we == nil {
		return 0
	}
	we.mu.Lock()
	n := dropStockAsks(we, id, strip)
	we.mu.Unlock()
	if n > 0 {
		we.signal()
	}
	return n
}

// dropStockAsks is DropStockAsks at we, under we's lock.
func dropStockAsks(we *writerEnd, id string, strip func(wire any) (rest any, took int)) int {
	n := 0
	if strip != nil {
		for _, owed := range [2][]EntryItem{we.owedAnswers, we.owedRelations} {
			for k := range owed {
				if owed[k].Wire == nil {
					continue
				}
				if rest, took := strip(owed[k].Wire); took > 0 {
					owed[k].Wire = rest
					n += took
				}
			}
		}
	}
	q := we.q
	if q == nil {
		return n
	}
	q.Lock()
	defer q.Unlock()
	for _, lane := range [2]Lane{LaneUrgent, LaneNormal} {
		for k := q.Len(lane) - 1; k >= 0; k-- {
			e := q.At(lane, k)
			var kept []EntryItem
			changed := false
			for j, it := range e.Items {
				took := 0
				if a := it.Ask; a != nil && a.Ask.Stock && a.Ask.WireID == id {
					took, it = 1, EntryItem{}
				} else if it.Wire != nil && strip != nil {
					var rest any
					if rest, took = strip(it.Wire); took > 0 {
						it.Wire = rest
					}
				}
				if took == 0 {
					if changed {
						kept = append(kept, it)
					}
					continue
				}
				n += took
				if !changed {
					changed = true
					kept = append(make([]EntryItem, 0, len(e.Items)), e.Items[:j]...)
				}
				if it.Msg != nil || it.Ask != nil || it.Wire != nil {
					kept = append(kept, it)
				}
			}
			if !changed {
				continue
			}
			if len(kept) == 0 {
				q.Remove(lane, k)
			} else {
				e.Items = kept
				q.Replace(lane, k, e)
			}
		}
	}
	return n
}
