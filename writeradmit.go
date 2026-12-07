package seacast

import (
	"fmt"
)

// --- Admission ---

// Enqueue admits e to end's queue: the library's push puts each chunk in an entry of its own, with
// the entry's other items riding on the first (seacast-lite.md §4.1's respond), and tries every
// fragment. Each item gets a receipt. What a full queue refuses is recovered as the spec owes it:
// a live answer is owed, a push unpushed and owed as an offer where its marks say so, a relation
// owed in order, an offer owed, and an ask dropped, opening no promise. With no queue attached,
// every item is discarded and nothing is owed: the node keeps what it must send once a queue comes.
// e's items are the writer's once admitted: the caller changes none of them, nor what an item's Ask
// points to, which the writer's goroutines read under the end's lock.
func (w *Writer) Enqueue(end End, e Entry) Admitted {
	w.mu.Lock()
	we := w.ends[end]
	for k := range e.Items {
		if e.Items[k].ID == 0 {
			w.nextItem++
			e.Items[k].ID = w.nextItem | 1<<63 // the writer's own ids, apart from the node's
		}
	}
	w.mu.Unlock()
	out := Admitted{Items: make([]ItemReceipt, len(e.Items))}
	for k, it := range e.Items {
		out.Items[k].Item = it.ID
	}
	if we == nil {
		return w.discard(end, e, out)
	}
	we.mu.Lock()
	if we.q == nil {
		we.mu.Unlock()
		return w.discard(end, e, out)
	}
	if fp, ok := we.q.(FragmentPusher); ok {
		ref := we.ref
		we.mu.Unlock()
		return w.pushParts(we, ref, fp, e, out)
	}
	chunks := 0
	for _, it := range e.Items {
		if _, ok := it.chunk(); ok {
			chunks++
		}
	}
	if chunks <= 1 { // one fragment, the entry itself
		e.Fragment = 1
		out.RPCOK = w.pushFragment(we, e, nil, out.Items)
	} else {
		frags, pos := splitEntry(e)
		out.RPCOK = true
		for f, frag := range frags {
			if !w.pushFragment(we, frag, pos[f], out.Items) {
				out.RPCOK = false // the conjunction across the splits
			}
		}
	}
	reports := w.takeEvicted(we)
	we.mu.Unlock()
	we.signal()
	for _, r := range reports {
		w.post(end, r)
	}
	return out
}

// discard answers every item of e as discarded for want of a queue, owing nothing.
func (w *Writer) discard(end End, e Entry, out Admitted) Admitted {
	for k := range out.Items {
		out.Items[k].QueueResult = QueueResult{Fate: Discarded, Cause: CauseMissingQueue}
	}
	if w.hooks.discarded != nil {
		w.hooks.discarded(end, e)
	}
	return out
}

// stale is a fragment f put after the queue that split it left, under we's lock: it goes to no
// queue, discarded for want of its queue, and each of its items is recovered as a refused one is
// (an owed answer, an unpush and its offer, an owed relation, an ask dropped), so the next queue
// writes what is owed.
func (w *Writer) stale(we *writerEnd, f Entry, rec []ItemReceipt) Admitted {
	for j, it := range f.Items {
		rec[j].Fragment = f.Fragment
		rec[j].QueueResult = QueueResult{Fate: Discarded, Cause: CauseMissingQueue, Recovery: w.recoverRefused(we, it)}
	}
	if w.hooks.discarded != nil {
		w.hooks.discarded(we.end, f)
	}
	return Admitted{Items: rec}
}

// pushParts is Enqueue through a queue that splits e itself, ref's. Each fragment it puts is
// numbered in turn and pushed under the peer lock. Once ref is no longer attached, its queue
// detached or replaced, a fragment is stale: it never goes to a queue that did not split it, and
// what it carries is recovered.
func (w *Writer) pushParts(we *writerEnd, ref QueueRef, fp FragmentPusher, e Entry, out Admitted) Admitted {
	var frag FragmentID
	put := func(f Entry) Admitted {
		frag++
		f.ID, f.Fragment = e.ID, frag
		rec := make([]ItemReceipt, len(f.Items))
		for j, it := range f.Items {
			rec[j].Item = it.ID
		}
		we.mu.Lock()
		if we.ref != ref || we.q == nil {
			out := w.stale(we, f, rec)
			we.mu.Unlock()
			we.signal() // what it recovered is owed now: the queue attached writes it
			return out
		}
		stored := w.pushFragment(we, f, nil, rec)
		reports := w.takeEvicted(we)
		we.mu.Unlock()
		we.signal()
		for _, r := range reports {
			w.post(we.end, r)
		}
		return Admitted{Items: rec, RPCOK: stored}
	}
	got := fp.PushParts(e, put)
	if len(got.Items) != len(out.Items) {
		panic(fmt.Sprintf("seacast: PushParts answered %d items of %d", len(got.Items), len(out.Items)))
	}
	for k := range got.Items {
		got.Items[k].Item = out.Items[k].Item
	}
	return got
}

// discardOne and discardEntry tell the tests' hook what the node's sends discard for want of a
// queue. They are apart from the sends so that the sends' receipts stay on the stack.
func (w *Writer) discardOne(end End, id EntryID, lane Lane, it EntryItem) {
	if w.hooks.discarded != nil {
		w.hooks.discarded(end, Entry{ID: id, Lane: lane, Items: []EntryItem{it}})
	}
}

func (w *Writer) discardEntry(end End, e Entry) {
	if w.hooks.discarded != nil {
		w.hooks.discarded(end, e)
	}
}

// pushPartsOne is a node's send through a queue that splits its own fragments: the receipt of the
// entry's first item.
func (w *Writer) pushPartsOne(we *writerEnd, ref QueueRef, fp FragmentPusher, e Entry) ItemReceipt {
	out := Admitted{Items: make([]ItemReceipt, len(e.Items))}
	for k, it := range e.Items {
		out.Items[k].Item = it.ID
	}
	return w.pushParts(we, ref, fp, e, out).Items[0]
}

// attached says whether end has a queue: a send to it now is queued, not dropped.
func (w *Writer) attached(end End) bool {
	we := w.endOfEnd(end)
	if we == nil {
		return false
	}
	we.mu.Lock()
	defer we.mu.Unlock()
	return we.q != nil
}

// whole says whether a reply to end goes to Enqueue as one logical entry: its queue splits its own
// fragments, or there is no queue, so the reply is dropped as one.
func (w *Writer) whole(end End) bool {
	w.mu.Lock()
	we := w.ends[end]
	w.mu.Unlock()
	if we == nil {
		return true
	}
	we.mu.Lock()
	defer we.mu.Unlock()
	if we.q == nil {
		return true
	}
	_, ok := we.q.(FragmentPusher)
	return ok
}

// enqueueOne is Enqueue of an entry of one item, with its one receipt: the node's own sends, without
// the receipts' slice.
func (w *Writer) enqueueOne(end End, id EntryID, lane Lane, it EntryItem) ItemReceipt {
	w.mu.Lock()
	we := w.ends[end]
	w.mu.Unlock()
	rec := [1]ItemReceipt{{Item: it.ID, QueueResult: QueueResult{Fate: Discarded, Cause: CauseMissingQueue}}}
	if we == nil {
		w.discardOne(end, id, lane, it)
		return rec[0]
	}
	we.mu.Lock()
	if we.q == nil {
		we.mu.Unlock()
		w.discardOne(end, id, lane, it)
		return rec[0]
	}
	if fp, ok := we.q.(FragmentPusher); ok {
		ref := we.ref
		we.mu.Unlock()
		return w.pushPartsOne(we, ref, fp, Entry{ID: id, Lane: lane, Items: []EntryItem{it}})
	}
	w.pushFragment(we, Entry{ID: id, Fragment: 1, Lane: lane, Items: []EntryItem{it}}, nil, rec[:])
	reports := w.takeEvicted(we)
	we.mu.Unlock()
	we.signal()
	for _, r := range reports {
		w.post(end, r)
	}
	return rec[0]
}

// enqueueEntry is Enqueue of e, which carries at most one chunk, with its receipts written to rec
// (one per item, the caller's): the node's asks, whose promises open at their write, alone or
// riding on an answer, whose refusal the writer recovers.
func (w *Writer) enqueueEntry(end End, e Entry, rec []ItemReceipt) {
	for k := range rec {
		rec[k] = ItemReceipt{Item: e.Items[k].ID, QueueResult: QueueResult{Fate: Discarded, Cause: CauseMissingQueue}}
	}
	w.mu.Lock()
	we := w.ends[end]
	w.mu.Unlock()
	if we == nil {
		w.discardEntry(end, e)
		return
	}
	we.mu.Lock()
	if we.q == nil {
		we.mu.Unlock()
		w.discardEntry(end, e)
		return
	}
	if fp, ok := we.q.(FragmentPusher); ok {
		ref := we.ref
		we.mu.Unlock()
		got := w.pushParts(we, ref, fp, e, Admitted{Items: rec})
		copy(rec, got.Items)
		return
	}
	e.Fragment = 1
	w.pushFragment(we, e, nil, rec)
	reports := w.takeEvicted(we)
	we.mu.Unlock()
	we.signal()
	for _, r := range reports {
		w.post(end, r)
	}
}

// splitEntry is the library's push of a logical entry: one chunk per fragment, the other items on
// the first; an entry with no chunk is one fragment. pos[f][j] is the place in e.Items of the j-th
// item of fragment f.
func splitEntry(e Entry) ([]Entry, [][]int) {
	var chunks, rest []int
	for k, it := range e.Items {
		if _, ok := it.chunk(); ok {
			chunks = append(chunks, k)
		} else {
			rest = append(rest, k)
		}
	}
	if len(chunks) == 0 {
		chunks = []int{-1}
	}
	var frags []Entry
	var pos [][]int
	for f, c := range chunks {
		var idx []int
		if c >= 0 {
			idx = append(idx, c)
		}
		if f == 0 {
			idx = append(idx, rest...)
		}
		fr := Entry{ID: e.ID, Fragment: FragmentID(f + 1), Lane: e.Lane}
		for _, k := range idx {
			fr.Items = append(fr.Items, e.Items[k])
		}
		frags = append(frags, fr)
		pos = append(pos, idx)
	}
	return frags, pos
}

// pushFragment pushes one fragment under we's lock and writes its items' receipts; pos maps the
// fragment's items to the logical entry's, nil when they are the same. A relation behind an owed one
// joins the owed relations without a try (seacast.md §4.1's send_relation). It says whether the
// queue stored the fragment: false, too, when nothing was left to push.
func (w *Writer) pushFragment(we *writerEnd, frag Entry, pos []int, rec []ItemReceipt) bool {
	at := func(j int) int {
		if pos == nil {
			return j
		}
		return pos[j]
	}
	if len(we.owedRelations) > 0 {
		kept := frag.Items[:0:0]
		var keptPos []int
		for j, it := range frag.Items {
			if it.relation() {
				we.owedRelations = append(we.owedRelations, it)
				rec[at(j)].Fragment = frag.Fragment
				rec[at(j)].QueueResult = QueueResult{Fate: QueueFull, Cause: CauseBehindOwed, Recovery: RecoverOwedRelation}
				continue
			}
			kept = append(kept, it)
			keptPos = append(keptPos, at(j))
		}
		frag.Items, pos = kept, keptPos
		if len(frag.Items) == 0 {
			return false
		}
	}
	we.q.Lock()
	res := we.q.Push(frag)
	we.q.Unlock()
	for _, v := range res.Evicted {
		w.recoverEvicted(we, v)
	}
	if res.Stored {
		w.stampQueued(we, frag)
		noteAsked(we, frag)
	}
	if res.Stored && frag.Lane == LaneUrgent {
		we.signalUrgent() // a room's wait ends for it (Dispatch)
	}
	for j, it := range frag.Items {
		rec[at(j)].Fragment = frag.Fragment
		if res.Stored {
			rec[at(j)].QueueResult = QueueResult{Fate: Queued}
			w.admitted(we, it)
			continue
		}
		rec[at(j)].QueueResult = QueueResult{Fate: QueueFull, Cause: CauseFull, Recovery: w.recoverRefused(we, it)}
	}
	return res.Stored
}

// admitted is an item's admission: a push recorded as pushed, withdrawing any offer owed of it,
// and our JOIN's admitted bit.
func (w *Writer) admitted(we *writerEnd, it EntryItem) {
	if c, ok := it.chunk(); ok && it.Marks&MarkPush != 0 {
		we.pushed.set(c.Group, c.Index)
		we.owed.clear(c.Group, c.Index)
		we.pushQ.set(c.Group, c.Index)
	}
	if j, ok := it.Msg.(Join); ok {
		we.joined[j.ObjectType] = true
	}
}

// recoverRefused is a refused item's recovery, under we's lock.
func (w *Writer) recoverRefused(we *writerEnd, it EntryItem) Recovery {
	switch m := it.Msg.(type) {
	case Chunk:
		switch {
		case it.Marks&MarkSolicited != 0:
			if !w.live(m.Group) {
				return RecoverNone
			}
			we.owedAnswers = append(we.owedAnswers, it)
			w.count(nrAnswerOwed, 1)
			return RecoverOwedAnswer
		case it.Marks&MarkPush != 0:
			if w.pushQueued(we, m.Group, m.Index) {
				return RecoverNone // a push of the chunk is still queued, and stays pushed
			}
			return w.unpush(we, it.Marks, m.Group, m.Index)
		}
		return RecoverNone
	case Join, Graft, Prune:
		we.owedRelations = append(we.owedRelations, it)
		return RecoverOwedRelation
	case Have:
		if m.Offer && w.live(m.Group) {
			owed := 0
			for _, i := range m.Bits.Indices() {
				if !we.pushed.has(m.Group, i) {
					owed++ // what the peer was pushed is not owed (owedOffer at the write)
				}
			}
			we.owed.or(m.Group, m.Bits.Bytes(), nil)
			w.count(nrOfferOwed, owed)
			return RecoverOwedOffer
		}
		return RecoverNone
	}
	if it.Ask != nil {
		return RecoverAskDropped
	}
	return RecoverNone
}

// pushQueued says whether we's queue holds a push of chunk i of g, a copy that survives one that
// left unwritten. Under we's lock; it takes the queue's.
func (w *Writer) pushQueued(we *writerEnd, g GroupID, i uint32) bool {
	q := we.q
	if q == nil || !we.pushQ.has(g, i) { // no push of the chunk entered the queue since the last look
		return false
	}
	q.Lock()
	defer q.Unlock()
	for _, l := range [...]Lane{LaneUrgent, LaneNormal} {
		for k := range q.Len(l) {
			for _, it := range q.At(l, k).Items {
				if c, ok := it.chunk(); ok && it.Marks&MarkPush != 0 && c.Group == g && c.Index == i {
					return true
				}
			}
		}
	}
	we.pushQ.clear(g, i)
	return false
}

// notePush adds the chunk of it to we.pushQ when it is a push. Under we's lock.
func notePush(we *writerEnd, it EntryItem) {
	if c, ok := it.chunk(); ok && it.Marks&MarkPush != 0 {
		we.pushQ.set(c.Group, c.Index)
	}
}

// startPushQ makes we.pushQ again from what we's queue holds. Under we's lock; it takes the queue's.
func startPushQ(we *writerEnd) {
	clear(we.pushQ)
	we.pushQKept = 0
	if we.q == nil {
		return
	}
	we.q.Lock()
	defer we.q.Unlock()
	for _, lane := range [2]Lane{LaneUrgent, LaneNormal} {
		for k := range we.q.Len(lane) {
			for _, it := range we.q.At(lane, k).Items {
				notePush(we, it)
			}
		}
	}
	we.pushQKept = len(we.pushQ)
}

// prunePushQ is a group's expiry at we.pushQ: the set is made again from the queue, in a map of its
// own, once it holds more than askedRebuild groups and twice what it held when last made. Under
// we's lock.
func prunePushQ(we *writerEnd) {
	if len(we.pushQ) > max(askedRebuild, 2*we.pushQKept) {
		we.pushQ = make(groupSet, 4)
		startPushQ(we)
	}
}

// unpush takes index i of g out of what was pushed to we's peer, and owes it as an offer when the
// push's marks say the peer is one to offer it to and g is live (seacast.md §5.2's unpush).
func (w *Writer) unpush(we *writerEnd, marks ChunkMarks, g GroupID, i uint32) Recovery {
	we.pushed.clear(g, i)
	w.count(nrUnpushed, 1)
	if marks&MarkOweOffer == 0 || !w.live(g) {
		return RecoverUnpushed
	}
	we.owed.set(g, i)
	w.count(nrOfferOwed, 1)
	return RecoverOwedOffer
}

// count is n counts of c, with Counted.
func (w *Writer) count(c Counter, n int) {
	if w.cfg.Counted == nil {
		return
	}
	for range n {
		w.cfg.Counted(c)
	}
}

// recoverEvicted applies the recovery of a refusal to an entry a queue removed to make room, and
// keeps it for the eviction report. A relation must never be a victim: the report says so.
func (w *Writer) recoverEvicted(we *writerEnd, v Entry) {
	w.unstampQueued(we, v)
	for _, it := range v.Items {
		if !it.relation() {
			w.recoverLate(we, it, w.recoverRefused(we, it))
		}
	}
	we.evicted = append(we.evicted, v)
}

// recoverLate notes, for the node, the effects of recovering it after its admission: a push
// unpushed, and an ask dropped, which no longer counts as queued from now on (askDropped). Under
// we's lock.
func (w *Writer) recoverLate(we *writerEnd, it EntryItem, r Recovery) {
	if c, ok := it.chunk(); ok && (r == RecoverUnpushed || r == RecoverOwedOffer) {
		we.unpushed = append(we.unpushed, Projection{Group: c.Group, Index: c.Index})
	}
	if it.Ask != nil && !it.Ask.Ask.Stock {
		if we.droppedAsks == nil {
			we.droppedAsks = map[ItemID]struct{}{}
		}
		we.droppedAsks[it.ID] = struct{}{}
	}
}

// askDropped says whether end's ask item id was evicted or retired, its report not yet taken: a
// pending removal the node's outstanding asks see at once.
func (w *Writer) askDropped(end End, id ItemID) bool {
	w.mu.Lock()
	we := w.ends[end]
	w.mu.Unlock()
	if we == nil {
		return true
	}
	we.mu.Lock()
	defer we.mu.Unlock()
	_, in := we.droppedAsks[id]
	return in
}

// forgetDropped is the node's taking of the report that named ask item id as dropped.
func (w *Writer) forgetDropped(end End, id ItemID) {
	w.mu.Lock()
	we := w.ends[end]
	w.mu.Unlock()
	if we == nil {
		return
	}
	we.mu.Lock()
	delete(we.droppedAsks, id)
	we.mu.Unlock()
}

// pushedTo says whether chunk i of g counts as pushed to end's peer now: a push of it admitted and
// not unpushed since.
func (w *Writer) pushedTo(end End, g GroupID, i uint32) bool {
	w.mu.Lock()
	we := w.ends[end]
	w.mu.Unlock()
	if we == nil {
		return false
	}
	we.mu.Lock()
	defer we.mu.Unlock()
	return we.pushed.has(g, i)
}

// takeEvicted is the eviction reports to post once we's lock is let go.
func (w *Writer) takeEvicted(we *writerEnd) []Report {
	if len(we.evicted) == 0 {
		if len(we.unpushed) == 0 {
			return nil
		}
		r := Report{Kind: ReportUnpushed, At: w.now(), Queue: we.ref, Unpushed: we.unpushed}
		we.unpushed = nil
		return []Report{r}
	}
	r := Report{Kind: ReportEvicted, At: w.now(), Queue: we.ref, Evicted: we.evicted, Unpushed: we.unpushed}
	we.unpushed = nil
	for _, v := range we.evicted {
		r.Entries = append(r.Entries, v.ID)
		for _, it := range v.Items {
			if it.Ask != nil {
				r.EvictedAsks = append(r.EvictedAsks, *it.Ask)
			}
			if it.relation() {
				r.RelationEvicted = true
			}
		}
	}
	we.evicted = nil
	return []Report{r}
}
