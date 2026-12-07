package seacast

import (
	"context"
	"errors"
	"slices"
	"time"
)

// --- Dispatch ---

// Batch is one pop's batch on its way to the transport: a popped entry, or the offers owed to an
// end whose queue was empty (Entry). lost is the asks the queue's loss took at the pop (AskLoss),
// and popped the batch's items before the loss, when it took any; lostOnly says Finalize found
// nothing but lost asks.
type Batch struct {
	// Entry is what the batch carries: the popped entry, filtered on the normal lane
	// (filter_entry), or an empty one when the queue had none, with the offers owed to the end
	// joined and without the asks the queue's loss took; in the batch Finalize returns, what the
	// binding is to write, less the chunks it then leaves unwritten by a rule of its own
	// (Unwritten).
	Entry    Entry
	queue    QueueRef
	pop      uint64
	stamp    uint64
	flights  []Flight
	lost     []EntryItem
	popped   []EntryItem
	lostOnly bool
}

// WriteMode is Finalize's answer: write the batch's bytes, or nothing. LostOnly is nothing to write
// but asks the queue's loss took at the pop: the binding writes nothing and reports the write with
// Done at the instant it would have written, which accounts for them.
type WriteMode uint8

const (
	WriteBytes WriteMode = iota + 1 // write the batch's bytes, then report the write with Done
	SkipWrite                       // nothing is left to write, and no write to report
	LostOnly                        // nothing to write but lost asks: report the write with Done
)

// WriteOutcome is the binding's answer for a batch (Done). The writer takes WriteFailed and
// WriteAborted alike, as a batch not written; a binding may tell them apart for its link, as
// package driver does, which takes the link down on WriteFailed only.
type WriteOutcome uint8

const (
	WriteOK      WriteOutcome = iota + 1 // the transport took the batch, or it had nothing to write
	WriteFailed                          // the transport failed to write it
	WriteAborted                         // its write was given up, its link going down
)

// ReportKind is what a report tells.
type ReportKind uint8

const (
	// ReportWritten: a batch was written, or had nothing to write (WriteOK); its asks' promises
	// start.
	ReportWritten ReportKind = iota + 1
	// ReportFailed: a batch's write failed or was aborted, or Finalize took our settled probes out
	// of it (Written: those probes); nothing of it is known to have left.
	ReportFailed
	// ReportEvicted: a queue removed entries to make room; the writer recovered them.
	ReportEvicted
	// ReportTimedOut: a flight timed out: its room went back with no holding in time, or the
	// binding left its chunk unwritten (Unwritten).
	ReportTimedOut
	// ReportRetired: a queue detached or replaced still held entries; the writer recovered them.
	ReportRetired
	// ReportUnpushed: pushes were unpushed at their pop (projection, [c12]).
	ReportUnpushed
)

// Report is the writer's news for the node, which takes it on its own goroutine (Node.Written).
type Report struct {
	Kind        ReportKind // what the report tells
	At          time.Time  // Done's instant, a timeout's, or else the writer's clock at the report
	Queue       QueueRef   // the queue the report is about
	PopOrder    uint64     // the batch's pop, numbered from 1 in the writer's order; 0 for no batch
	PopStamp    uint64     // the host's stamp of the batch's pop (WriterConfig.PopStamp); 0 without one
	Entry       EntryID    // the batch written, or not
	Entries     []EntryID  // the entries evicted, or left in a retired queue
	Evicted     []Entry    // those entries, which the writer recovered
	EvictedAsks []AskItem  // the asks those entries carried
	// RelationEvicted: the queue evicted a JOIN, GRAFT or PRUNE, which it must not.
	RelationEvicted bool
	// Unpushed is the pushes unpushed after their admission (eviction, retirement, projection): the
	// node's record of them goes, unless a later push of the chunk counts now (Writer's pushed).
	Unpushed []Projection
	// Written is the batch's items as it carried them: taken by the transport (ReportWritten), its
	// asks opening their promises, or not (ReportFailed). It still names a chunk that the binding
	// leaves unwritten after Done (Unwritten). The binding leaves the batch as it is after Done.
	Written []EntryItem
	// Chunks is the batch's flights, the chunks it carried that the room priced above nothing, with
	// their room (Done's reports, the batch written or not), or the flights timed out
	// (ReportTimedOut): at their timeout, or at once for the chunks the binding left unwritten,
	// whose room goes back if the room still holds it.
	Chunks []Flight
	// settled is the probes among Written that settled between Finalize and the write's end.
	settled []ItemID
	// lost and popped are the batch's asks the queue's loss took at the pop, and its items as
	// popped, before the loss (Batch).
	lost, popped []EntryItem
}

// WrittenAsks calls f with each ask the report's write carried, in order.
func (r Report) WrittenAsks(f func(AskItem)) {
	for _, it := range r.Written {
		if it.Ask != nil {
			f(*it.Ask)
		}
	}
}

// AccountedAsks calls f with each ask a successful write accounts for, in the order of the pop:
// those its bytes carried and those the queue's loss took at the pop (AskLoss), which count as
// written and lost on the wire. A failed report accounts for none.
func (r Report) AccountedAsks(f func(AskItem)) {
	if r.Kind != ReportWritten {
		return
	}
	if len(r.lost) == 0 {
		r.WrittenAsks(f)
		return
	}
	for _, it := range r.popped {
		if it.Ask == nil {
			continue
		}
		id := it.ID
		of := func(x EntryItem) bool { return x.ID == id }
		if slices.ContainsFunc(r.lost, of) || slices.ContainsFunc(r.Written, of) {
			f(*it.Ask)
		}
	}
}

// lostAsks calls f with each ask the queue's loss took at the batch's pop, in order.
func (r Report) lostAsks(f func(AskItem)) {
	for _, it := range r.lost {
		f(*it.Ask)
	}
}

// LiveProbes calls f with each of our probes a successful write carried, in order: those still
// unsettled when the write ended, whose wait starts at the write (seacast.md §4.6, R5). A failed
// report has none.
func (r Report) LiveProbes(f func(AskItem)) {
	if r.Kind != ReportWritten {
		return
	}
	for _, it := range r.Written {
		if isProbe(it) && !slices.Contains(r.settled, it.ID) {
			f(*it.Ask)
		}
	}
}

// Dispatch is the next entry to write to q's end (seacast.md §4.11's next_to_send): owed relations
// and an owed answer queued first while there is room, the urgent lane, owed offers on their own
// when the normal lane is empty, then the normal entry chosen (§4.12) with its room taken, filtered.
// Owed offers ride on what leaves. It waits for work or room until ctx ends.
//
// A room whose Before waits (a binding's hose) is waited on without locks, for a grant, an urgent
// entry or ctx's end. The writer then starts again from the owed work and the urgent lane, and keeps
// a grant for its next normal selection; a grant that comes after the queue left goes back once.
//
// The dispatchers of an end's queues, old and new, wait for the same wake and the same urgent
// signal. One whose queue was replaced may take a signal meant for the queue now attached: it
// passes the signal on as it leaves.
func (w *Writer) Dispatch(ctx context.Context, q QueueRef) (Batch, error) {
	var woke, wokeUrgent *writerEnd // the end whose wake, or urgent signal, this dispatch took last
	for {
		b, state, wait, err := w.next(q)
		if err != nil {
			if errors.Is(err, ErrStaleQueue) {
				if woke != nil {
					woke.signal()
				}
				if wokeUrgent != nil {
					wokeUrgent.signalUrgent()
				}
			}
			return b, err
		}
		if state == dispatchReady {
			return b, nil
		}
		if w.hooks.idle != nil {
			w.hooks.idle(q)
		}
		we := w.endOf(q)
		if we == nil {
			return Batch{}, ErrStaleQueue
		}
		woke, wokeUrgent = nil, nil
		if wait != nil {
			g, urgent, err := wait(ctx, we.urgent)
			if err != nil {
				return Batch{}, err
			}
			if urgent {
				wokeUrgent = we
			}
			if g != nil && !w.hold(we, q, g) {
				if urgent {
					we.signalUrgent()
				}
				return Batch{}, ErrStaleQueue
			}
			continue
		}
		select {
		case <-we.wake:
			woke = we
		case <-ctx.Done():
			return Batch{}, ctx.Err()
		}
	}
}

// Poll is Dispatch without the wait, for a driver that runs its writers in turn: ok is false when
// the writer has nothing to write now or waits for room. A room whose Before waits needs Dispatch.
func (w *Writer) Poll(q QueueRef) (Batch, bool, error) {
	b, state, _, err := w.next(q)
	return b, state == dispatchReady, err
}

// hold keeps g, a room's grant from a wait, for q's next normal selection; if q is no longer its
// end's queue, g goes back and hold says false. A grant beyond the one held goes back too.
func (w *Writer) hold(we *writerEnd, q QueueRef, g Grant) bool {
	we.mu.Lock()
	cur := we.ref == q && we.q != nil
	keep := cur && we.grant == nil
	if keep {
		we.grant = g
	}
	we.mu.Unlock()
	if !keep {
		w.giveBack(q, g)
	}
	return cur
}

type dispatchState uint8

const (
	dispatchReady dispatchState = iota + 1
	dispatchIdle
	dispatchWait
)

// isCurrent says whether q is its end's attached queue now.
func (w *Writer) isCurrent(q QueueRef) bool {
	we := w.endOf(q)
	if we == nil {
		return false
	}
	we.mu.Lock()
	defer we.mu.Unlock()
	return we.ref == q && we.q != nil
}

func (w *Writer) endOf(q QueueRef) *writerEnd {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.ends[q.End]
}

func (w *Writer) next(ref QueueRef) (Batch, dispatchState, RoomWait, error) {
	we := w.endOf(ref)
	if we == nil {
		return Batch{}, 0, nil, ErrStaleQueue
	}
	we.mu.Lock()
	defer func() {
		reports := w.takeEvicted(we)
		we.mu.Unlock()
		for _, r := range reports {
			w.post(ref.End, r)
		}
	}()
	if we.ref != ref || we.q == nil {
		return Batch{}, 0, nil, ErrStaleQueue
	}
	q := we.q
	for {
		w.queueOwed(we)
		q.Lock()
		if q.Len(LaneUrgent) > 0 {
			e := q.Remove(LaneUrgent, 0)
			q.Unlock()
			if out, ok := w.finish(we, e, nil); ok {
				return out, dispatchReady, nil, nil
			}
			continue
		}
		if q.Len(LaneNormal) == 0 {
			q.Unlock()
			if we.grant != nil { // an empty queue: the unused grant goes back
				w.giveBack(ref, we.grant)
				we.grant = nil
			}
			if out, ok := w.finish(we, Entry{}, nil); ok {
				return out, dispatchReady, nil, nil
			}
			w.room.Leave(ref)
			return Batch{}, dispatchIdle, nil, nil
		}
		if we.grant == nil {
			if wait := w.room.Before(ref, dataWaits(q)); wait != nil {
				q.Unlock()
				select { // an urgent signal from before this check is stale: the lane was read
				case <-we.urgent:
				default:
				}
				return Batch{}, dispatchWait, wait, nil
			}
		}
		k := w.choose(q)
		entry := q.At(LaneNormal, k)
		chunk := entry.chunkItem() >= 0
		need := 0
		if chunk {
			need = q.WireSize(ref.End, entry)
		}
		var grant Grant
		if chunk {
			g, ok := w.room.Take(ref, we.grant, need)
			if !ok {
				q.Unlock()
				return Batch{}, dispatchWait, nil, nil
			}
			grant, we.grant = g, nil
		} else if we.grant != nil { // a normal pop that sends no chunk: the grant goes back
			w.giveBack(ref, we.grant)
			we.grant = nil
		}
		q.Remove(LaneNormal, k)
		q.Unlock()
		out := w.filter(we, entry)
		var flights []Flight // the flights that take bytes, which the batch's report names
		if chunk {
			sent := we.fbuf[:0]
			if c := out.chunkItem(); c >= 0 {
				ch, _ := out.Items[c].chunk()
				sent = append(sent, Flight{Item: out.Items[c].ID, Group: ch.Group, Index: ch.Index, Bytes: need, Marks: out.Items[c].Marks})
				if need > 0 {
					flights = slices.Clone(sent)
				}
			}
			w.room.Settle(ref, grant, sent, w.now())
		}
		if len(out.Items) == 0 {
			continue // nothing was left of the entry: start again from the urgent lane
		}
		if b, ok := w.finish(we, out, flights); ok {
			return b, dispatchReady, nil, nil
		}
	}
}

// dataWaits says whether q's normal lane holds data the room's wait counts: an entry with a chunk
// or a binding's data, but no replayed answer behind the first entry that is neither a replay nor
// the protocol's chunks, which it may not pass (replayLead). Under q's lock.
func dataWaits(q Queue) bool {
	n, lead := q.Len(LaneNormal), replayLead(q)
	for k := range n {
		e := q.At(LaneNormal, k)
		if e.replay() && k >= lead {
			continue
		}
		if e.data() {
			return true
		}
	}
	return false
}

// replayLead is the place of q's first normal entry that is neither a replayed answer nor the
// protocol's chunks alone: a replayed answer behind it waits for it, and is neither chosen past it
// nor counted for the room's wait (dataWaits). Under q's lock.
func replayLead(q Queue) int {
	n := q.Len(LaneNormal)
	for k := range n {
		if e := q.At(LaneNormal, k); !e.replay() && !e.payload() {
			return k
		}
	}
	return n
}

// queueOwed is queue_owed_relations and the owed answers of next_to_send, under we's lock: owed
// relations in order while the queue takes them, a JOIN on the urgent lane, then the owed answers
// while the queue takes them, each marked a replay, which takes no place from a later push. Each
// answer owed when the pass starts is replayed at most once in it: a queue that evicts an answer
// for the replay makes that one owed in turn, for the next pass.
func (w *Writer) queueOwed(we *writerEnd) {
	for len(we.owedRelations) > 0 {
		it := we.owedRelations[0]
		lane := LaneNormal
		if _, ok := it.Msg.(Join); ok {
			lane = LaneUrgent
		}
		we.q.Lock()
		res := we.q.Push(Entry{Lane: lane, Items: []EntryItem{it}})
		we.q.Unlock()
		for _, v := range res.Evicted {
			w.recoverEvicted(we, v)
		}
		if !res.Stored {
			break
		}
		we.owedRelations = we.owedRelations[1:]
		w.admitted(we, it)
	}
	for n := len(we.owedAnswers); n > 0 && len(we.owedAnswers) > 0; n-- {
		it := we.owedAnswers[0]
		if !w.live(it.Msg.(Chunk).Group) {
			we.owedAnswers = we.owedAnswers[1:]
			continue
		}
		it.Marks |= MarkReplay
		we.q.Lock()
		res := we.q.Push(Entry{Lane: LaneNormal, Items: []EntryItem{it}})
		we.q.Unlock()
		for _, v := range res.Evicted {
			w.recoverEvicted(we, v)
		}
		if !res.Stored {
			break
		}
		notePush(we, it)
		we.owedAnswers = we.owedAnswers[1:]
	}
}

// choose is seacast.md §4.12's choice among the normal lane: a control-only head goes at once; a
// source's own chunks first, the rarest with PickRarest; then with PickRarest the rarest up to the
// first control-only entry, else the head. An entry with a binding's data item (MarkData, as a
// stock publish) is not control-only: without a chunk it is no candidate, and the scans pass over
// it; with chunks it counts as its first chunk, as any entry does. An entry that carries a
// relation beside its chunk is a candidate only if no earlier entry carries one: the relations keep
// their order (§4.1). A replayed answer behind replayLead is no candidate. Under the queue's lock.
func (w *Writer) choose(q Queue) int {
	n := q.Len(LaneNormal)
	if !q.At(LaneNormal, 0).data() {
		return 0
	}
	firstRel := n // the first entry that carries a relation
	for k := range n {
		if slices.ContainsFunc(q.At(LaneNormal, k).Items, EntryItem.relation) {
			firstRel = k
			break
		}
	}
	movable := func(k int, e Entry) bool {
		return k <= firstRel || !slices.ContainsFunc(e.Items, EntryItem.relation)
	}
	var own []int
	for k := range n {
		e := q.At(LaneNormal, k)
		if c := e.chunkItem(); c >= 0 && e.Items[c].Marks&MarkOwn != 0 && e.Items[c].Marks&MarkSolicited == 0 && movable(k, e) {
			own = append(own, k)
		}
	}
	if len(own) > 0 {
		return w.pick(q, own)
	}
	if w.cfg.pickOrder() != PickRarest {
		return 0
	}
	var ks []int
	lead := replayLead(q)
	for k := range n {
		e := q.At(LaneNormal, k)
		if !e.data() {
			break
		}
		if e.chunkItem() < 0 {
			continue
		}
		if movable(k, e) && !(e.replay() && k >= lead) {
			ks = append(ks, k)
		}
	}
	if len(ks) == 0 {
		return 0
	}
	return w.pick(q, ks)
}

// pick is PickOrder's choice among the entries ks: with PickRarest the rarest, the earliest on a
// tie; with PickQueued the earliest. An entry's holders are the peers whose record holds its index,
// which holders counts.
func (w *Writer) pick(q Queue, ks []int) int {
	if w.cfg.pickOrder() != PickRarest {
		return ks[0]
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	best, bestK := -1, ks[0]
	for _, k := range ks {
		e := q.At(LaneNormal, k)
		c, _ := e.Items[e.chunkItem()].chunk()
		if h := w.holdersOf(c.Group, c.Index); best < 0 || h < best {
			best, bestK = h, k
		}
	}
	return bestK
}

// filter is filter_entry, under we's lock: a chunk the peer came to hold is dropped [c8], a push the
// peer reaches its threshold without is unpushed [c12], and an ask for a chunk the node holds, or of
// a group past its lifetime, is dropped. Control rides on and survives.
func (w *Writer) filter(we *writerEnd, e Entry) Entry {
	w.mu.Lock()
	has := w.peerHas[we.end]
	// kept is e's items until one is dropped, and from then a copy: the items may be a fragment of a
	// queue's own entry, which it still reads.
	kept, copied := e.Items, false
	drop := func(k int) {
		if !copied {
			kept, copied = append(make([]EntryItem, 0, len(e.Items)), e.Items[:k]...), true
		}
	}
	for k, it := range e.Items {
		if c, ok := it.chunk(); ok {
			solicited := it.Marks&MarkSolicited != 0
			exempt := solicited && we.exempt.has(c.Group, c.Index) // our answer to the peer's probe
			if w.cfg.Cancel && !exempt && has.has(c.Group, c.Index) {
				w.count(nrCancelled, 1)
				w.notePopped(we, it, PopCancelled)
				drop(k)
				continue
			}
			if exempt {
				we.exempt.clear(c.Group, c.Index) // spent by this answer, written or dropped below
			}
			if w.cfg.SendOnce && we.sentTo.has(c.Group, c.Index) {
				w.count(nrSentOnce, 1) // a copy kept for the peer earlier, at this pop or one not failed
				w.notePopped(we, it, PopSentOnce)
				drop(k)
				continue
			}
			if w.cfg.SendOnce && !w.cfg.Project {
				we.sentTo.set(c.Group, c.Index)
			}
			if w.cfg.Project {
				if !solicited && w.projected(we, has, c.Group) {
					w.mu.Unlock()
					r := RecoverNone // a push of the chunk still queued stays pushed
					if !w.pushQueued(we, c.Group, c.Index) {
						r = w.unpush(we, it.Marks, c.Group, c.Index)
					}
					w.recoverLate(we, it, r)
					w.mu.Lock()
					w.notePopped(we, it, PopProjected)
					drop(k)
					continue
				}
				we.sentTo.set(c.Group, c.Index)
			}
			w.notePopped(we, it, PopKept)
		}
		if a := it.Ask; a != nil && !a.Ask.Stock {
			g, i := a.Ask.Cell.Group, a.Ask.Cell.Index
			waits := a.Ask.Flags.Probe && we.waits.has(g, i) // our probe still waiting (probe_waits)
			if w.expired[g] || w.mine.has(g, i) && !waits {
				drop(k)
				continue
			}
		}
		if copied {
			kept = append(kept, it)
		}
	}
	w.mu.Unlock()
	e.Items = kept
	return e
}

// projected is [c12], under w.mu: the peer reaches g's threshold with what it holds and what is on
// its way, FAN_IN copies counted for each sent and not held.
func (w *Writer) projected(we *writerEnd, has groupSet, g GroupID) bool {
	if w.cfg.Need == nil {
		return false
	}
	return projected(has[g], we.sentTo[g], w.cfg.Need(g), w.cfg.FanIn)
}

// finish adds the owed offers to e (with_owed), records the offers that leave (noted), and makes the
// batch; ok is false when nothing is left to write. Under we's lock.
func (w *Writer) finish(we *writerEnd, e Entry, flights []Flight) (Batch, bool) {
	gs := make([]GroupID, 0, len(we.owed))
	for g := range we.owed {
		gs = append(gs, g)
	}
	slices.Sort(gs)
	var carried GroupID
	var carriedIdx uint32
	hasChunk := false
	if c := e.chunkItem(); c >= 0 {
		ch, _ := e.Items[c].chunk()
		carried, carriedIdx, hasChunk = ch.Group, ch.Index, true
	}
	// The entry's array may be shared, as a fragment's whose tail the queue still holds: the
	// offers go into an array of the batch's own.
	e.Items = slices.Clip(e.Items)
	w.mu.Lock()
	has := w.peerHas[we.end]
	for _, g := range gs {
		var carry []uint32
		if hasChunk && carried == g {
			carry = []uint32{carriedIdx}
		}
		b := owedOffer(we.owed[g], we.pushed[g], has[g], carry)
		delete(we.owed, g)
		if k := b.Count(); k > 0 {
			e.Items = append(e.Items, EntryItem{Msg: Have{Group: g, Bits: b, Offer: true}})
			w.count(nrOwedSent, k)
		}
	}
	// The queue's loss takes its asks now, after the owed work joined: a batch it leaves with
	// nothing but lost asks still goes to the binding, to account for them.
	var lost, popped []EntryItem
	if l, ok := we.q.(AskLoss); ok && len(e.Items) > 0 {
		w.mu.Unlock()
		e.Items, lost, popped = loseAsks(l, we.end, e.Items)
		w.mu.Lock()
	}
	if len(e.Items) == 0 && len(lost) == 0 {
		w.mu.Unlock()
		return Batch{}, false
	}
	w.popOrder++
	pop := w.popOrder
	var stamp uint64
	if w.cfg.PopStamp != nil {
		stamp = w.cfg.PopStamp()
	}
	w.mu.Unlock()
	for _, it := range e.Items {
		if h, ok := it.Msg.(Have); ok && h.Offer {
			we.offeredTo.or(h.Group, h.Bits.Bytes(), nil)
		}
	}
	return Batch{Entry: e, queue: we.ref, pop: pop, stamp: stamp, flights: flights, lost: lost, popped: popped}, true
}

// loseAsks is items without the asks l's loss takes, in order, the asks it took, and items as they
// were when it took any. A batch it takes nothing from is left as it is.
func loseAsks(l AskLoss, end End, items []EntryItem) (kept, lost, popped []EntryItem) {
	for k, it := range items {
		lose := it.Ask != nil && l.LoseAsk(end, *it.Ask)
		switch {
		case lose:
			if lost == nil {
				kept = append(make([]EntryItem, 0, len(items)-1), items[:k]...)
			}
			lost = append(lost, it)
		case lost != nil:
			kept = append(kept, it)
		}
	}
	if lost == nil {
		return items, nil, nil
	}
	return kept, lost, items
}
