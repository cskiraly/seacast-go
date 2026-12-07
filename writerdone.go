package seacast

import (
	"slices"
	"time"
)

// Finalize is the batch as it is written, just before encoding and after any delay: our probes
// settled since the pop are taken out, and SkipWrite says nothing is left, with no write to report.
// LostOnly says nothing is left but the asks the queue's loss took at the pop: nothing is written,
// and the binding reports the write with Done at its instant.
func (w *Writer) Finalize(q QueueRef, b Batch) (Batch, WriteMode) {
	var dropped []EntryItem
	b.Entry.Items, dropped = w.dropSettled(q, b.Entry.Items)
	if len(dropped) > 0 { // not written: the node's record of them goes
		w.post(q.End, Report{Kind: ReportFailed, At: w.now(), Queue: q, PopOrder: b.pop, PopStamp: b.stamp, Entry: b.Entry.ID,
			Written: dropped})
	}
	if len(b.Entry.Items) == 0 {
		if len(b.lost) > 0 {
			b.lostOnly = true
			return b, LostOnly
		}
		return b, SkipWrite
	}
	w.room.Writing(q, true)
	return b, WriteBytes
}

// dropSettled is items without our probes settled since they were asked (seacast.md §4.6's
// probe_settled) or of a group expired since their pop, a copy when it drops one, and the probes
// dropped; the other asks and items stay.
func (w *Writer) dropSettled(q QueueRef, items []EntryItem) (kept, dropped []EntryItem) {
	if !slices.ContainsFunc(items, isProbe) {
		return items, nil
	}
	we := w.endOf(q)
	if we == nil {
		return items, nil
	}
	we.mu.Lock()
	defer we.mu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()
	settled := func(it EntryItem) bool {
		if !isProbe(it) {
			return false
		}
		g, i := it.Ask.Ask.Cell.Group, it.Ask.Ask.Cell.Index
		return we.settled.has(g, i) || w.expired[g]
	}
	if !slices.ContainsFunc(items, settled) {
		return items, nil
	}
	for _, it := range items {
		if settled(it) {
			dropped = append(dropped, it)
		} else {
			kept = append(kept, it)
		}
	}
	return kept, dropped
}

func isProbe(it EntryItem) bool { return it.Ask != nil && !it.Ask.Ask.Stock && it.Ask.Ask.Flags.Probe }

// Done is the transport's outcome for b: the room's pending write clears, and the report goes to
// the node. A batch that was not written opens no promise, and with SendOnce its chunks are no
// longer recorded as sent to the peer. A LostOnly batch set no pending write.
func (w *Writer) Done(q QueueRef, b Batch, outcome WriteOutcome, at time.Time) {
	if !b.lostOnly {
		w.room.Writing(q, false)
	}
	if w.cfg.SendOnce && outcome != WriteOK {
		w.unsent(q, b, nil)
	}
	r := Report{Kind: ReportWritten, At: at, Queue: q, PopOrder: b.pop, PopStamp: b.stamp, Entry: b.Entry.ID, Chunks: b.flights,
		Written: b.Entry.Items, lost: b.lost, popped: b.popped}
	if outcome != WriteOK {
		r.Kind = ReportFailed
	} else if slices.ContainsFunc(b.Entry.Items, isProbe) {
		r.settled = w.settledProbes(q, b.Entry.Items, at)
	}
	w.post(q.End, r)
}

// Unwritten is the binding's word, after Done, that it left b's chunks named in chunks unwritten,
// by a rule of its own (an object type that writes a chunk to a peer only when it may): each one's
// flight times out at once. Its room goes back, and the node is told as of a timeout, which at the
// chunk's source acknowledges it (seacast.md's window_timeout), as the timeout would have later. A
// chunk priced at nothing was never in flight, and nothing is told of it. The room keeps one
// flight per peer and chunk, so a copy that followed another of the chunk still in flight to the
// peer ends that one's. A room that keeps its own copy of the peer's holdings forgets the chunks'
// groups, since the peer was never sent these copies. With SendOnce, the chunks are no longer
// recorded as sent to the peer, so a later copy may be written. No chunk named, none is cleared.
func (w *Writer) Unwritten(q QueueRef, b Batch, chunks []Projection, at time.Time) {
	if w.cfg.SendOnce && len(chunks) > 0 {
		w.unsent(q, b, chunks)
	}
	var out []Flight
	for _, f := range b.flights {
		if f.Bytes > 0 && slices.Contains(chunks, Projection{f.Group, f.Index}) {
			out = append(out, f)
		}
	}
	we := w.endOf(q)
	if len(out) == 0 || we == nil {
		return
	}
	we.mu.Lock()
	current := we.ref == q && we.q != nil
	we.mu.Unlock()
	if !current {
		return // the queue's close timed its flights out
	}
	fr, forgetting := w.room.(ForgettingRoom)
	for _, f := range out {
		w.room.Release(q, f.Group, []uint32{f.Index}, at)
		if forgetting {
			fr.Forget(q, f.Group)
		}
	}
	w.post(q.End, Report{Kind: ReportTimedOut, At: at, Queue: q, Chunks: out})
}

// unsent clears, with SendOnce, the record of b's chunks named in chunks, or of all of them when
// chunks is nil, as written to q's end: the binding left them unwritten, or the write failed. The
// record belongs to the end, so a batch of a queue since replaced clears it too.
func (w *Writer) unsent(q QueueRef, b Batch, chunks []Projection) {
	we := w.endOf(q)
	if we == nil {
		return
	}
	we.mu.Lock()
	defer we.mu.Unlock()
	for _, it := range b.Entry.Items {
		if c, ok := it.chunk(); ok && (chunks == nil || slices.Contains(chunks, Projection{c.Group, c.Index})) {
			we.sentTo.clear(c.Group, c.Index)
		}
	}
}

// settledProbes is the item ids of our probes among items, written at at, that settled by now,
// after Finalize. The others' write time is kept for the node (probeWrittenAt).
func (w *Writer) settledProbes(q QueueRef, items []EntryItem, at time.Time) []ItemID {
	we := w.endOf(q)
	if we == nil {
		return nil
	}
	we.mu.Lock()
	defer we.mu.Unlock()
	var out []ItemID
	for _, it := range items {
		if !isProbe(it) {
			continue
		}
		g, i := it.Ask.Ask.Cell.Group, it.Ask.Ask.Cell.Index
		if we.settled.has(g, i) {
			out = append(out, it.ID)
			continue
		}
		if we.written == nil {
			we.written = map[chunkKey]time.Time{}
		}
		we.written[chunkKey{g, i}] = at
	}
	return out
}
