package seacast

import (
	"sync"
	"time"
)

// writerEnd is one end's writer state. The owed work and the push records belong to the exchange,
// not to one queue: a queue attached in place of another keeps them.
type writerEnd struct {
	mu            sync.Mutex // the peer lock
	end           End
	fbuf          [1]Flight // the flight a pop hands the room (Settle copies it), under mu
	ref           QueueRef
	q             Queue // nil while no queue is attached
	owedRelations []EntryItem
	owedAnswers   []EntryItem // as they were refused: their ids and binding parts stay
	owed          groupSet    // offers owed
	pushed        groupSet
	sentTo        groupSet
	offeredTo     groupSet
	joined        map[TypeID]bool // our JOIN admitted to a queue
	wake          chan struct{}
	// urgent interrupts a room's wait (RoomWait) when an entry is queued on the urgent lane; grant
	// is the room's grant the writer holds for its next normal selection.
	urgent chan struct{}
	grant  Grant
	// settled is our probes of the peer settled since they were asked, by the cell they ask: Finalize
	// takes them out of a write (seacast.md §4.6, R5). exempt is our answers to the peer's probe,
	// which pass the cancel of a chunk the peer holds once (seacast.md filter_entry).
	settled, exempt groupSet
	// waits is our probes of the peer not yet answered or judged, which pass the drop of an ask for
	// a chunk the node holds (filter_entry's probe_waits). written is when each of our probes of the
	// peer was written, unsettled at the write's end, for a verdict that comes before its report
	// (probeWrittenAt).
	waits   groupSet
	written map[chunkKey]time.Time
	evicted []Entry // victims to report once the lock is let go
	// unpushed is the pushes unpushed after their admission, by eviction or projection, to report
	// once the lock is let go; droppedAsks is the asks evicted or retired whose report the node has
	// not taken (askDropped).
	unpushed    []Projection
	droppedAsks map[ItemID]struct{}
	// queuedAt is when each chunk item in the queue entered it, with WriterConfig.Popped only.
	queuedAt map[ItemID]time.Time
	// asked is the groups of which the queue may hold a node's ask that stop-pull drops
	// (stopAskGroup). It holds every such group and may hold more. pushFragment adds the group of
	// each such ask it stores, the one way an ask enters the queue (AttachQueue's and Enqueue's
	// contract). The drop of a group's asks takes the group out once it has taken them. At a group's
	// expiry the group goes if the queue holds no such ask of it, and the set is made again from the
	// queue once it holds more than askedRebuild groups and twice what it held when last made. A
	// queue attached starts it over from what that queue holds. The drops pass by a queue whose
	// asked lacks the group.
	asked map[GroupID]struct{}
	// askedKept is how many groups asked held when it was last made from the queue: the next
	// rebuild waits for twice that, so that a queue that holds many groups is not scanned at each
	// expiry.
	askedKept int
	// pushQ is the chunks of which the queue may hold a push (a chunk item with MarkPush), as asked
	// is for asks: every such chunk, and maybe more. The writer's pushes into the queue add the
	// chunks of the pushes they store (admitted, queueOwed); pushQueued takes out a chunk it finds
	// no push of; a queue attached starts it over from what that queue holds; and at a group's expiry
	// it is made again from the queue as asked is. pushQueued answers a chunk pushQ lacks without
	// looking at the queue. pushQKept is asked's askedKept for it.
	pushQ     groupSet
	pushQKept int
}

// stopAskGroup is the group of it when it is a node's ask that stop-pull drops (seacast.md §4.6):
// not the host's stock ask, nor a probe's.
func stopAskGroup(it EntryItem) (GroupID, bool) {
	if a := it.Ask; a != nil && !a.Ask.Stock && !a.Ask.Flags.Probe {
		return a.Ask.Cell.Group, true
	}
	return "", false
}

// noteAsked adds to we.asked the groups of e's asks that stop-pull drops. Under we's lock.
func noteAsked(we *writerEnd, e Entry) {
	for _, it := range e.Items {
		if g, ok := stopAskGroup(it); ok {
			if we.asked == nil {
				we.asked = map[GroupID]struct{}{}
			}
			we.asked[g] = struct{}{}
		}
	}
}

// startAsked starts we.asked over from what we.q holds: a queue attached may come with entries.
// Under we's lock.
func startAsked(we *writerEnd) {
	clear(we.asked)
	we.askedKept = 0
	if we.q == nil {
		return
	}
	we.q.Lock()
	defer we.q.Unlock()
	for _, lane := range [2]Lane{LaneUrgent, LaneNormal} {
		for k := range we.q.Len(lane) {
			noteAsked(we, we.q.At(lane, k))
		}
	}
	we.askedKept = len(we.asked)
}

// holdsStopAsk says whether q holds a node's ask of g that stop-pull drops. Under the end's lock.
func holdsStopAsk(q Queue, g GroupID) bool {
	if q == nil {
		return false
	}
	q.Lock()
	defer q.Unlock()
	for _, lane := range [2]Lane{LaneUrgent, LaneNormal} {
		for k := range q.Len(lane) {
			for _, it := range q.At(lane, k).Items {
				if ag, ok := stopAskGroup(it); ok && ag == g {
					return true
				}
			}
		}
	}
	return false
}

// --- The node's side: ends, queues and facts ---

// open makes end known to the writer.
func (w *Writer) open(end End) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.ends[end] == nil {
		w.ends[end] = &writerEnd{end: end, owed: make(groupSet, 4), pushed: make(groupSet, 4),
			sentTo: groupSet{}, offeredTo: make(groupSet, 4), joined: map[TypeID]bool{},
			wake: make(chan struct{}, 1), urgent: make(chan struct{}, 1), asked: make(map[GroupID]struct{}, 4),
			pushQ: make(groupSet, 4)}
		w.peerHas[end] = make(groupSet, 4)
	}
}

// attach puts q in place of end's queue, if any, and opens the room for it. The queue replaced is
// retired: what it still holds is recovered for its successor.
func (w *Writer) attach(end End, q Queue) QueueRef {
	w.open(end)
	w.mu.Lock()
	we := w.ends[end]
	w.nextRef++
	ref := QueueRef{End: end, generation: w.nextRef}
	w.mu.Unlock()
	we.mu.Lock()
	old, oldQ := we.ref, we.q
	we.ref, we.q = ref, q
	reports := w.retire(we, old, oldQ)
	startAsked(we) // after the retire, which empties the queue replaced, if q is that queue again
	startPushQ(we)
	held := we.grant
	we.grant = nil
	we.mu.Unlock()
	if oldQ != nil {
		w.giveBack(old, held)
		w.room.Close(old)
	}
	for _, r := range reports {
		w.post(end, r)
	}
	w.room.Open(ref, RoomEvents{Wake: we.signal, TimedOut: func(f Flight, at time.Time) {
		w.post(end, Report{Kind: ReportTimedOut, At: at, Queue: ref, Chunks: []Flight{f}})
	}})
	we.signal()
	return ref
}

// detach takes ref's queue off its end, if it is still the one attached.
func (w *Writer) detach(ref QueueRef) {
	w.mu.Lock()
	we := w.ends[ref.End]
	w.mu.Unlock()
	if we == nil {
		return
	}
	we.mu.Lock()
	cur := we.ref == ref && we.q != nil
	var reports []Report
	var held Grant
	if cur {
		reports = w.retire(we, ref, we.q)
		we.q = nil
		clear(we.asked)
		we.askedKept = 0
		clear(we.pushQ)
		we.pushQKept = 0
		held, we.grant = we.grant, nil
	}
	we.mu.Unlock()
	if cur {
		w.giveBack(ref, held)
		w.room.Close(ref)
		we.signal()
	}
	for _, r := range reports {
		w.post(ref.End, r)
	}
}

// retire takes what q, ref's queue, still holds as it leaves we, and recovers each item as a
// refused one: the urgent lane first, as dispatch would have written them. The relations are owed
// again ahead of any owed already, which came after them, and our JOIN owed again no longer
// counts as joined (seacast.md §4.1's joined: ours queued, not owed). The report names the
// entries and the asks dropped. A batch already popped from q is not here: it finishes against
// q. Under we's lock.
func (w *Writer) retire(we *writerEnd, ref QueueRef, q Queue) []Report {
	if q == nil {
		return nil
	}
	var left []Entry
	q.Lock()
	for _, l := range [...]Lane{LaneUrgent, LaneNormal} {
		for q.Len(l) > 0 {
			left = append(left, q.Remove(l, 0))
		}
	}
	q.Unlock()
	if len(left) == 0 {
		return nil
	}
	r := Report{Kind: ReportRetired, At: w.now(), Queue: ref, Evicted: left}
	var rels []EntryItem
	for _, v := range left {
		w.unstampQueued(we, v)
		r.Entries = append(r.Entries, v.ID)
		for _, it := range v.Items {
			if it.relation() {
				if j, ok := it.Msg.(Join); ok {
					delete(we.joined, j.ObjectType)
				}
				rels = append(rels, it)
				continue
			}
			w.recoverLate(we, it, w.recoverRefused(we, it))
			if it.Ask != nil {
				r.EvictedAsks = append(r.EvictedAsks, *it.Ask)
			}
		}
	}
	we.owedRelations = append(rels, we.owedRelations...)
	r.Unpushed, we.unpushed = we.unpushed, nil
	return []Report{r}
}

// close forgets end: its queue, its owed work and its facts.
func (w *Writer) close(end End) {
	w.mu.Lock()
	we := w.ends[end]
	delete(w.ends, end)
	if w.cfg.pickOrder() == PickRarest {
		for g, b := range w.peerHas[end] {
			w.dropHolders(g, b)
		}
	}
	delete(w.peerHas, end)
	w.mu.Unlock()
	if we == nil {
		return
	}
	we.mu.Lock()
	ref, had := we.ref, we.q != nil
	we.q = nil
	clear(we.asked)
	we.askedKept = 0
	clear(we.pushQ)
	we.pushQKept = 0
	held := we.grant
	we.grant = nil
	we.mu.Unlock()
	if had {
		w.giveBack(ref, held)
		w.room.Close(ref)
	}
	we.signal()
}

// giveBack returns a grant the writer held and did not use, once.
func (w *Writer) giveBack(ref QueueRef, g Grant) {
	if g != nil {
		w.room.Settle(ref, g, nil, w.now())
	}
}

// signalUrgent ends a room's wait for an urgent entry (Dispatch).
func (we *writerEnd) signalUrgent() {
	select {
	case we.urgent <- struct{}{}:
	default:
	}
}

func (we *writerEnd) signal() {
	select {
	case we.wake <- struct{}{}:
	default:
	}
}
