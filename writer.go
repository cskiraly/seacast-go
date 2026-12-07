package seacast

import (
	"context"
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"sync"
	"time"
)

// Writer is the node's writer side (seacast.md §4.11, seacast-lite.md §7.2): it admits what the node
// sends to each end's queue, keeps what a full queue refused and owes (relations in order, answers,
// offers), and hands each end's binding writer the next entry to write, with the room taken for it.
// It keeps its own copies of the facts its rules read (what each peer holds, what the node holds,
// which groups expired), which the node updates before the next dependent send.
//
// Enqueue runs on the node's goroutine or a binding's producer; Dispatch, Finalize and Done on the
// end's binding writer. Locks are taken in one order: an end's peer lock, then the queue's own,
// then the shared facts' lock, then the room's. No wait, write or node call runs under them.
type Writer struct {
	room  Room
	timed TimedRoom
	now   func() time.Time
	post  func(End, Report)
	cfg   WriterConfig

	mu      sync.Mutex // the shared facts and the ends map
	ends    map[End]*writerEnd
	peerHas map[End]groupSet
	mine    groupSet
	expired map[GroupID]bool
	// probed is the groups with a probe mark at some end, which their expiry clears (forgetProbes).
	probed   map[GroupID]bool
	nextItem ItemID
	popOrder uint64
	nextRef  uint64
	// newly is the node side's scratch for the indices a holding newly names: only the node's
	// goroutine calls notePeerHas.
	newly []uint32
	// holders is, for each group and index, how many peers' records in peerHas hold the index: what
	// pick counts with card 9. Every change to peerHas keeps it (addHolders, dropHolders,
	// notePeerClaims, forgetGroup), under mu, and only with card 9.
	holders map[GroupID]holderCount
	hooks   writerHooks
}

// holderCount is one group's holders by index, and their sum, which says when the group's entry can
// go. An index's count is at most the writer's ends, fewer than 2^31; the sum of a group's counts
// can pass that, and is 64 bits wide on every platform.
type holderCount struct {
	n     []int32
	total int64
}

// grow makes room for indices below n.
func (hc *holderCount) grow(n int) {
	if n > len(hc.n) {
		hc.n = append(hc.n, make([]int32, n-len(hc.n))...)
	}
}

// addHolders counts the indices that enc newly sets in a peer's bitmap had: enc's set indices that
// had are not. Under w.mu, before the bitmap takes enc.
func (w *Writer) addHolders(g GroupID, had Bits, enc []byte) {
	if w.cfg.pickOrder() != PickRarest {
		return
	}
	top := -1 // the highest index enc newly sets
	for i := len(enc) - 1; i >= 0 && top < 0; i-- {
		x := enc[i]
		if i < len(had) {
			x &^= had[i]
		}
		if x != 0 {
			top = i*8 + 7 - bits.LeadingZeros8(x)
		}
	}
	if top < 0 {
		return
	}
	hc := w.holders[g]
	hc.grow(top + 1)
	for i, x := range enc {
		if i < len(had) {
			x &^= had[i]
		}
		for x != 0 {
			hc.n[i*8+bits.TrailingZeros8(x)]++
			hc.total++
			x &= x - 1
		}
	}
	w.holders[g] = hc
}

// dropHolders uncounts every index a peer's bitmap of g holds, as the bitmap goes, and lets the
// counts past the highest index still held go. Under w.mu.
func (w *Writer) dropHolders(g GroupID, had Bits) {
	hc, ok := w.holders[g]
	if !ok {
		return
	}
	for i, x := range had {
		for x != 0 {
			hc.n[i*8+bits.TrailingZeros8(x)]--
			hc.total--
			x &= x - 1
		}
	}
	if hc.total == 0 {
		delete(w.holders, g)
		return
	}
	for hc.n[len(hc.n)-1] == 0 { // total > 0: some count is not 0
		hc.n = hc.n[:len(hc.n)-1]
	}
	if cap(hc.n) > 64 && len(hc.n) <= cap(hc.n)/4 {
		hc.n = slices.Clone(hc.n)
	}
	w.holders[g] = hc
}

// holdersOf is how many peers' records hold index i of g. Under w.mu.
func (w *Writer) holdersOf(g GroupID, i uint32) int {
	if hc := w.holders[g]; uint64(i) < uint64(len(hc.n)) {
		return int(hc.n[i])
	}
	return 0
}

// writerHooks are the tests' view of what the writer discards with no queue to put it on.
type writerHooks struct {
	discarded func(end End, e Entry)
	idle      func(q QueueRef) // Dispatch found nothing to write and is about to wait
}

// FragmentPusher is an optional Queue that splits a logical entry into its physical fragments
// itself: a size limit, one frame per slot, a loss it injects. Enqueue hands it the whole entry, on
// the producer's goroutine and outside the peer lock. put pushes one fragment under the peer lock,
// recovers what the queue refuses as Enqueue does, and answers the fragment's items in order.
// PushParts answers every item of e in e's order, with its cause for each item it drops itself,
// whether its scheduled RPC was admitted (RPCOK), and the asks its loss took at the send
// (Simulated).
type FragmentPusher interface {
	PushParts(e Entry, put func(Entry) Admitted) Admitted
}

// AskLoss is an optional Queue whose loss takes asks at their pop, standing for the wire: a
// binding's injected loss, drawn at the pop when an ask's promise starts at its write. LoseAsk is
// asked for each ask of a popped batch, in order, after the owed offers join it, under the peer
// lock. A lost ask goes out in no bytes, and the batch's write accounts for it all the same
// (Report.AccountedAsks). When the loss leaves nothing to write, Finalize says LostOnly.
type AskLoss interface {
	LoseAsk(end End, a AskItem) bool
}

// WriterConfig is the writer's cards (seacast-lite.md §7.2): Cancel drops a chunk the peer came to
// hold before its write [c8]; Pick chooses the next chunk, PickRarest the rarest first [c9];
// Project drops a push the peer reaches its threshold without [c12], with FanIn and Need (the
// group's threshold). SendOnce writes a chunk to an end at most once, pushed or served: a chunk
// kept at its pop is recorded as sent to the end, and a later copy of it, an answer to the peer's
// probe among them, is dropped at its pop (EIP-8529's "MUST NOT send a peer a chunk it sent the
// peer before"; seacast-rs's send_once). A chunk the binding then leaves unwritten (Unwritten), or
// whose write fails or is aborted (Done), is no longer recorded. The record is the end's, so it
// holds per link, until the group expires: a new link to the peer starts with none. That differs from
// EIP-8529's rule, which is per peer, on purpose for the simulations, which count their relinks (none
// expected). The record is kept on the normal lane, where the node sends every chunk; an entry
// enqueued on the urgent lane is not filtered.
//
// The writer keeps the WriterConfig NewWriter is given; its funcs are the caller's, and none may
// call the writer or the node. Need is called at a pop, on the goroutine that pops, under the
// writer's lock. Counted, when set, hears each of the writer's counters (Unpushed, OfferOwed,
// AnswerOwed, OwedSent, ExpiredDiscard, Cancelled, SentOnce) once per count; it is called on any
// goroutine, under the writer's locks, or after them for ExpiredDiscard, and must only count.
// PopStamp, when set, is called once for each batch the writer forms (Batch: a popped entry, or
// the offers owed alone), under the writer's lock, and the batch's report carries its value
// (Report.PopStamp). A host that numbers its asks on the same counter before it queues them knows
// that each ask the batch carried is numbered lower, and that one numbered higher was queued
// after the batch was formed; it must only take the next number from its counter. Popped, when
// set, hears at its pop on the normal lane each chunk item the writer timed into the queue (an
// owed answer's replay is not), with the end, the item, what filter_entry did with it and how long
// it waited in the queue (writerobs.go); it is called under the writer's locks, and must only
// record. Measurement only.
type WriterConfig struct {
	Cancel bool
	// Rarest sets PickRarest: the writer chooses the rarest chunk first [c9] when Rarest is set or
	// Pick is PickRarest.
	//
	// Deprecated: set Pick to PickRarest.
	Rarest  bool
	Project bool
	// Pick is the writer's choice of the next chunk among its normal lane (PickOrder): PickQueued,
	// the zero value, or PickRarest.
	Pick     PickOrder
	SendOnce bool
	FanIn    int
	Need     func(GroupID) int
	Counted  func(Counter)
	PopStamp func() uint64
	Popped   func(end End, it EntryItem, fate PopFate, waited time.Duration)
}

// NewWriter is a writer over room, on now's clock, whose reports go to post, which must not block.
// It panics on a cfg whose Pick is outside its set, which WriterConfig.Validate reports.
func NewWriter(room Room, now func() time.Time, post func(End, Report), cfg WriterConfig) *Writer {
	if err := cfg.pickErr(); err != nil {
		panic(err.Error())
	}
	w := &Writer{room: room, now: now, post: post, cfg: cfg, ends: map[End]*writerEnd{},
		peerHas: map[End]groupSet{}, mine: make(groupSet, 8), expired: map[GroupID]bool{},
		holders: map[GroupID]holderCount{}, newly: make([]uint32, 0, 64)}
	if t, ok := room.(TimedRoom); ok {
		w.timed = t
	}
	return w
}

// Validate reports, joined (errors.Join), the faults NewWriter panics on: a Pick outside its set.
func (c WriterConfig) Validate() error {
	return errors.Join(c.pickErr())
}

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

// askedRebuild is the size past which an end's asked is made again from its queue at a group's
// expiry: groups whose asks left the queue by a pop, which no drop takes out, stay in asked until
// then. A variable, so that a test can reach the rebuild with few groups.
var askedRebuild = 256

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

// ErrStaleQueue is Dispatch's answer for a queue no longer attached.
var ErrStaleQueue = errors.New("seacast: queue no longer attached")

// groupSet is indices by group, each group's bitmap held by value.
type groupSet map[GroupID]Bits

func (m groupSet) set(g GroupID, i uint32) {
	b := m[g]
	b.Set(i)
	m[g] = b
}

func (m groupSet) clear(g GroupID, i uint32) {
	if b, ok := m[g]; ok {
		b.Clear(i)
		m[g] = b
	}
}

// or folds enc into g's bitmap and returns the indices newly set, appended to dst.
func (m groupSet) or(g GroupID, enc []byte, dst []uint32) []uint32 {
	b := m[g]
	dst = b.OrInto(enc, dst)
	m[g] = b
	return dst
}

func (m groupSet) has(g GroupID, i uint32) bool { return m[g].Has(i) }

// union folds enc into g's bitmap.
func (m groupSet) union(g GroupID, enc []byte) {
	b := m[g]
	if len(b) < len(enc) {
		b = append(b, make([]byte, len(enc)-len(b))...)
	}
	for i, x := range enc {
		b[i] |= x
	}
	m[g] = b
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

// notePeerHas records that the peer at end holds bits of g, a holding on_holding accepted, and
// releases the room of every index's flight: a bit the peer held already too, for a copy written
// to it since (seacast.md §4.3's on_holding, window_release). The node's goroutine calls it.
func (w *Writer) notePeerHas(end End, g GroupID, bits Bits) {
	w.mu.Lock()
	m := w.peerHas[end]
	if m == nil {
		w.mu.Unlock()
		return
	}
	w.addHolders(g, m[g], bits.Bytes())
	m.union(g, bits.Bytes())
	idx := bits.AppendIndices(w.newly[:0])
	w.newly = idx[:0]
	we := w.ends[end]
	w.mu.Unlock()
	if we == nil || len(idx) == 0 {
		return
	}
	we.mu.Lock()
	ref, attached := we.ref, we.q != nil
	we.mu.Unlock()
	if attached {
		w.room.Release(ref, g, idx, w.now())
	}
}

// notePeerClaims records that the peer at end claims the whole of g, a group of n indices, for the
// cancel (Config.CancelClaimed): every index counts as held by it. The room is not released. The
// node's goroutine calls it.
func (w *Writer) notePeerClaims(end End, g GroupID, n int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	m := w.peerHas[end]
	if m == nil {
		return
	}
	n = min(n, MaxHaveBytes*8) // Set ignores an index past the bound
	if n <= 0 {
		return
	}
	if w.cfg.pickOrder() != PickRarest { // the counts serve PickRarest alone
		for i := range n {
			m.set(g, uint32(i))
		}
		return
	}
	hc := w.holders[g]
	hc.grow(n)
	for i := range n {
		if !m.has(g, uint32(i)) {
			hc.n[i]++
			hc.total++
			m.set(g, uint32(i))
		}
	}
	if hc.total > 0 {
		w.holders[g] = hc
	}
}

// forgetPeerHas drops the writer's record of the peer at end's holding of g, and the room's copy of
// it, when the node's record of it ages out. The node's goroutine calls it.
func (w *Writer) forgetPeerHas(end End, g GroupID) {
	w.mu.Lock()
	if m := w.peerHas[end]; m != nil {
		w.dropHolders(g, m[g])
		delete(m, g)
	}
	we := w.ends[end]
	w.mu.Unlock()
	fr, ok := w.room.(ForgettingRoom)
	if we == nil || !ok {
		return
	}
	we.mu.Lock()
	ref, attached := we.ref, we.q != nil
	we.mu.Unlock()
	if attached {
		fr.Forget(ref, g)
	}
}

// forgetGroup drops each end's record of g at g's expiry (seacast-lite.md §8.1): the peer's holding
// of g, with the room's copy of it, and what the end was sent and offered of g. The node's goroutine
// calls it.
func (w *Writer) forgetGroup(g GroupID) {
	w.mu.Lock()
	for _, m := range w.peerHas {
		delete(m, g)
	}
	delete(w.holders, g)
	w.mu.Unlock()
	fr, forgetting := w.room.(ForgettingRoom)
	for _, we := range w.endList() {
		we.mu.Lock()
		delete(we.sentTo, g)
		delete(we.offeredTo, g)
		pruneAsked(we, g)
		prunePushQ(we)
		ref, attached := we.ref, we.q != nil
		we.mu.Unlock()
		if forgetting && attached {
			fr.Forget(ref, g)
		}
	}
}

// markProbed records that g has a probe mark at some end.
func (w *Writer) markProbed(g GroupID) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.probed == nil {
		w.probed = map[GroupID]bool{}
	}
	w.probed[g] = true
}

// settleProbe records that our probe of index i of g to end's peer is settled: a write takes it out.
func (w *Writer) settleProbe(end End, g GroupID, i uint32) {
	w.markProbed(g)
	if we := w.endOfEnd(end); we != nil {
		we.mu.Lock()
		if we.settled == nil {
			we.settled = groupSet{}
		}
		we.settled.set(g, i)
		we.mu.Unlock()
	}
}

// probeWaits records whether our probe of index i of g to end's peer still waits for its answer or
// verdict: while it does, its ask is written though the node holds the chunk.
func (w *Writer) probeWaits(end End, g GroupID, i uint32, on bool) {
	if on {
		w.markProbed(g)
	}
	if we := w.endOfEnd(end); we != nil {
		we.mu.Lock()
		if on {
			if we.waits == nil {
				we.waits = groupSet{}
			}
			we.waits.set(g, i)
		} else {
			we.waits.clear(g, i)
		}
		we.mu.Unlock()
	}
}

// forgetProbes drops g's probe marks at every end, at its expiry (seacast.md §3: the probe's tables
// go with the group). A group that never had one costs no look at the ends.
func (w *Writer) forgetProbes(g GroupID) {
	w.mu.Lock()
	had := w.probed[g]
	delete(w.probed, g)
	w.mu.Unlock()
	if !had {
		return
	}
	for _, we := range w.endList() {
		we.mu.Lock()
		delete(we.waits, g)
		delete(we.settled, g)
		delete(we.exempt, g)
		for k := range we.written {
			if k.g == g {
				delete(we.written, k)
			}
		}
		we.mu.Unlock()
	}
}

// probeWrittenAt is when our probe of index i of g to end's peer was written, if a write of it ended
// with the probe unsettled.
func (w *Writer) probeWrittenAt(end End, g GroupID, i uint32) (time.Time, bool) {
	we := w.endOfEnd(end)
	if we == nil {
		return time.Time{}, false
	}
	we.mu.Lock()
	defer we.mu.Unlock()
	at, ok := we.written[chunkKey{g, i}]
	return at, ok
}

// exemptAnswer records that our answer of index i of g to end's peer answers its probe: the answer
// passes the cancel of a chunk the peer holds, once, and the pop of a solicited copy spends it. g is
// the answer's own group, which can have expired while the group asked is live (a cell's twin): its
// marks went at its expiry (forgetProbes), and none is made again.
func (w *Writer) exemptAnswer(end End, g GroupID, i uint32) {
	if !w.live(g) {
		return
	}
	w.markProbed(g)
	if we := w.endOfEnd(end); we != nil {
		we.mu.Lock()
		if we.exempt == nil {
			we.exempt = groupSet{}
		}
		we.exempt.set(g, i)
		we.mu.Unlock()
	}
}

func (w *Writer) endOfEnd(end End) *writerEnd {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.ends[end]
}

// noteHeld records that the node holds index i of g: a queued ask for it is dropped at dispatch.
func (w *Writer) noteHeld(g GroupID, i uint32) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.mine.set(g, i)
}

// noteExpired records that g expired: nothing of it is owed or asked from now on.
func (w *Writer) noteExpired(g GroupID) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.expired[g] = true
	delete(w.mine, g)
}

// forgetExpired drops g's expiry, which the window has passed: the node keeps g out.
func (w *Writer) forgetExpired(g GroupID) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.expired, g)
}

// pruneAsked is g's expiry at we.asked: g goes when the queue holds no ask of g that stop-pull
// drops, since no drop of g's asks may come to take it out, and stays while the queue holds one.
// Groups left there by asks that a pop took out are cleared by making the set again from the queue,
// in a map of its own so that the old one's room goes too, once it holds more than askedRebuild
// groups and twice what it held when last made. Under we's lock.
func pruneAsked(we *writerEnd, g GroupID) {
	if len(we.asked) > max(askedRebuild, 2*we.askedKept) {
		we.asked = make(map[GroupID]struct{}, 4)
		startAsked(we)
		return
	}
	if _, ok := we.asked[g]; ok && !holdsStopAsk(we.q, g) {
		delete(we.asked, g)
	}
}

func (w *Writer) live(g GroupID) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return !w.expired[g]
}

// OfferedTo is what the node has written to end as offers of g (seacast.md §4.5's offered_to).
func (w *Writer) OfferedTo(end End, g GroupID) Bits {
	w.mu.Lock()
	we := w.ends[end]
	w.mu.Unlock()
	if we == nil {
		return nil
	}
	we.mu.Lock()
	defer we.mu.Unlock()
	if b := we.offeredTo[g]; len(b) > 0 {
		return append(Bits(nil), b...)
	}
	return nil
}

// Joined says whether our JOIN for t has been admitted to end's queue (seacast.md §4.1's joined, our
// side).
func (w *Writer) Joined(end End, t TypeID) bool {
	w.mu.Lock()
	we := w.ends[end]
	w.mu.Unlock()
	if we == nil {
		return false
	}
	we.mu.Lock()
	defer we.mu.Unlock()
	return we.joined[t]
}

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

// Wake makes q's writer try again.
func (w *Writer) Wake(q QueueRef) {
	if we := w.endOf(q); we != nil {
		we.signal()
	}
}

// Deadline is the room's earliest timeout, when the room runs on the writer's clock.
func (w *Writer) Deadline() (time.Time, bool) {
	if w.timed == nil {
		return time.Time{}, false
	}
	return w.timed.Deadline()
}

// Tick runs the room's timeouts due by now.
func (w *Writer) Tick(now time.Time) {
	if w.timed != nil {
		w.timed.Tick(now)
	}
}
