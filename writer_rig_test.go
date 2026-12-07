package seacast

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// The writer's tests. Each case's expected values come from the spec (seacast.md §4.11 and §4.12,
// seacast-lite.md §4.1 and §7.2) or, for eviction, from the writer's contract, and were written
// before the code.

// writerRig is a writer with one end and the reports it posted, on a clock the test moves.
type writerRig struct {
	t       *testing.T
	w       *Writer
	now     time.Time
	mu      sync.Mutex
	reports []Report
}

func newWriterRig(t *testing.T, room func(now func() time.Time) Room, cfg WriterConfig) *writerRig {
	r := &writerRig{t: t, now: time.Unix(100, 0)}
	clock := func() time.Time { return r.now }
	r.w = NewWriter(room(clock), clock, func(_ End, rep Report) {
		r.mu.Lock()
		r.reports = append(r.reports, rep)
		r.mu.Unlock()
	}, cfg)
	return r
}

func wideRoom(now func() time.Time) Room { return NewByteRoom(1<<30, time.Second, now, nil) }

// end is a link end numbered n with q attached.
func (r *writerRig) end(n uint64, q Queue) (End, QueueRef) {
	e := End{kind: ExchangeLink, number: n, generation: 1}
	return e, r.w.attach(e, q)
}

// poll pops the next batch and reports it written.
func (r *writerRig) poll(q QueueRef) (Batch, bool) {
	r.t.Helper()
	b, ok, err := r.w.Poll(q)
	if err != nil {
		r.t.Fatal(err)
	}
	if ok {
		b, mode := r.w.Finalize(q, b)
		if mode == WriteBytes {
			r.w.Done(q, b, WriteOK, r.now)
		}
	}
	return b, ok
}

// describe is an entry's items in a line: chunks as g/i, asks as ask:g/i, offers as offer:g{…},
// holdings as have:g{…}, relations by name, marks after a colon.
func describe(e Entry) string {
	var parts []string
	for _, it := range e.Items {
		switch m := it.Msg.(type) {
		case Chunk:
			s := fmt.Sprintf("%s/%d", m.Group, m.Index)
			if it.Marks&MarkSolicited != 0 {
				s += ":answer"
			}
			parts = append(parts, s)
		case Have:
			k := "have"
			if m.Offer {
				k = "offer"
			}
			parts = append(parts, fmt.Sprintf("%s:%s%v", k, m.Group, m.Bits.Indices()))
		case Join:
			parts = append(parts, "join")
		case Graft:
			parts = append(parts, "graft")
		case Prune:
			parts = append(parts, "prune")
		default:
			if it.Ask != nil {
				parts = append(parts, fmt.Sprintf("ask:%s/%d", it.Ask.Ask.Cell.Group, it.Ask.Ask.Cell.Index))
			}
		}
	}
	return strings.Join(parts, " ")
}

func chunkOf(g GroupID, i uint32) Chunk { return Chunk{Group: g, Index: i, Data: []byte{byte(i)}} }

func answer(id ItemID, g GroupID, i uint32) EntryItem {
	return EntryItem{ID: id, Msg: chunkOf(g, i), Marks: MarkSolicited}
}

func pushOf(id ItemID, g GroupID, i uint32) EntryItem {
	return EntryItem{ID: id, Msg: chunkOf(g, i), Marks: MarkPush | MarkOweOffer}
}

func askOf(id ItemID, g GroupID, i uint32) EntryItem {
	a := indexAsk(id, g, i)
	return EntryItem{ID: id, Ask: &a}
}

func filler(id ItemID) EntryItem {
	return EntryItem{ID: id, Msg: Have{Group: "filler", Bits: Bits{1}, Offer: true}}
}

func receipts(a Admitted) string {
	var parts []string
	for _, r := range a.Items {
		parts = append(parts, fmt.Sprintf("%d:f%d:%d/%d/%d", r.Item, r.Fragment, r.Fate, r.Cause, r.Recovery))
	}
	return strings.Join(parts, " ")
}

// TestWriterReplyInPart: a reply of two answers and an ask, at a queue with one free place
// and the writer held. The ask rides on the first answer, admitted; the second is refused and owed,
// counted once; no promise opens until the first is written; then the owed answer is queued again
// and written after it. With no free place, both answers are owed and the ask is dropped.
func TestWriterReplyInPart(t *testing.T) {
	const g = GroupID("g")
	r := newWriterRig(t, wideRoom, WriterConfig{})
	e, q := r.end(1, NewQueue(2, nil))
	if a := r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{filler(1)}}); a.Items[0].Fate != Queued {
		t.Fatalf("filler: %s", receipts(a))
	}
	a := r.w.Enqueue(e, Entry{ID: 2, Items: []EntryItem{answer(10, g, 1), answer(11, g, 2), askOf(12, g, 5)}})
	want := fmt.Sprintf("10:f1:%d/0/0 11:f2:%d/%d/%d 12:f1:%d/0/0", Queued, QueueFull, CauseFull, RecoverOwedAnswer, Queued)
	if got := receipts(a); got != want {
		t.Fatalf("receipts %s, want %s", got, want)
	}
	if len(r.reports) != 0 {
		t.Fatalf("a report before any write: %+v", r.reports)
	}
	var order []string
	var asks []AskItem
	for {
		b, ok := r.poll(q)
		if !ok {
			break
		}
		order = append(order, describe(b.Entry))
		r.reports[len(r.reports)-1].WrittenAsks(func(a AskItem) { asks = append(asks, a) })
	}
	if got := strings.Join(order, " | "); got != "offer:filler[0] | g/1:answer ask:g/5 | g/2:answer" {
		t.Fatalf("written %q", got)
	}
	if len(asks) != 1 || asks[0].Item != 12 {
		t.Fatalf("written asks %+v, want the one ask, at the first answer's write", asks)
	}

	// No free place: both answers owed, the ask dropped.
	r2 := newWriterRig(t, wideRoom, WriterConfig{})
	e2, _ := r2.end(1, NewQueue(1, nil))
	r2.w.Enqueue(e2, Entry{ID: 1, Items: []EntryItem{filler(1)}})
	a = r2.w.Enqueue(e2, Entry{ID: 2, Items: []EntryItem{answer(10, g, 1), answer(11, g, 2), askOf(12, g, 5)}})
	want = fmt.Sprintf("10:f1:%d/%d/%d 11:f2:%d/%d/%d 12:f1:%d/%d/%d", QueueFull, CauseFull, RecoverOwedAnswer,
		QueueFull, CauseFull, RecoverOwedAnswer, QueueFull, CauseFull, RecoverAskDropped)
	if got := receipts(a); got != want {
		t.Fatalf("no free place: receipts %s, want %s", got, want)
	}
}

// TestWriterMissingQueue: an end with no queue discards every item and owes nothing.
func TestWriterMissingQueue(t *testing.T) {
	r := newWriterRig(t, wideRoom, WriterConfig{})
	e := End{kind: ExchangeLink, number: 1, generation: 1}
	r.w.open(e)
	a := r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{answer(10, "g", 1), askOf(11, "g", 2)}})
	for _, it := range a.Items {
		if it.Fate != Discarded || it.Cause != CauseMissingQueue || it.Recovery != RecoverNone {
			t.Fatalf("receipt %+v, want discarded for the missing queue", it)
		}
	}
}

// roomProbe reads a byte room's state for the tests.
func roomProbe(r Room) *byteRoom { return r.(*byteRoom) }

// TestByteRoomWaiters: with 500 bytes free, A needs 1000 and B 400; B can't
// pass A while A can write. A's write waits on the transport, so the line skips A, and B, woken,
// takes its room; A keeps its place.
func TestByteRoomWaiters(t *testing.T) {
	now := time.Unix(100, 0)
	room := NewByteRoom(3000, time.Second, func() time.Time { return now }, nil)
	x, a, b := QueueRef{generation: 1}, QueueRef{generation: 2}, QueueRef{generation: 3}
	woke := map[QueueRef]int{}
	for _, q := range []QueueRef{x, a, b} {
		q := q
		room.Open(q, RoomEvents{Wake: func() { woke[q]++ }})
	}
	g, ok := room.Take(x, nil, 2500)
	if !ok {
		t.Fatal("the first 2500 bytes")
	}
	room.Settle(x, g, []Flight{{Group: "g", Index: 0, Bytes: 2500}}, now)
	if _, ok := room.Take(a, nil, 1000); ok {
		t.Fatal("A took 1000 bytes with 500 free")
	}
	if _, ok := room.Take(b, nil, 400); ok {
		t.Fatal("B passed A, who can write")
	}
	room.Writing(a, true)
	if woke[b] != 1 {
		t.Fatalf("B woken %d times when A's write waits, want 1", woke[b])
	}
	if _, ok := room.Take(b, nil, 400); !ok {
		t.Fatal("B, the front, couldn't take 400 of 500 free bytes")
	}
	br := roomProbe(room)
	if br.w.InFlight() != 2900 || !br.w.Waiting(br.keys[a]) || br.w.Waiting(br.keys[b]) {
		t.Fatalf("in flight %d, A waiting %v, B waiting %v; want 2900, true, false",
			br.w.InFlight(), br.w.Waiting(br.keys[a]), br.w.Waiting(br.keys[b]))
	}
}

// TestWriterRoomPerCandidate, through the writer: the room is the chosen
// entry's, priced for the chosen peer (the group's header to a peer not yet pushed the group); a
// chunk filtered after its room was taken gives the room back, with no flight and no timeout; a
// writer with nothing to send leaves the line; a chunk written arms its timeout, which the writer's
// Deadline shows; the peer's holding ends the flight; and with no flight left Deadline is idle.
func TestWriterRoomPerCandidate(t *testing.T) {
	const g = GroupID("g")
	const cell, header = 300, 100
	pushedTo := map[End]bool{}
	price := func(end End, e Entry) int {
		if pushedTo[end] {
			return cell
		}
		return cell + header
	}
	var room TimedRoom
	r := newWriterRig(t, func(now func() time.Time) Room {
		room = NewByteRoom(3000, time.Second, now, nil)
		return room
	}, WriterConfig{Cancel: true})
	eb, qb := r.end(1, NewQueue(4, price))
	ec, qc := r.end(2, NewQueue(4, price))
	pushedTo[ec] = true
	br := roomProbe(room)

	r.w.Enqueue(eb, Entry{ID: 1, Items: []EntryItem{pushOf(1, g, 0)}})
	r.w.Enqueue(ec, Entry{ID: 2, Items: []EntryItem{pushOf(2, g, 0)}})
	b1, _ := r.poll(qb)
	if br.w.InFlight() != cell+header || len(b1.flights) != 1 || b1.flights[0].Bytes != cell+header {
		t.Fatalf("B's room %d (flight %+v), want the cell and the header, %d", br.w.InFlight(), b1.flights, cell+header)
	}
	r.poll(qc)
	if br.w.InFlight() != 2*cell+header {
		t.Fatalf("C's room: in flight %d, want %d (the cell alone)", br.w.InFlight(), 2*cell+header)
	}
	at, ok := r.w.Deadline()
	if !ok || !at.Equal(r.now.Add(time.Second)) {
		t.Fatalf("deadline %v %v, want the first copy's WINDOW_TIMEOUT", at, ok)
	}

	// Rollback: B comes to hold index 1 between the room's taking and the filter. The holding is
	// the writer's fact, so set it after the choice: a push queued, then the holding, then the pop.
	r.w.Enqueue(eb, Entry{ID: 3, Items: []EntryItem{pushOf(3, g, 1)}})
	before := br.w.InFlight()
	r.w.notePeerHas(eb, g, func() Bits { var b Bits; b.Set(1); return b }())
	if _, ok := r.poll(qb); ok {
		t.Fatal("a cancelled push was written")
	}
	if br.w.InFlight() != before || len(br.flights) != 2 {
		t.Fatalf("after the rollback: in flight %d (was %d), flights %d; want the room back and no new flight", br.w.InFlight(), before, len(br.flights))
	}

	// The holding ends B's flight; C's then leaves with its own.
	r.w.notePeerHas(eb, g, func() Bits { var b Bits; b.Set(0); return b }())
	if br.w.InFlight() != cell {
		t.Fatalf("after B's holding: in flight %d, want C's %d", br.w.InFlight(), cell)
	}
	r.w.notePeerHas(ec, g, func() Bits { var b Bits; b.Set(0); return b }())
	if _, ok := r.w.Deadline(); ok || br.w.InFlight() != 0 {
		t.Fatalf("idle: in flight %d, deadline set %v; want 0 and none", br.w.InFlight(), ok)
	}
}

// TestByteRoomTimeout: a copy with no holding in time gives its room back once, at Tick, with a
// timeout report naming the flight; a released copy's timer does nothing.
func TestByteRoomTimeout(t *testing.T) {
	r := newWriterRig(t, func(now func() time.Time) Room { return NewByteRoom(3000, time.Second, now, nil) }, WriterConfig{})
	e, q := r.end(1, NewQueue(4, func(End, Entry) int { return 500 }))
	r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{pushOf(7, "g", 3)}})
	r.poll(q)
	r.now = r.now.Add(999 * time.Millisecond)
	r.w.Tick(r.now)
	n := len(r.reports)
	r.now = r.now.Add(time.Millisecond)
	r.w.Tick(r.now)
	if len(r.reports) != n+1 || r.reports[n].Kind != ReportTimedOut || r.reports[n].Chunks[0].Item != 7 {
		t.Fatalf("reports after the timeout: %+v", r.reports[n:])
	}
	r.w.Tick(r.now.Add(time.Hour))
	if len(r.reports) != n+1 {
		t.Fatal("a second timeout for one copy")
	}
}

// evictQueue is a queue-policy fixture: capacity places; an urgent push into a full queue
// evicts the newest normal entry with no relation, or with evictAll the newest normal entry.
type evictQueue struct {
	boundedQueue
	evictAll bool
}

func newEvictQueue(capacity int) *evictQueue {
	return &evictQueue{boundedQueue: boundedQueue{capacity: capacity}}
}

func (q *evictQueue) Push(e Entry) PushResult {
	if r := q.boundedQueue.Push(e); r.Stored || e.Lane != LaneUrgent {
		return r
	}
	l := q.lanes[LaneNormal]
	for i := len(l) - 1; i >= 0; i-- {
		if !q.evictAll && slices.ContainsFunc(l[i].Items, EntryItem.relation) {
			continue
		}
		v := q.Remove(LaneNormal, i)
		q.lanes[LaneUrgent] = append(q.lanes[LaneUrgent], e)
		return PushResult{Stored: true, Evicted: []Entry{v}}
	}
	return PushResult{}
}

func holdingOf(id ItemID, g GroupID) EntryItem {
	return EntryItem{ID: id, Msg: Have{Group: g, Bits: Bits{1}}}
}

// TestWriterEviction, the writer's part: an evicted answer is owed, an evicted push
// unpushed and owed as an offer (not when the group expired, and withdrawn by a push of the same
// index), a relation evicted is reported as the queue's fault, an evicted ask is named for the node
// to retire, and each eviction is one report.
func TestWriterEviction(t *testing.T) {
	const g = GroupID("g")
	r := newWriterRig(t, wideRoom, WriterConfig{})
	eq := newEvictQueue(2)
	e, q := r.end(1, eq)
	r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{pushOf(1, g, 1)}})
	r.w.Enqueue(e, Entry{ID: 2, Items: []EntryItem{answer(2, g, 2)}})
	a := r.w.Enqueue(e, Entry{ID: 3, Lane: LaneUrgent, Items: []EntryItem{holdingOf(3, g)}})
	we := r.w.ends[e]
	if a.Items[0].Fate != Queued || len(r.reports) != 1 || r.reports[0].Kind != ReportEvicted ||
		describe(r.reports[0].Evicted[0]) != "g/2:answer" || len(we.owedAnswers) != 1 || we.owedAnswers[0].Msg.(Chunk).Index != 2 {
		t.Fatalf("answer evicted: receipt %s, reports %+v, owed answers %+v", receipts(a), r.reports, we.owedAnswers)
	}
	r.w.Enqueue(e, Entry{ID: 4, Lane: LaneUrgent, Items: []EntryItem{holdingOf(4, g)}})
	if len(r.reports) != 2 || describe(r.reports[1].Evicted[0]) != "g/1" || we.pushed[g].Has(1) || !we.owed[g].Has(1) {
		t.Fatalf("push evicted: reports %d, pushed %v, owed %v", len(r.reports), we.pushed[g], we.owed[g])
	}
	// The pops: the two holdings, the offer owed riding on the first (next_to_send's with_owed on
	// the urgent lane too), then the owed answer.
	var order []string
	for {
		b, ok := r.poll(q)
		if !ok {
			break
		}
		order = append(order, describe(b.Entry))
	}
	if got := strings.Join(order, " | "); got != "have:g[0] offer:g[1] | have:g[0] | g/2:answer" {
		t.Fatalf("written %q", got)
	}

	// An expired group's evicted push owes nothing.
	r.w.Enqueue(e, Entry{ID: 5, Items: []EntryItem{pushOf(5, "h", 1)}})
	r.w.Enqueue(e, Entry{ID: 6, Items: []EntryItem{pushOf(6, g, 3)}})
	r.w.noteExpired("h")
	r.w.Enqueue(e, Entry{ID: 7, Lane: LaneUrgent, Items: []EntryItem{holdingOf(7, g)}}) // evicts g/3
	r.w.Enqueue(e, Entry{ID: 8, Lane: LaneUrgent, Items: []EntryItem{holdingOf(8, g)}}) // evicts h/1
	if we.owed["h"].Count() > 0 {
		t.Fatalf("an expired group's push owed: %v", we.owed["h"])
	}
	if !we.owed[g].Has(3) {
		t.Fatal("g/3 evicted and not owed")
	}
	for range 2 {
		r.poll(q)
	}

	// An evicted ask is named; a relation evicted is the queue's fault.
	r.poll(q)
	n := len(r.reports)
	r.w.Enqueue(e, Entry{ID: 10, Items: []EntryItem{askOf(10, g, 7)}})
	r.w.Enqueue(e, Entry{ID: 11, Items: []EntryItem{{ID: 11, Msg: Graft{}}}})
	eq.evictAll = true
	r.w.Enqueue(e, Entry{ID: 12, Lane: LaneUrgent, Items: []EntryItem{holdingOf(12, g)}})
	if rep := r.reports[len(r.reports)-1]; len(r.reports) != n+1 || !rep.RelationEvicted {
		t.Fatalf("a GRAFT evicted: %+v", r.reports[n:])
	}
	r.poll(q) // the holding; the ask stays, and a second holding fills the queue
	r.w.Enqueue(e, Entry{ID: 13, Lane: LaneUrgent, Items: []EntryItem{holdingOf(13, g)}})
	r.w.Enqueue(e, Entry{ID: 14, Lane: LaneUrgent, Items: []EntryItem{holdingOf(14, g)}})
	if rep := r.reports[len(r.reports)-1]; len(rep.EvictedAsks) != 1 || rep.EvictedAsks[0].Item != 10 {
		t.Fatalf("the ask's eviction: %+v", rep)
	}
}

// TestWriterEvictionWithdrawn: the offer owed for an evicted push is withdrawn by a later push of the
// same chunk, admitted before any pop: a pop would carry the offer away.
func TestWriterEvictionWithdrawn(t *testing.T) {
	const g = GroupID("g")
	r := newWriterRig(t, wideRoom, WriterConfig{})
	eq := newEvictQueue(1)
	e, q := r.end(1, eq)
	r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{pushOf(1, g, 3)}})
	r.w.Enqueue(e, Entry{ID: 2, Lane: LaneUrgent, Items: []EntryItem{holdingOf(2, g)}}) // evicts g/3
	we := r.w.ends[e]
	if !we.owed[g].Has(3) || we.pushed[g].Has(3) {
		t.Fatalf("g/3 evicted: owed %v, pushed %v", we.owed[g], we.pushed[g])
	}
	eq.capacity++ // a place frees without a pop
	r.w.Enqueue(e, Entry{ID: 3, Items: []EntryItem{pushOf(3, g, 3)}})
	if we.owed[g].Has(3) || !we.pushed[g].Has(3) {
		t.Fatalf("a push of g/3 admitted: owed %v, pushed %v", we.owed[g], we.pushed[g])
	}
	var order []string
	for {
		b, ok := r.poll(q)
		if !ok {
			break
		}
		order = append(order, describe(b.Entry))
	}
	if got := strings.Join(order, " | "); got != "have:g[0] | g/3" {
		t.Fatalf("written %q", got)
	}
}

// TestWriterOwedRelations: a refused relation is owed, and every later one behind it in order; the
// writer queues them first, a JOIN on the urgent lane, before anything else; our JOIN's admitted bit
// is set when it is queued, not when it is owed. Storage replaced on the same end keeps them.
func TestWriterOwedRelations(t *testing.T) {
	r := newWriterRig(t, wideRoom, WriterConfig{})
	e, q := r.end(1, NewQueue(1, nil))
	r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{filler(1)}})
	a := r.w.Enqueue(e, Entry{ID: 2, Lane: LaneUrgent, Items: []EntryItem{{ID: 2, Msg: Join{ObjectType: TypePayload}}}})
	b := r.w.Enqueue(e, Entry{ID: 3, Items: []EntryItem{{ID: 3, Msg: Graft{}}}})
	if a.Items[0].Recovery != RecoverOwedRelation || b.Items[0].Cause != CauseBehindOwed || r.w.Joined(e, TypePayload) {
		t.Fatalf("join %s, graft %s, joined %v", receipts(a), receipts(b), r.w.Joined(e, TypePayload))
	}
	// The storage is replaced before any pop: the owed relations go to the new queue first, and
	// the filler, an offer the old queue held, is owed and rides on the first write.
	q2 := r.w.attach(e, NewQueue(4, nil))
	if _, _, err := r.w.Poll(q); err != ErrStaleQueue {
		t.Fatalf("the old queue's poll: %v", err)
	}
	var order []string
	for {
		bt, ok := r.poll(q2)
		if !ok {
			break
		}
		order = append(order, describe(bt.Entry))
	}
	if got := strings.Join(order, " | "); got != "join offer:filler[0] | graft" || !r.w.Joined(e, TypePayload) {
		t.Fatalf("written %q, joined %v", got, r.w.Joined(e, TypePayload))
	}
}

// TestWriterNextToSend is next_to_send's order: urgent first; a control-only head of the normal lane
// at once; a source's own chunks before other pushes; the rarest with card 9, the earliest on a tie;
// and owed offers on their own when the normal lane is empty, less what was pushed or is held.
func TestWriterNextToSend(t *testing.T) {
	const g = GroupID("g")
	r := newWriterRig(t, wideRoom, WriterConfig{Pick: PickRarest})
	e, q := r.end(1, NewQueue(16, nil))
	other := End{kind: ExchangeLink, number: 2, generation: 1}
	r.w.attach(other, NewQueue(1, nil))
	var held Bits
	held.Set(1)
	r.w.notePeerHas(other, g, held) // index 1 has a holder; 2 has none
	r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{pushOf(1, g, 1)}})
	r.w.Enqueue(e, Entry{ID: 2, Items: []EntryItem{pushOf(2, g, 2)}})
	own := pushOf(3, g, 5)
	own.Marks |= MarkOwn
	r.w.Enqueue(e, Entry{ID: 3, Items: []EntryItem{own}})
	r.w.Enqueue(e, Entry{ID: 4, Lane: LaneUrgent, Items: []EntryItem{holdingOf(4, g)}})
	r.w.Enqueue(e, Entry{ID: 5, Items: []EntryItem{{ID: 5, Msg: Have{Group: g, Bits: Bits{0x80}, Offer: true}}}})
	var order []string
	for {
		b, ok := r.poll(q)
		if !ok {
			break
		}
		order = append(order, describe(b.Entry))
	}
	if got := strings.Join(order, " | "); got != "have:g[0] | g/5 | g/2 | g/1 | offer:g[7]" {
		t.Fatalf("written %q", got)
	}
	// Owed offers alone: owed 1, 2 and 6; 1 and 2 were pushed, 6 is held by the peer: nothing; 4 owed
	// and neither: an offer of 4 alone.
	we := r.w.ends[e]
	we.mu.Lock()
	we.owed.set(g, 6)
	we.mu.Unlock()
	var six Bits
	six.Set(6)
	r.w.notePeerHas(e, g, six)
	if b, ok := r.poll(q); ok {
		t.Fatalf("an offer of nothing: %q", describe(b.Entry))
	}
	we.mu.Lock()
	we.owed.set(g, 4)
	we.mu.Unlock()
	if b, ok := r.poll(q); !ok || describe(b.Entry) != "offer:g[4]" {
		t.Fatalf("owed offers on their own: %q %v", describe(b.Entry), ok)
	}
}

// TestWriterDispatchWaits: Dispatch waits for room and for work, and returns when either comes: a
// writer in line is woken when the peer's holding frees room, and an idle writer by an enqueue.
func TestWriterDispatchWaits(t *testing.T) {
	const g = GroupID("g")
	r := newWriterRig(t, func(now func() time.Time) Room { return NewByteRoom(600, time.Second, now, nil) }, WriterConfig{})
	price := func(End, Entry) int { return 500 }
	e1, q1 := r.end(1, NewQueue(4, price))
	e2, q2 := r.end(2, NewQueue(4, price))
	r.w.Enqueue(e1, Entry{ID: 1, Items: []EntryItem{pushOf(1, g, 0)}})
	if _, ok := r.poll(q1); !ok {
		t.Fatal("the first push")
	}
	r.w.Enqueue(e2, Entry{ID: 2, Items: []EntryItem{pushOf(2, g, 1)}})
	got := make(chan Batch, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() {
		b, err := r.w.Dispatch(ctx, q2)
		if err != nil {
			t.Error(err)
		}
		got <- b
	}()
	select {
	case b := <-got:
		t.Fatalf("written with no room: %q", describe(b.Entry))
	case <-time.After(50 * time.Millisecond):
	}
	var b0 Bits
	b0.Set(0)
	r.w.notePeerHas(e1, g, b0)
	if b := <-got; describe(b.Entry) != "g/1" {
		t.Fatalf("after the room freed: %q", describe(b.Entry))
	}
	go func() {
		b, err := r.w.Dispatch(ctx, q1)
		if err != nil {
			t.Error(err)
		}
		got <- b
	}()
	time.Sleep(20 * time.Millisecond)
	r.w.Enqueue(e1, Entry{ID: 3, Lane: LaneUrgent, Items: []EntryItem{holdingOf(3, g)}})
	if b := <-got; describe(b.Entry) != "have:g[0]" {
		t.Fatalf("after the enqueue: %q", describe(b.Entry))
	}
}

// TestWriterUnwritten: a chunk the binding left unwritten gives its room back at once, and the node
// is told of its flight as of a timeout, and a room that keeps its own copy of the peer's holdings
// forgets the chunk's group. Naming a chunk the batch didn't carry frees nothing, and a batch whose
// queue was replaced, which timed its flights out at the close, tells nothing more.
func TestWriterUnwritten(t *testing.T) {
	const g = GroupID("g")
	var room *forgetRoom
	r := newWriterRig(t, func(now func() time.Time) Room {
		room = &forgetRoom{Room: NewByteRoom(600, time.Hour, now, nil)}
		return room
	}, WriterConfig{})
	price := func(End, Entry) int { return 500 }
	e1, q1 := r.end(1, NewQueue(4, price))
	e2, q2 := r.end(2, NewQueue(4, price))
	timedOut := func() []string {
		r.mu.Lock()
		defer r.mu.Unlock()
		var out []string
		for _, rep := range r.reports {
			if rep.Kind == ReportTimedOut {
				for _, f := range rep.Chunks {
					out = append(out, fmt.Sprintf("%d:%s/%d", rep.Queue.End.number, f.Group, f.Index))
				}
			}
		}
		return out
	}
	r.w.Enqueue(e1, Entry{ID: 1, Items: []EntryItem{pushOf(1, g, 0)}})
	b1, ok := r.poll(q1)
	if !ok {
		t.Fatal("the first push")
	}
	r.w.Enqueue(e2, Entry{ID: 2, Items: []EntryItem{pushOf(2, g, 1)}})
	if b, ok := r.poll(q2); ok {
		t.Fatalf("written with no room: %q", describe(b.Entry))
	}
	r.w.Unwritten(q1, b1, []Projection{{g, 5}}, r.now)
	if b, ok := r.poll(q2); ok || len(timedOut()) > 0 || len(room.forgot) > 0 {
		t.Fatalf("after a chunk the batch didn't carry: written %q, timed out %v, room told %v",
			describe(b.Entry), timedOut(), room.forgot)
	}
	r.w.Unwritten(q1, b1, []Projection{{g, 0}}, r.now)
	b2, ok := r.poll(q2)
	if !ok || describe(b2.Entry) != "g/1" {
		t.Fatalf("after g/0 went unwritten: %q %v", describe(b2.Entry), ok)
	}
	if got := timedOut(); !slices.Equal(got, []string{"1:g/0"}) || !slices.Equal(room.forgot, []GroupID{g}) {
		t.Fatalf("timed out %v, room told %v; want [1:g/0], [g]", got, room.forgot)
	}
	r.end(2, NewQueue(4, price)) // q2's close times its flight of g/1 out
	r.w.Unwritten(q2, b2, []Projection{{g, 1}}, r.now)
	if got := timedOut(); !slices.Equal(got, []string{"1:g/0", "2:g/1"}) {
		t.Fatalf("timed out %v, want [1:g/0 2:g/1]", got)
	}
}

// TestWriterDetachClose: a detached queue answers Dispatch with ErrStaleQueue and the end discards
// what comes for it, keeping its owed work for the next queue; a closed end forgets everything.
func TestWriterDetachClose(t *testing.T) {
	r := newWriterRig(t, wideRoom, WriterConfig{})
	e, q := r.end(1, NewQueue(1, nil))
	r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{filler(1)}})
	r.w.Enqueue(e, Entry{ID: 2, Items: []EntryItem{{ID: 2, Msg: Graft{}}}}) // owed
	r.w.detach(q)
	if _, _, err := r.w.Poll(q); err != ErrStaleQueue {
		t.Fatalf("poll after detach: %v", err)
	}
	if a := r.w.Enqueue(e, Entry{ID: 3, Items: []EntryItem{answer(3, "g", 1)}}); a.Items[0].Cause != CauseMissingQueue {
		t.Fatalf("enqueue after detach: %s", receipts(a))
	}
	q2 := r.w.attach(e, NewQueue(4, nil))
	// The filler the detached queue held is an offer, owed and riding on the GRAFT.
	if b, ok := r.poll(q2); !ok || describe(b.Entry) != "graft offer:filler[0]" {
		t.Fatalf("the owed GRAFT in the next queue: %q %v", describe(b.Entry), ok)
	}
	r.w.close(e)
	if a := r.w.Enqueue(e, Entry{ID: 4, Items: []EntryItem{answer(4, "g", 1)}}); a.Items[0].Cause != CauseMissingQueue {
		t.Fatalf("enqueue after close: %s", receipts(a))
	}
	if _, _, err := r.w.Poll(q2); err != ErrStaleQueue {
		t.Fatalf("poll after close: %v", err)
	}
}

// TestWriterAskForHeld: an ask queued for a chunk the node came to hold, or of a group that expired,
// is dropped at dispatch (filter_entry); the control beside it survives.
func TestWriterAskForHeld(t *testing.T) {
	r := newWriterRig(t, wideRoom, WriterConfig{})
	e, q := r.end(1, NewQueue(4, nil))
	r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{askOf(1, "g", 2), askOf(2, "g", 3), askOf(3, "h", 0), holdingOf(4, "g")}})
	r.w.noteHeld("g", 2)
	r.w.noteExpired("h")
	if b, ok := r.poll(q); !ok || describe(b.Entry) != "ask:g/3 have:g[0]" {
		t.Fatalf("written %q %v", describe(b.Entry), ok)
	}
}
