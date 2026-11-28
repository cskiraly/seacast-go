package seacast

import (
	"context"
	"testing"
	"time"
)

// The room's wait for a frame-counted hose: the writer waits whenever data waits in the normal lane,
// a chunk or a host's data whatever its price, and a normal pop that sends no chunk gives the grant
// back; an owed answer replayed into the queue takes no place from a later push.

func hoseRoom(h *ftHose) func(func() time.Time) Room {
	return func(func() time.Time) Room { return h }
}

// TestWriterReplayTakesNoPlace: an owed answer replayed into a queue with one place left takes it,
// and a push that comes after is admitted all the same.
func TestWriterReplayTakesNoPlace(t *testing.T) {
	const g = GroupID("g")
	r := newWriterRig(t, wideRoom, WriterConfig{})
	e, _ := r.end(1, NewQueue(2, nil))
	r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{pushOf(1, g, 1)}})
	we := r.w.ends[e]
	we.mu.Lock()
	we.owedAnswers = append(we.owedAnswers, chunkOf(g, 2))
	r.w.queueOwed(we)
	replayed := len(we.owedAnswers) == 0
	we.mu.Unlock()
	a := r.w.Enqueue(e, Entry{ID: 2, Items: []EntryItem{pushOf(2, g, 3)}})
	if !replayed || a.Items[0].Fate != Queued {
		t.Fatalf("the answer replayed %v; the push after it: %s", replayed, receipts(a))
	}
}

// TestWriterHoseCountsData: with the hose full, a chunk the queue prices at nothing and a host's
// data entry each make the writer wait.
func TestWriterHoseCountsData(t *testing.T) {
	const g = GroupID("g")
	for _, c := range []struct {
		name string
		item EntryItem
	}{
		{"unpriced chunk", pushOf(1, g, 1)},
		{"host data", EntryItem{ID: 1, Wire: "stock publish", Marks: MarkData}},
	} {
		h := newFTHose(1)
		h.take() // another peer's frame in flight
		r := newWriterRig(t, hoseRoom(h), WriterConfig{})
		e, q := r.end(1, NewQueue(4, nil))
		r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{c.item}})
		_, st, wait, err := r.w.next(q)
		if err != nil || st != dispatchWait || wait == nil {
			t.Errorf("%s with the hose full: state %v, a wait %v, %v", c.name, st, wait != nil, err)
		}
	}
}

// TestWriterControlPopGivesGrantBack: the writer waits for its chunk, the chunk's group is discarded
// meanwhile, and the slot comes. The pop that follows writes an ask alone, and the slot goes back
// with it.
func TestWriterControlPopGivesGrantBack(t *testing.T) {
	const g, other = GroupID("g"), GroupID("h")
	h := newFTHose(1)
	h.take()
	r := newWriterRig(t, hoseRoom(h), WriterConfig{})
	e, q := r.end(1, NewQueue(4, func(End, Entry) int { return 100 }))
	r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{pushOf(1, g, 1)}})
	r.w.Enqueue(e, Entry{ID: 2, Items: []EntryItem{askOf(2, other, 0)}})
	_, st, wait, _ := r.w.next(q)
	if st != dispatchWait || wait == nil {
		t.Fatalf("the writer with a chunk queued and the hose full: state %v", st)
	}
	r.w.discardQueued(g)
	h.release()
	grant, _, err := wait(context.Background(), nil)
	if err != nil || !r.w.hold(r.w.ends[e], q, grant) {
		t.Fatalf("the wait: %v", err)
	}
	b, st, _, _ := r.w.next(q)
	if st != dispatchReady || describe(b.Entry) != "ask:h/0" || h.note() != "hose 0 of 1 in flight, 0 waiting, 1 slots taken" {
		t.Fatalf("the pop after the slot: %v %q; %s", st, describe(b.Entry), h.note())
	}
}

// TestFTHoseFollowsTheFork: the test's hose counts as the fork's does. A second copy of a cell still
// in flight to the queue gives its slot back at once: one acknowledgement covers both. A holding
// releases a flight only on a bit it newly adds: a repeated one releases nothing.
func TestFTHoseFollowsTheFork(t *testing.T) {
	const g = GroupID("g")
	h := newFTHose(4)
	q := QueueRef{generation: 1}
	send := func(i uint32) {
		grant, ok := h.Take(q, nil, 0)
		if !ok {
			t.Fatalf("no slot for index %d: %s", i, h.note())
		}
		h.Settle(q, grant, []Flight{{Group: g, Index: i}}, time.Time{})
	}
	send(1)
	send(1)
	if got := h.note(); got != "hose 1 of 4 in flight, 0 waiting, 1 slots taken" {
		t.Fatalf("after two copies of one cell: %s", got)
	}
	h.Release(q, g, []uint32{1}, time.Time{})
	h.Release(q, g, []uint32{1, 2}, time.Time{}) // the peer holds 2 before its frame leaves
	send(2)
	h.Release(q, g, []uint32{1, 2}, time.Time{}) // repeated: nothing new
	if got := h.note(); got != "hose 1 of 4 in flight, 0 waiting, 2 slots taken" {
		t.Fatalf("after a repeated holding: %s", got)
	}
}
