package seacast

import (
	"slices"
	"testing"
	"time"
)

// The binding's view of a write: whether a scheduled RPC was admitted (RPCOK), the asks a loss took
// at their send (Simulated), and the asks a loss took at their pop (AskLoss, LostOnly and
// AccountedAsks).

// chunkEntry is an entry of one solicited chunk for each index, of g.
func chunkEntry(r *nodeRig, g GroupID, indices ...uint32) Entry {
	e := Entry{ID: r.n.entry(), Lane: LaneNormal}
	for _, i := range indices {
		e.Items = append(e.Items, EntryItem{ID: r.n.item(), Msg: rigChunk(g, i), Marks: MarkSolicited})
	}
	return e
}

func TestAdmittedRPCOK(t *testing.T) {
	g := rigGroup(1)
	t.Run("stored_refused_missing", func(t *testing.T) {
		r := newNodeRig(t, Config{}, func() Queue { return NewQueue(1, nil) }, "B")
		end := r.n.ends["B"]
		if a := r.n.w.Enqueue(end, chunkEntry(r, g, 1)); !a.RPCOK || a.Items[0].Fate != Queued {
			t.Fatalf("an entry stored whole: RPCOK %v, %+v", a.RPCOK, a.Items)
		}
		if a := r.n.w.Enqueue(end, chunkEntry(r, g, 2)); a.RPCOK || a.Items[0].Fate != QueueFull {
			t.Fatalf("an entry refused: RPCOK %v, %+v", a.RPCOK, a.Items)
		}
		c := r.n.LinkUp(r.now, "C", ConnUnknown, nil).End()
		if a := r.n.w.Enqueue(c, chunkEntry(r, g, 3)); a.RPCOK || a.Items[0].Cause != CauseMissingQueue {
			t.Fatalf("an entry with no queue: RPCOK %v, %+v", a.RPCOK, a.Items)
		}
	})
	t.Run("split_in_part", func(t *testing.T) {
		r := newNodeRig(t, Config{}, func() Queue { return NewQueue(1, nil) }, "B")
		a := r.n.w.Enqueue(r.n.ends["B"], chunkEntry(r, g, 1, 2))
		if a.RPCOK || a.Items[0].Fate != Queued || a.Items[1].Fate != QueueFull {
			t.Fatalf("two chunks, the second refused: RPCOK %v, %+v", a.RPCOK, a.Items)
		}
	})
	t.Run("fragment_pusher", func(t *testing.T) {
		q := &rpcokPusher{Queue: NewQueue(1, nil), answer: true}
		r := newNodeRig(t, Config{}, func() Queue { return q }, "B")
		a := r.n.w.Enqueue(r.n.ends["B"], chunkEntry(r, g, 1))
		// The empty fragment took the one place; the chunk's fragment was refused.
		if want := []bool{true, false}; !slices.Equal(q.puts, want) {
			t.Fatalf("put's answers: %v, want %v", q.puts, want)
		}
		if !a.RPCOK || a.Items[0].Fate != QueueFull {
			t.Fatalf("the whole result: RPCOK %v (the adapter's answer is true), %+v", a.RPCOK, a.Items)
		}
	})
}

// rpcokPusher puts a fragment with no protocol item first, then the entry, and answers the whole
// entry with answer: the binding's boolean for its scheduled RPC.
type rpcokPusher struct {
	Queue
	answer bool
	puts   []bool
}

func (q *rpcokPusher) PushParts(e Entry, put func(Entry) Admitted) Admitted {
	q.puts = append(q.puts, put(Entry{Lane: e.Lane}).RPCOK)
	got := put(e)
	q.puts = append(q.puts, got.RPCOK)
	return Admitted{Items: got.Items, RPCOK: q.answer}
}

// sendLoss loses the asks lose names at their send, at the instant at, and puts the rest.
type sendLoss struct {
	Queue
	lose func(AskItem) bool
	at   time.Time
}

func (q *sendLoss) PushParts(e Entry, put func(Entry) Admitted) Admitted {
	out := Admitted{Items: make([]ItemReceipt, len(e.Items))}
	var kept []EntryItem
	var pos []int
	var lost []AskItem
	for k, it := range e.Items {
		out.Items[k].Item = it.ID
		if it.Ask != nil && q.lose(*it.Ask) {
			out.Items[k].QueueResult = QueueResult{Fate: Discarded, Cause: CauseLoss}
			lost = append(lost, *it.Ask)
			continue
		}
		kept, pos = append(kept, it), append(pos, k)
	}
	if len(lost) > 0 {
		out.Simulated = []LocalWrite{{At: q.at, Asks: lost}}
	}
	if len(kept) > 0 {
		e.Items = kept
		got := put(e)
		for j, rec := range got.Items {
			out.Items[pos[j]] = rec
		}
		out.RPCOK = got.RPCOK
	}
	return out
}

func TestAdmittedSimulated(t *testing.T) {
	g := rigGroup(1)
	cfg := Config{Retry: true, Promise: time.Second, Window: time.Second}
	q := &sendLoss{Queue: NewQueue(8, nil), lose: func(AskItem) bool { return true }}
	r := newNodeRig(t, cfg, func() Queue { return q }, "B")
	var due []time.Time
	r.n.hooks.armed = func(kind TimerKind, at time.Time) {
		if kind == TimerPromise {
			due = append(due, at)
		}
	}
	q.at = r.now.Add(-50 * time.Millisecond) // the loss's instant, before the node's
	ask := indexAsk(r.n.item(), g, 4)
	r.n.respond("B", []AskItem{ask}, nil)
	if _, queued := r.n.queued[askKeyOf("B", ask)]; queued {
		t.Fatal("the ask lost at its send is kept as queued")
	}
	if !r.n.promises.Promised("B", g, 4) {
		t.Fatal("the ask lost at its send opened no promise")
	}
	if want := q.at.Add(cfg.Promise); len(due) != 1 || !due[0].Equal(want) {
		t.Fatalf("the promise falls due at %v, want %v (the loss's instant plus PROMISE)", due, want)
	}
	due = nil
	r.n.sendProbe("B", g, 5)
	if r.n.promises.Promised("B", g, 5) || len(due) != 0 {
		t.Fatalf("a probe lost at its send started a promise: promised %v, due %v",
			r.n.promises.Promised("B", g, 5), due)
	}
}

// popLoss loses at the pop the asks lose names.
type popLoss struct {
	Queue
	lose func(AskItem) bool
}

func (q *popLoss) LoseAsk(_ End, a AskItem) bool { return q.lose(a) }

func TestAccountedAsksPartialLoss(t *testing.T) {
	g := rigGroup(1)
	cfg := Config{Retry: true, Promise: time.Second, Window: time.Second}
	var first ItemID
	q := &popLoss{Queue: NewQueue(8, nil), lose: func(a AskItem) bool { return a.Item == first }}
	r := newNodeRig(t, cfg, func() Queue { return q }, "B")
	a1, a2 := indexAsk(r.n.item(), g, 1), indexAsk(r.n.item(), g, 2)
	first = a1.Item
	r.n.respond("B", []AskItem{a1, a2}, nil)
	b, ok := r.pop("B")
	if !ok {
		t.Fatal("nothing popped")
	}
	b, mode := r.n.w.Finalize(r.refs["B"], b)
	if mode != WriteBytes {
		t.Fatalf("mode %d, want WriteBytes", mode)
	}
	r.n.w.Done(r.refs["B"], b, WriteOK, r.now)
	if len(r.reports) != 1 {
		t.Fatalf("%d reports, want 1", len(r.reports))
	}
	var written, accounted []ItemID
	r.reports[0].r.WrittenAsks(func(a AskItem) { written = append(written, a.Item) })
	r.reports[0].r.AccountedAsks(func(a AskItem) { accounted = append(accounted, a.Item) })
	if !slices.Equal(written, []ItemID{a2.Item}) || !slices.Equal(accounted, []ItemID{a1.Item, a2.Item}) {
		t.Fatalf("written %v, accounted %v; want [%d] and [%d %d]", written, accounted, a2.Item, a1.Item, a2.Item)
	}
	r.written()
	if !r.n.promises.Promised("B", g, 1) || !r.n.promises.Promised("B", g, 2) {
		t.Fatalf("promises: lost %v, written %v; want both open", r.n.promises.Promised("B", g, 1),
			r.n.promises.Promised("B", g, 2))
	}
}
