package seacast

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// The writer's waits, replayed from the recorded binding's traces: a writer waiting for its room
// (the binding's hose) and how the wait ends.

// ftHose is the recorded binding's hose as a Room, counted as it counts: frames in flight against
// its limit, writers waiting in line (first come, first served) and slots taken. A writer with data
// to choose waits (Before) for a slot, an urgent entry or its context's end; a slot a pop doesn't
// use goes back and is not counted taken. Each chunk sent holds a slot until a holding newly adds
// it, or the queue's close; a second copy of a cell still in flight gives its slot back at once (one
// acknowledgement covers both). A close leaves the queue's waiter waiting: a grant comes, and the
// writer gives it back. take and release are the test's own slot, another peer's frame in flight.
type ftHose struct {
	mu                        sync.Mutex
	limit, inflight, acquires int
	waiters                   []*ftHoseWaiter
	flights                   map[QueueRef][]chunkKey
	// theirs is the peer's holdings as each queue learned them: a release is on new bits only.
	theirs map[QueueRef]map[chunkKey]bool
}

type ftHoseWaiter struct {
	granted chan struct{}
	done    bool // granted, or withdrawn
}

// ftHoseGrant is one slot.
type ftHoseGrant struct{}

func newFTHose(limit int) *ftHose {
	return &ftHose{limit: limit, flights: map[QueueRef][]chunkKey{}, theirs: map[QueueRef]map[chunkKey]bool{}}
}

func (h *ftHose) note() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return fmt.Sprintf("hose %d of %d in flight, %d waiting, %d slots taken", h.inflight, h.limit, len(h.waiters), h.acquires)
}

func (h *ftHose) takeLocked() { h.inflight++; h.acquires++ }

func (h *ftHose) wakeLocked() {
	for len(h.waiters) > 0 && h.inflight < h.limit {
		w := h.waiters[0]
		h.waiters = h.waiters[1:]
		h.takeLocked()
		w.done = true
		close(w.granted)
	}
}

// take is the test's slot; release gives it back.
func (h *ftHose) take() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.takeLocked()
}

func (h *ftHose) release() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.inflight--
	h.wakeLocked()
}

// withdraw takes w out of the line; a slot granted to it meanwhile goes back.
func (h *ftHose) withdraw(w *ftHoseWaiter) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if i := slices.Index(h.waiters, w); i >= 0 {
		h.waiters = slices.Delete(h.waiters, i, i+1)
		return
	}
	h.inflight--
	h.wakeLocked()
}

func (h *ftHose) Open(QueueRef, RoomEvents) {}

func (h *ftHose) Before(_ QueueRef, eligibleData bool) RoomWait {
	if !eligibleData {
		return nil
	}
	return func(ctx context.Context, urgent <-chan struct{}) (Grant, bool, error) {
		h.mu.Lock()
		if h.inflight < h.limit && len(h.waiters) == 0 {
			h.takeLocked()
			h.mu.Unlock()
			return ftHoseGrant{}, false, nil
		}
		w := &ftHoseWaiter{granted: make(chan struct{})}
		h.waiters = append(h.waiters, w)
		h.mu.Unlock()
		select {
		case <-w.granted:
			return ftHoseGrant{}, false, nil
		case <-urgent:
			h.withdraw(w)
			return nil, true, nil
		case <-ctx.Done():
			h.withdraw(w)
			return nil, false, ctx.Err()
		}
	}
}

func (h *ftHose) Take(_ QueueRef, held Grant, _ int) (Grant, bool) {
	if held != nil {
		return held, true
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.inflight < h.limit && len(h.waiters) == 0 {
		h.takeLocked()
		return ftHoseGrant{}, true
	}
	return nil, false
}

func (h *ftHose) Settle(q QueueRef, g Grant, sent []Flight, _ time.Time) {
	if g == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(sent) == 0 { // unused
		h.inflight--
		h.acquires--
		h.wakeLocked()
		return
	}
	h.inflight += len(sent) - 1
	for _, f := range sent {
		k := chunkKey{f.Group, f.Index}
		if slices.Contains(h.flights[q], k) { // a second copy of one cell: its slot goes back unused
			h.inflight--
			h.acquires--
			continue
		}
		h.flights[q] = append(h.flights[q], k)
	}
	h.wakeLocked()
}

func (h *ftHose) Leave(QueueRef)         {}
func (h *ftHose) Writing(QueueRef, bool) {}

func (h *ftHose) Release(q QueueRef, g GroupID, indices []uint32, _ time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	known := h.theirs[q]
	if known == nil {
		known = map[chunkKey]bool{}
		h.theirs[q] = known
	}
	for _, i := range indices {
		k := chunkKey{g, i}
		if known[k] {
			continue // not newly added: the fork's hose hears only new bits
		}
		known[k] = true
		if j := slices.Index(h.flights[q], k); j >= 0 {
			h.flights[q] = slices.Delete(h.flights[q], j, j+1)
			h.inflight--
		}
	}
	h.wakeLocked()
}

func (h *ftHose) Close(q QueueRef) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.inflight -= len(h.flights[q])
	delete(h.flights, q)
	delete(h.theirs, q)
	h.wakeLocked()
}

// ftLoop is the binding's writer loop for the rig's peer, on a goroutine of its own in a synctest
// bubble: Dispatch waits as the binding's writer does, and hands each batch to the scene, which
// writes it on its own goroutine (ftRig.write) when the bubble is still.
type ftLoop struct {
	r       *ftRig
	batches chan Batch
	ack     chan struct{}
	done    chan struct{}
	err     error
}

func (r *ftRig) loop(ctx context.Context) *ftLoop {
	l := &ftLoop{r: r, batches: make(chan Batch), ack: make(chan struct{}), done: make(chan struct{})}
	ref := r.refs[r.peer]
	go func() {
		defer close(l.done)
		for {
			b, err := r.n.w.Dispatch(ctx, ref)
			if err != nil {
				l.err = err
				return
			}
			l.batches <- b
			<-l.ack
		}
	}()
	return l
}

// settle runs the bubble until it is still, writing each batch the writer hands over; ended says
// whether the writer's Dispatch ended (with l.err).
func (l *ftLoop) settle() (ended bool) {
	for {
		synctest.Wait()
		select {
		case b := <-l.batches:
			l.r.write(b)
			l.ack <- struct{}{}
		case <-l.done:
			return true
		default:
			return false
		}
	}
}

// waitEnd names how a Dispatch ended, in the recorded binding's words.
func waitEnd(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "cancelled"
	case errors.Is(err, ErrStaleQueue):
		return "closed"
	}
	return fmt.Sprintf("other (%v)", err)
}

// TestForkTraceHoseWait is the hose's wait: S's only hose slot is the test's (another peer's frame
// in flight), and a chunk queued to B waits for it. The cases: an urgent entry interrupts the wait
// and goes, and the wait is registered again, then the slot released sends the chunk; the group's
// entries are discarded while the wait stays registered, and the slot, once released, is granted
// and goes back unused; B's queue closed while waiting, and the grant that comes later goes back.
func TestForkTraceHoseWait(t *testing.T) {
	for _, c := range []struct {
		name, about string
		then        func(r *ftRig, h *ftHose, l *ftLoop, g GroupID)
	}{
		{"hose-wait-urgent", "an urgent entry while B's queue waits for the hose, then the slot released", func(r *ftRig, h *ftHose, l *ftLoop, g GroupID) {
			r.n.w.Enqueue(r.n.ends[r.peer], Entry{Lane: LaneUrgent, Items: []EntryItem{{Msg: Have{Group: rigGroup(2), Bits: bitsOf(0)}}}})
			l.settle()
			r.rec.line("after the urgent entry: %s", h.note())
			h.release()
			r.rec.line("the test's slot released")
			l.settle()
			r.rec.line("after the release: %s", h.note())
		}},
		{"hose-discard-waiting", "the waiting group's entries discarded, then the slot released", func(r *ftRig, h *ftHose, l *ftLoop, g GroupID) {
			r.rec.line("discarded %d entries of the group", r.n.w.discardQueued(g, false))
			l.settle()
			r.rec.line("after the discard: %s", h.note())
			h.release()
			r.rec.line("the test's slot released")
			l.settle()
			r.rec.line("after the release: %s", h.note())
		}},
		{"hose-close-waiting", "B's queue closed while it waits behind the test's frame, then the slot released", func(r *ftRig, h *ftHose, l *ftLoop, g GroupID) {
			r.n.DetachQueue(r.now, r.refs[r.peer])
			r.rec.line("B's queue closed")
			l.settle()
			r.rec.line("after the close: %s", h.note())
			h.release()
			r.rec.line("the test's slot released")
			if !l.settle() || !errors.Is(l.err, ErrStaleQueue) {
				r.t.Errorf("the closed queue's writer: ended %v with %v, want ErrStaleQueue", l.err != nil, l.err)
			}
			r.rec.line("after the release: %s", h.note())
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newFTHose(1)
				r := newFTRigRoom(t, Config{}, h, "B", 8)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				l := r.loop(ctx)
				r.rec.mark("the case: " + c.about)
				r.rec.line("before: %s", h.note())
				h.take()
				r.rec.line("the test holds the slot: %s", h.note())
				g := rigGroup(1)
				r.n.w.Enqueue(r.n.ends[r.peer], Entry{Lane: LaneNormal, Items: []EntryItem{{Msg: rigChunk(g, 0)}}})
				l.settle()
				r.rec.line("chunk 0 queued: %s", h.note())
				c.then(r, h, l, g)
				ftCheck(t, c.name, r.rec)
				cancel()
				l.settle()
			})
		})
	}
}

// TestForkTraceQueueWaitEnds is a writer waiting in Dispatch, on an empty queue or on the hose, and
// how the wait ends: its context cancelled, or its queue closed. A close doesn't end a wait on the
// hose: the other frame's slot released does, with a grant the closed queue's writer gives back.
func TestForkTraceQueueWaitEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := newFTRec()
		rec.mark("a writer waiting in Dispatch, and how the wait ends")
		wait := func(name string, hose bool, end func(r *ftRig, cancel context.CancelFunc)) {
			h := newFTHose(1)
			r := newFTRigRoom(t, Config{}, h, "B", 4)
			r.rec = rec
			r.q.rec = rec
			if hose {
				h.take() // another queue's frame in flight
				r.n.w.Enqueue(r.n.ends[r.peer], Entry{Lane: LaneNormal, Items: []EntryItem{{Msg: rigChunk(rigGroup(1), 0)}}})
				rec.lines = rec.lines[:len(rec.lines)-1] // the recorded queue was handed the frame directly
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			l := r.loop(ctx)
			l.settle()
			end(r, cancel)
			if !l.settle() {
				h.mu.Lock()
				waiters := len(h.waiters)
				h.mu.Unlock()
				rec.line("%s: still waiting (hose waiters %d); the other frame's slot released", name, waiters)
				h.release()
				if !l.settle() {
					t.Fatalf("%s: the writer still waits after the release", name)
				}
			}
			line := name + ": " + waitEnd(l.err)
			if hose {
				h.mu.Lock()
				line += fmt.Sprintf(", hose waiters %d, in flight %d", len(h.waiters), h.inflight)
				h.mu.Unlock()
			}
			rec.line("%s", line)
		}
		cancelIt := func(_ *ftRig, cancel context.CancelFunc) { cancel() }
		closeIt := func(r *ftRig, _ context.CancelFunc) { r.n.DetachQueue(r.now, r.refs[r.peer]) }
		wait("empty queue, context cancelled", false, cancelIt)
		wait("empty queue, queue closed", false, closeIt)
		wait("waiting on the hose, context cancelled", true, cancelIt)
		wait("waiting on the hose, queue closed", true, closeIt)
		ftCheck(t, "queue-wait-ends", rec)
	})
}

// TestWriterDiscardQueued is discard_queued (seacast-lite.md §4.6) at the writer: g's chunks, offers
// and asks leave the queue, an entry keeps its other items, and the offers and answers owed of g
// go; holdings of g and every item of another group stay.
func TestWriterDiscardQueued(t *testing.T) {
	g, o := rigGroup(1), rigGroup(2)
	r := newNodeRig(t, Config{}, func() Queue { return NewQueue(16, nil) }, "B")
	end := r.n.ends["B"]
	w := r.n.w
	ask := func(gr GroupID, i uint32) EntryItem { return askOf(r.n.item(), gr, i) }
	w.Enqueue(end, Entry{Lane: LaneNormal, Items: []EntryItem{{Msg: rigChunk(g, 0)}}})
	w.Enqueue(end, Entry{Lane: LaneNormal, Items: []EntryItem{{Msg: rigChunk(o, 0)}}})
	w.Enqueue(end, Entry{Lane: LaneNormal, Items: []EntryItem{{Msg: Have{Group: g, Bits: bitsOf(1), Offer: true}}, ask(o, 1)}})
	w.Enqueue(end, Entry{Lane: LaneNormal, Items: []EntryItem{ask(g, 2), ask(g, 3)}})
	w.Enqueue(end, Entry{Lane: LaneUrgent, Items: []EntryItem{{Msg: Have{Group: g, Bits: bitsOf(4)}}}})
	we := w.ends[end]
	we.mu.Lock()
	we.owed = groupSet{g: bitsOf(5), o: bitsOf(5)}
	we.owedAnswers = []EntryItem{{Msg: rigChunk(g, 6), Marks: MarkSolicited}, {Msg: rigChunk(o, 6), Marks: MarkSolicited}}
	we.mu.Unlock()
	if n := w.discardQueued(g, false); n != 3 {
		t.Errorf("discard_queued changed %d entries, want 3", n)
	}
	we.mu.Lock()
	owed, answers := len(we.owed), len(we.owedAnswers)
	_, kept := we.owed[o]
	we.mu.Unlock()
	if owed != 1 || !kept || answers != 1 {
		t.Errorf("owed offers %d (other group's kept %v), owed answers %d; want 1, true, 1", owed, kept, answers)
	}
	got := r.drain("B", map[GroupID]string{g: "g", o: "o"})
	want := []string{"have:g[4] offer:o[5]", "o/0", "ask:o/1", "o/6:answer"} // the owed offer rides the first batch
	if !slices.Equal(got, want) {
		t.Errorf("written after the discard:\n  %v\nwant\n  %v", got, want)
	}
}

// TestNodeExpireDiscardHoldings: a group's expiry takes its chunks out of the queue and leaves its
// holding queued, which is then written (seacast-lite.md §4.6); with DiscardHoldings the holding
// leaves too. Another group's holding stays either way.
func TestNodeExpireDiscardHoldings(t *testing.T) {
	g, o := rigGroup(1), rigGroup(2)
	for _, c := range []struct {
		discard bool
		want    []string
	}{
		{false, []string{"have:g[4]", "have:o[4]"}},
		{true, []string{"have:o[4]"}},
	} {
		r := newNodeRig(t, Config{DiscardHoldings: c.discard}, func() Queue { return NewQueue(16, nil) }, "B")
		end := r.n.ends["B"]
		r.n.w.Enqueue(end, Entry{Lane: LaneUrgent, Items: []EntryItem{{Msg: Have{Group: g, Bits: bitsOf(4)}}}})
		r.n.w.Enqueue(end, Entry{Lane: LaneUrgent, Items: []EntryItem{{Msg: Have{Group: o, Bits: bitsOf(4)}}}})
		r.n.w.Enqueue(end, Entry{Lane: LaneNormal, Items: []EntryItem{{Msg: rigChunk(g, 0)}}})
		r.n.Expire(r.now, g)
		if got := r.drain("B", map[GroupID]string{g: "g", o: "o"}); !slices.Equal(got, c.want) {
			t.Errorf("DiscardHoldings %v: written after the expiry %v, want %v", c.discard, got, c.want)
		}
	}
}

// TestForkTraceAskReissued is an ask reissued and the old report: S asks B for an offered chunk;
// the ask is written and its report held. B doesn't answer, and the window closes (200ms). The
// recorded binding asked again: no promise was open, as the first report hadn't come. Here the
// first ask is outstanding from its write until its report is taken (seacast-lite.md §6.1's
// outstanding), so the retry asks nobody: B is the chunk's only announcer. The old report then
// opens the promise, timed from the write, and the writer runs the filler alone. An ask reissued
// before an old report, after its first was evicted, is TestNodeAskReissuedBeforeReport's.
func TestForkTraceAskReissued(t *testing.T) {
	g := rigGroup(1)
	r := newFTRig(t, Config{AskOnOffer: true, Retry: true, Window: 200 * time.Millisecond,
		Promise: 400 * time.Millisecond, ParkTTL: 10 * time.Second}, "B", 8)
	r.rec.detail = true
	r.n.Known(r.now, g)
	promises := func(when string) {
		n := 0
		for _, k := range r.timers {
			if k == TimerPromise {
				n++
			}
		}
		r.rec.line("%s: promises opened at write (counters): score %d, park %d", when, r.stockAsks, n)
	}
	retries := 0 // the retry's runs, and its timers armed
	r.n.hooks.rule = func(nr nodeRule) {
		if nr == nrRetry {
			retries++
		}
	}
	retryTimers := func() int {
		n := 0
		for _, k := range r.timers {
			if k == TimerRetry {
				n++
			}
		}
		return n
	}
	r.rec.mark("the case: B offers chunk 0 of a group, S asks, the report held")
	r.n.Frame(r.now, r.n.ends["B"], Frame{Have{Group: g, Bits: bitsOf(0), Offer: true}})
	b, ok := r.pop("B")
	if !ok {
		t.Fatal("no ask to write")
	}
	b, _ = r.n.w.Finalize(r.refs["B"], b)
	r.rec.line("written %s", r.rec.entry(b.Entry))
	r.n.w.Done(r.refs["B"], b, WriteOK, r.now)
	held := r.reports
	r.reports = nil
	asks := 0
	for _, rep := range held {
		rep.r.WrittenAsks(func(AskItem) { asks++ })
	}
	r.rec.line("the first ask's report held (%d asks)", asks)
	r.filler()
	r.hold() // the writer held on the filler's write
	r.rec.mark("the ask discipline asks again; the writer is held")
	r.advance(200 * time.Millisecond)
	if retries != 1 || retryTimers() != 2 || r.q.occupancy() != "occupancy 0 of 8" {
		t.Fatalf("at the window's close: %d retries ran, %d retry timers armed, %s; want the one retry, "+
			"which found the ask outstanding, asked nobody and armed itself again", retries, retryTimers(),
			r.q.occupancy())
	}
	r.rec.line("%s", r.q.occupancy())
	r.rec.mark("the old report delivered, the new ask still queued")
	for _, rep := range held {
		r.n.Written(r.now, rep.end, rep.r)
	}
	promises("after the old report")
	r.rec.mark("the writer runs")
	r.advance(100 * time.Millisecond) // the filler's write ends 300ms after the first ask
	r.run()
	promises("after the new ask's write")
	const outstanding = "an ask written is outstanding until the node takes its report (seacast-lite.md §6.1: no " +
		"second ask of a peer while one is outstanding); the recorded binding opened the promise only at the " +
		"report's pickup, and asked again while the report was held"
	ftCheck(t, "ask-reissued", r.rec,
		ftDiff{At: 4, Why: outstanding},
		ftDiff{At: 5, With: []string{"occupancy 0 of 8"}, Why: outstanding},
		ftDiff{At: 8, Why: outstanding})
}

// TestWriterHoldsOneGrant is a writer handed a grant while it holds one: the second goes back, and
// the writer stays with its queue. A grant for a queue that left goes back, and hold says so.
func TestWriterHoldsOneGrant(t *testing.T) {
	h := newFTHose(2)
	r := newFTRigRoom(t, Config{}, h, "B", 8)
	w, ref := r.n.w, r.refs["B"]
	we := w.ends[r.n.ends["B"]]
	h.take()
	h.take()
	for range 2 {
		if !w.hold(we, ref, ftHoseGrant{}) {
			t.Fatal("hold gave up a current queue")
		}
	}
	if got, want := h.note(), "hose 1 of 2 in flight, 0 waiting, 1 slots taken"; got != want {
		t.Errorf("after two grants held: %s, want %s", got, want)
	}
	r.n.DetachQueue(r.now, ref)
	h.take()
	if w.hold(we, ref, ftHoseGrant{}) {
		t.Error("hold kept a grant for a queue that left")
	}
	if got, want := h.note(), "hose 0 of 2 in flight, 0 waiting, 0 slots taken"; got != want {
		t.Errorf("after the detach: %s, want %s", got, want)
	}
}
