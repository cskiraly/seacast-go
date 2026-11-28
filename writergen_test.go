package seacast

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
)

// The writer's queue generations: a queue that splits its own fragments, a queue replaced or
// detached while its work is under way, and the dispatchers of two generations of one end.

// splitQueue splits a logical entry itself, one item per fragment, as an adapter that keeps the
// entry's tail while it puts the head. between runs after the first fragment's put.
type splitQueue struct {
	Queue
	between func()
}

func (q *splitQueue) PushParts(e Entry, put func(Entry) Admitted) Admitted {
	var out Admitted
	for k := range e.Items {
		a := put(Entry{ID: e.ID, Lane: e.Lane, Items: e.Items[k : k+1]})
		out.Items = append(out.Items, a.Items...)
		if k == 0 && q.between != nil {
			q.between()
		}
	}
	return out
}

// TestWriterFragmentTail: a batch popped between two fragments carries the owed offer, and the
// second fragment, which shares the first's array, keeps its own item.
func TestWriterFragmentTail(t *testing.T) {
	const g = GroupID("g")
	r := newWriterRig(t, wideRoom, WriterConfig{})
	sq := &splitQueue{Queue: NewQueue(4, nil)}
	e, q := r.end(1, sq)
	r.w.ends[e].owed.set("h", 5) // an offer owed, which rides on the next write
	var first Batch
	sq.between = func() { first, _ = r.poll(q) }
	r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{pushOf(1, g, 1), pushOf(2, g, 2)}})
	b, _ := r.poll(q)
	if got := describe(first.Entry) + " | " + describe(b.Entry); got != "g/1 offer:h[5] | g/2" {
		t.Fatalf("written %q", got)
	}
}

// TestWriterFragmentAfterReplace: a fragment put after its queue was replaced goes to neither
// queue. It is discarded for want of its queue, and the receipt says so.
func TestWriterFragmentAfterReplace(t *testing.T) {
	const g = GroupID("g")
	r := newWriterRig(t, wideRoom, WriterConfig{})
	sq := &splitQueue{Queue: NewQueue(4, nil)}
	e, _ := r.end(1, sq)
	next := NewQueue(4, nil)
	sq.between = func() { r.w.attach(e, next) }
	a := r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{answer(1, g, 1), answer(2, g, 2)}})
	next.Lock()
	n := next.Len(LaneNormal) + next.Len(LaneUrgent)
	next.Unlock()
	if a.Items[1].Fate != Discarded || a.Items[1].Cause != CauseMissingQueue || n != 0 {
		t.Fatalf("the second fragment after the replacement: %s; the new queue holds %d", receipts(a), n)
	}
}

// TestWriterWakeAcrossGenerations: a dispatcher of a replaced queue that takes a wake passes it on
// to the dispatcher of the queue now attached, which writes what came. The interleaving: the old
// dispatcher stops after its idle check, the queue is replaced, the new dispatcher takes the
// attachment's wake and stops after its own idle check; the old one waits first, then the new
// one, and an answer is enqueued. The old dispatcher takes its wake (a channel's waiters are
// served in order).
func TestWriterWakeAcrossGenerations(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const g = GroupID("g")
		r := newWriterRig(t, wideRoom, WriterConfig{})
		e := End{kind: ExchangeLink, number: 1, generation: 1}
		q0, q1 := QueueRef{End: e, generation: 1}, QueueRef{End: e, generation: 2}
		gates := map[QueueRef]chan struct{}{q0: make(chan struct{}), q1: make(chan struct{})}
		var mu sync.Mutex
		idles := map[QueueRef]int{}
		r.w.hooks.idle = func(q QueueRef) { // q0 stops at each idle check, q1 at its second
			mu.Lock()
			idles[q]++
			k := idles[q]
			mu.Unlock()
			if q == q0 || k == 2 {
				<-gates[q]
			}
		}
		if got := r.w.attach(e, NewQueue(4, nil)); got != q0 {
			t.Fatalf("the first queue's ref %+v", got)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		old := make(chan error, 1)
		go func() {
			_, err := r.w.Dispatch(ctx, q0)
			old <- err
		}()
		synctest.Wait() // the old dispatcher stops after its idle check
		if got := r.w.attach(e, NewQueue(4, nil)); got != q1 {
			t.Fatalf("the new queue's ref %+v", got)
		}
		got := make(chan Batch, 1)
		go func() {
			for {
				b, err := r.w.Dispatch(ctx, q1)
				if err != nil {
					return
				}
				got <- b
			}
		}()
		synctest.Wait() // the new dispatcher took the wake, and stops after its second idle check
		close(gates[q0])
		synctest.Wait() // the old dispatcher waits
		close(gates[q1])
		synctest.Wait() // the new dispatcher waits, behind the old one
		r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{answer(1, g, 1)}})
		synctest.Wait()
		if err := <-old; !errors.Is(err, ErrStaleQueue) {
			t.Fatalf("the old dispatcher: %v", err)
		}
		select {
		case b := <-got:
			if describe(b.Entry) != "g/1:answer" {
				t.Fatalf("written %q", describe(b.Entry))
			}
		default:
			t.Fatal("the new dispatcher sleeps with an answer queued")
		}
	})
}

// TestWriterRetiresQueue: what a replaced or detached queue still holds is recovered as a refused
// item is. Our JOIN and a GRAFT are owed again, in order, ahead of a PRUNE owed already, and the
// JOIN no longer counts as joined. A push is unpushed and owed as an offer, a live answer is owed,
// and an ask is dropped and reported. The next queue writes them.
func TestWriterRetiresQueue(t *testing.T) {
	const g = GroupID("g")
	for _, detach := range []bool{false, true} {
		r := newWriterRig(t, wideRoom, WriterConfig{})
		e, q0 := r.end(1, NewQueue(5, nil))
		r.w.Enqueue(e, Entry{ID: 1, Lane: LaneUrgent, Items: []EntryItem{{ID: 1, Msg: Join{ObjectType: 1}}}})
		r.w.Enqueue(e, Entry{ID: 2, Items: []EntryItem{{ID: 2, Msg: Graft{}}}})
		r.w.Enqueue(e, Entry{ID: 3, Items: []EntryItem{pushOf(3, g, 1)}})
		r.w.Enqueue(e, Entry{ID: 4, Items: []EntryItem{answer(4, g, 2)}})
		r.w.Enqueue(e, Entry{ID: 5, Items: []EntryItem{askOf(5, g, 3)}})
		if a := r.w.Enqueue(e, Entry{ID: 6, Items: []EntryItem{{ID: 6, Msg: Prune{}}}}); a.Items[0].Recovery != RecoverOwedRelation {
			t.Fatalf("the PRUNE at a full queue: %s", receipts(a))
		}
		if !r.w.Joined(e, 1) {
			t.Fatal("our JOIN, admitted, does not count as joined")
		}
		if detach {
			r.w.detach(q0)
		}
		q1 := r.w.attach(e, NewQueue(8, nil))
		if r.w.Joined(e, 1) {
			t.Fatalf("detach %v: our JOIN counts as joined while it is owed again", detach)
		}
		var rep *Report
		for k := range r.reports {
			if r.reports[k].Kind == ReportRetired {
				rep = &r.reports[k]
			}
		}
		if rep == nil || rep.Queue != q0 || len(rep.Entries) != 5 || len(rep.EvictedAsks) != 1 || rep.EvictedAsks[0].Item != 5 {
			t.Fatalf("detach %v: the retirement's report %+v", detach, rep)
		}
		var order []string
		for {
			b, ok := r.poll(q1)
			if !ok {
				break
			}
			order = append(order, describe(b.Entry))
		}
		if got := strings.Join(order, " | "); got != "join offer:g[1] | graft | prune | g/2:answer" {
			t.Fatalf("detach %v: the next queue wrote %q", detach, got)
		}
	}
}
