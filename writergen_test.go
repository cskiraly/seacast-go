package seacast

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
)

// The writer's queue generations: a queue that splits its own fragments, a queue replaced or
// detached while its work is under way, and the dispatchers of two generations of one end.

// splitQueue splits a logical entry itself, size items per fragment (one when size is 0), as an
// adapter that keeps the entry's tail while it puts the head: each fragment is a subslice of the
// entry's items. between runs after the first fragment's put.
type splitQueue struct {
	Queue
	size    int
	between func()
}

func (q *splitQueue) PushParts(e Entry, put func(Entry) Admitted) Admitted {
	var out Admitted
	size := max(q.size, 1)
	for k := 0; k < len(e.Items); k += size {
		a := put(Entry{ID: e.ID, Lane: e.Lane, Items: e.Items[k:min(k+size, len(e.Items))]})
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

// TestWriterFilterLeavesFragment: a pop that drops an item of a fragment leaves the adapter's
// logical entry as it was: the fragment's items are the entry's, and the adapter still reads them.
func TestWriterFilterLeavesFragment(t *testing.T) {
	const g = GroupID("g")
	r := newWriterRig(t, wideRoom, WriterConfig{Cancel: true})
	sq := &splitQueue{Queue: NewQueue(4, nil), size: 2}
	e, q := r.end(1, sq)
	r.w.notePeerHas(e, g, bitsOf(1)) // the peer holds g/1: the pop drops the push
	items := []EntryItem{pushOf(1, g, 1), askOf(2, g, 3), answer(3, g, 4)}
	want := describe(Entry{Items: slices.Clone(items)})
	var first Batch
	sq.between = func() { first, _ = r.poll(q) }
	r.w.Enqueue(e, Entry{ID: 1, Items: items})
	if got := describe(Entry{Items: items}); got != want || describe(first.Entry) != "ask:g/3" {
		t.Fatalf("the adapter's entry after the pop: %q, want %q; the pop wrote %q", got, want, describe(first.Entry))
	}
}

// TestWriterFragmentAfterReplace: a fragment put after its queue was replaced goes to neither
// queue. It is discarded for want of its queue, and each of its items is recovered as a refused
// one is: the live answer is owed, and the next queue writes it after the first fragment's answer,
// which the replaced queue's retirement recovered.
func TestWriterFragmentAfterReplace(t *testing.T) {
	const g = GroupID("g")
	r := newWriterRig(t, wideRoom, WriterConfig{})
	sq := &splitQueue{Queue: NewQueue(4, nil)}
	e, _ := r.end(1, sq)
	next := NewQueue(4, nil)
	var q1 QueueRef
	sq.between = func() { q1 = r.w.attach(e, next) }
	a := r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{answer(1, g, 1), answer(2, g, 2)}})
	next.Lock()
	n := next.Len(LaneNormal) + next.Len(LaneUrgent)
	next.Unlock()
	if a.Items[1].Fate != Discarded || a.Items[1].Cause != CauseMissingQueue || a.Items[1].Recovery != RecoverOwedAnswer || n != 0 {
		t.Fatalf("the second fragment after the replacement: %s; the new queue holds %d", receipts(a), n)
	}
	var order []string
	for {
		b, ok := r.poll(q1)
		if !ok {
			break
		}
		order = append(order, describe(b.Entry))
	}
	// the first answer, retired from the replaced queue, and the second, owed
	if got := strings.Join(order, " | "); got != "g/1:answer | g/2:answer" {
		t.Fatalf("the next queue wrote %q", got)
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

// TestWriterFragmentAfterReplaceWakes: the next queue's dispatcher took the attachment's wake and
// sleeps. A fragment put after the replacement is recovered as owed, and the recovery wakes the
// dispatcher, which would otherwise sleep with the answer owed.
func TestWriterFragmentAfterReplaceWakes(t *testing.T) {
	const g = GroupID("g")
	r := newWriterRig(t, wideRoom, WriterConfig{})
	sq := &splitQueue{Queue: NewQueue(4, nil)}
	e, _ := r.end(1, sq)
	we := r.w.ends[e]
	sq.between = func() {
		r.w.attach(e, NewQueue(4, nil))
		for drained := false; !drained; { // the next dispatcher takes each wake pending, and sleeps
			select {
			case <-we.wake:
			default:
				drained = true
			}
		}
	}
	a := r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{answer(1, g, 1), answer(2, g, 2)}})
	if a.Items[1].Recovery != RecoverOwedAnswer {
		t.Fatalf("the second fragment after the replacement: %s", receipts(a))
	}
	select {
	case <-we.wake:
	default:
		t.Fatal("the second fragment's answer is owed, and no wake is pending")
	}
}

// TestWriterCancelClaimed: a peer that claims the whole group (Config.CancelClaimed) holds every
// index for the cancel, so the answers queued to it are dropped and an ask of another group is
// written.
func TestWriterCancelClaimed(t *testing.T) {
	const g = GroupID("g")
	r := newWriterRig(t, wideRoom, WriterConfig{Cancel: true})
	e, q := r.end(1, NewQueue(4, nil))
	r.w.notePeerClaims(e, g, 8)
	r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{answer(1, g, 4), answer(2, g, 7), askOf(3, "h", 3)}})
	b, _ := r.poll(q)
	if got := describe(b.Entry); got != "ask:h/3" {
		t.Fatalf("written %q, want the ask alone", got)
	}
}
