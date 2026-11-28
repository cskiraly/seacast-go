package seacast

import (
	"strings"
	"testing"
	"time"
)

// The node's asks and pushes between their admission and their report: an ask is outstanding while
// it is queued or promised (seacast-lite.md §6.1's outstanding), its promise opens at its write only
// while the chunk is still missing, and a push that leaves the queue unwritten is no longer recorded
// as pushed (seacast.md §5.2's unpush), unless a later push of the chunk is queued.

func askRigCfg() Config {
	return Config{AskOnOffer: true, Retry: true, Window: 200 * time.Millisecond, RetrySlack: 50 * time.Millisecond,
		Promise: time.Second}
}

// queued describes the entries queued to p, without popping them.
func (r *nodeRig) queued(p string) string {
	q := r.n.w.ends[r.n.ends[p]].q
	q.Lock()
	defer q.Unlock()
	var parts []string
	for _, l := range [...]Lane{LaneUrgent, LaneNormal} {
		for k := range q.Len(l) {
			parts = append(parts, describe(q.At(l, k)))
		}
	}
	return strings.Join(parts, " | ")
}

// retryAfterWindow runs the retry's timer for chunk i of g once the window and its slack have passed.
func (r *nodeRig) retryAfterWindow(g GroupID, i uint32) {
	r.now = r.now.Add(r.n.cfg.Window + r.n.cfg.RetrySlack + time.Millisecond)
	r.n.now = r.now
	r.n.retry(g, i)
}

func (r *nodeRig) promiseTimers() int {
	n := 0
	for _, k := range r.timers {
		if k == TimerPromise {
			n++
		}
	}
	return n
}

// TestNodeLateWriteReport: the chunk arrives between the ask's write and the node's taking of its
// report. The report opens no promise: nothing is owed by the peer any more.
func TestNodeLateWriteReport(t *testing.T) {
	g := rigGroup(1)
	r := newNodeRig(t, askRigCfg(), func() Queue { return NewQueue(8, nil) }, "B")
	r.n.Known(r.now, g)
	r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
	b, ok := r.pop("B")
	if !ok || describe(b.Entry) != "ask:"+string(g)+"/0" {
		t.Fatalf("the ask's pop %q %v", describe(b.Entry), ok)
	}
	b, _ = r.n.w.Finalize(r.refs["B"], b)
	r.n.w.Done(r.refs["B"], b, WriteOK, r.now) // the report waits
	r.n.Frame(r.now, r.n.ends["B"], Frame{rigChunk(g, 0)})
	r.written()
	if r.n.promises.Promised("B", g, 0) || r.promiseTimers() != 0 {
		t.Fatalf("a promise opened for a chunk held: promised %v, timers %d",
			r.n.promises.Promised("B", g, 0), r.promiseTimers())
	}
}

// TestNodeTiedAskOpensNoPromise: the peer's copy arrives while its gate is closed and waits in a
// tie. An ask of the chunk written before, whose report the node takes after, opens no promise: the
// peer answered, and its copy waits for the gate. An ask still queued leaves the queue unwritten
// (filter_entry's tied_to_root).
func TestNodeTiedAskOpensNoPromise(t *testing.T) {
	g := rigGroup(1)
	setup := func(t *testing.T) *nodeRig {
		r := newNodeRig(t, askRigCfg(), func() Queue { return NewQueue(8, nil) }, "B")
		r.n.Known(r.now, g)
		r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
		return r
	}
	tie := func(r *nodeRig) {
		r.gateShut = true
		r.n.Frame(r.now, r.n.ends["B"], Frame{rigChunk(g, 0)})
		if !r.n.ties.Tied("B", g, 0) {
			r.t.Fatal("B's copy, deferred, is not tied")
		}
		r.written()
	}
	t.Run("written", func(t *testing.T) {
		r := setup(t)
		b, ok := r.pop("B")
		if !ok || describe(b.Entry) != "ask:"+string(g)+"/0" {
			t.Fatalf("the ask's pop %q %v", describe(b.Entry), ok)
		}
		b, _ = r.n.w.Finalize(r.refs["B"], b)
		r.n.w.Done(r.refs["B"], b, WriteOK, r.now) // the report waits
		tie(r)
		if r.n.promises.Promised("B", g, 0) || r.promiseTimers() != 0 {
			t.Fatalf("a promise opened for a copy that waits in a tie: promised %v, timers %d",
				r.n.promises.Promised("B", g, 0), r.promiseTimers())
		}
	})
	t.Run("queued", func(t *testing.T) {
		r := setup(t)
		tie(r)
		if q := r.queued("B"); strings.Contains(q, "ask:") || r.n.outstanding("B", g, 0) {
			t.Fatalf("after the tie: queued to B %q, outstanding %v", q, r.n.outstanding("B", g, 0))
		}
	})
}

// TestNodeQueuedAskOutstanding: past the window and its slack, the retry finds the first ask still
// queued, outstanding, and asks nobody: the peer is the chunk's only announcer.
func TestNodeQueuedAskOutstanding(t *testing.T) {
	g := rigGroup(1)
	r := newNodeRig(t, askRigCfg(), func() Queue { return NewQueue(8, nil) }, "B")
	r.n.Known(r.now, g)
	r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
	r.retryAfterWindow(g, 0)
	if got := r.queued("B"); got != "ask:"+string(g)+"/0" {
		t.Fatalf("queued to B: %q, want the one ask", got)
	}
}

// TestNodeAskReissuedBeforeReport: an ask the queue evicts is no longer outstanding at once, before
// the node takes the eviction report. The retry reissues it, and the report, taken later, leaves the
// new ask alone: its write opens its promise.
func TestNodeAskReissuedBeforeReport(t *testing.T) {
	g := rigGroup(1)
	q := newEvictQueue(1)
	r := newNodeRig(t, askRigCfg(), func() Queue { return q }, "B")
	r.n.Known(r.now, g)
	r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
	r.n.send("B", Have{Group: g}, 0) // an urgent holding: the queue evicts the ask
	if r.reports[len(r.reports)-1].r.Kind != ReportEvicted {
		t.Fatalf("reports %+v, want an eviction", r.reports)
	}
	if _, ok := r.pop("B"); !ok { // the holding goes, and a place frees
		t.Fatal("the holding's pop")
	}
	r.retryAfterWindow(g, 0) // the eviction report still waits
	if got := r.queued("B"); got != "ask:"+string(g)+"/0" {
		t.Fatalf("queued to B: %q, want the ask again", got)
	}
	r.written()
	b, ok := r.pop("B")
	if !ok {
		t.Fatal("the new ask's pop")
	}
	r.done("B", b)
	if !r.n.promises.Promised("B", g, 0) {
		t.Fatal("the new ask's write opened no promise")
	}
}

// TestNodePushNotQueued: a push the queue refuses, or evicts later, is no longer the node's push to
// the peer; a later push of the chunk, admitted before the node takes the eviction report, is.
func TestNodePushNotQueued(t *testing.T) {
	g := rigGroup(1)
	pushed := func(r *nodeRig) bool {
		e := r.n.pushed.Of("p", g)
		return e != nil && e.Bits.Has(1)
	}
	t.Run("refused", func(t *testing.T) {
		q := NewQueue(1, nil)
		q.Push(Entry{ID: 100, Lane: LaneNormal, Items: []EntryItem{filler(100)}})
		r := newNodeRig(t, Config{}, func() Queue { return q }, "p")
		r.n.Known(r.now, g)
		r.n.push("p", rigChunk(g, 1))
		if pushed(r) {
			t.Fatal("a refused push recorded as pushed")
		}
	})
	t.Run("evicted", func(t *testing.T) {
		r := newNodeRig(t, Config{}, func() Queue { return newEvictQueue(1) }, "p")
		r.n.Known(r.now, g)
		r.n.push("p", rigChunk(g, 1))
		r.n.send("p", Have{Group: g}, 0) // evicts the push
		r.written()
		if pushed(r) {
			t.Fatal("an evicted push recorded as pushed after its report")
		}
	})
	t.Run("pushed again", func(t *testing.T) {
		r := newNodeRig(t, Config{}, func() Queue { return newEvictQueue(1) }, "p")
		r.n.Known(r.now, g)
		r.n.push("p", rigChunk(g, 1))
		r.n.send("p", Have{Group: g}, 0) // evicts the push; its report waits
		if _, ok := r.pop("p"); !ok {
			t.Fatal("the holding's pop")
		}
		r.n.push("p", rigChunk(g, 1))
		r.written()
		if !pushed(r) {
			t.Fatal("the push admitted after the eviction is not recorded as pushed")
		}
	})
}

// TestNodeLastResortFullQueue: the last resort's ask that a full queue refuses is not counted as
// made.
func TestNodeLastResortFullQueue(t *testing.T) {
	g := rigGroup(1)
	q := NewQueue(1, nil)
	q.Push(Entry{ID: 100, Lane: LaneNormal, Items: []EntryItem{filler(100)}})
	r := newNodeRig(t, askRigCfg(), func() Queue { return q }, "B")
	r.n.Known(r.now, g)
	env := nodeRetryEnv[string]{n: r.n}
	if env.Enqueue("B", g, 0) {
		t.Fatal("an ask the full queue refused counted as queued")
	}
}

// TestNodeQueuedAskDroppedUnwritten: an ask that leaves without a write and without an eviction
// leaves the node's record of it too: a settled probe taken out at the write, the asks of a group
// whose promises close, and those of a group that completes, which leave the queue as well. None is
// outstanding after.
func TestNodeQueuedAskDroppedUnwritten(t *testing.T) {
	g := rigGroup(1)
	t.Run("settled probe", func(t *testing.T) {
		r := newNodeRig(t, askRigCfg(), func() Queue { return NewQueue(8, nil) }, "B")
		r.n.Known(r.now, g)
		a := indexAsk(r.n.item(), g, 0)
		a.Ask.Flags.Probe = true
		r.n.respond("B", []AskItem{a}, nil)
		if !r.n.outstanding("B", g, 0) {
			t.Fatal("the probe, queued, is not outstanding")
		}
		r.n.w.settleProbe(r.n.ends["B"], g, 0)
		b, ok := r.pop("B")
		if !ok {
			t.Fatal("the probe's pop")
		}
		if _, mode := r.n.w.Finalize(r.refs["B"], b); mode != SkipWrite {
			t.Fatalf("the settled probe's write: mode %v", mode)
		}
		r.written()
		if r.n.outstanding("B", g, 0) {
			t.Fatal("a settled probe taken out at the write is still outstanding")
		}
	})
	t.Run("group closed", func(t *testing.T) {
		r := newNodeRig(t, askRigCfg(), func() Queue { return NewQueue(8, nil) }, "B")
		r.n.Known(r.now, g)
		r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
		if !r.n.outstanding("B", g, 0) {
			t.Fatal("the ask, queued, is not outstanding")
		}
		nodeEnv[string]{r.n}.ClosePromises(g)
		if r.n.outstanding("B", g, 0) {
			t.Fatal("an ask of a group whose promises closed is still outstanding")
		}
	})
	t.Run("group complete", func(t *testing.T) {
		r := newNodeRig(t, askRigCfg(), func() Queue { return NewQueue(8, nil) }, "B", "C")
		r.count, r.threshold = 2, 1
		r.n.Known(r.now, g)
		r.frame("B", Have{Group: g, Bits: bitsOf(1), Offer: true})
		if q := r.queued("B"); !strings.Contains(q, "ask:") {
			t.Fatalf("queued to B: %q, want the ask of index 1", q)
		}
		r.frame("C", rigChunk(g, 0)) // g completes at its threshold
		if q := r.queued("B"); strings.Contains(q, "ask:") || r.n.outstanding("B", g, 1) {
			t.Fatalf("after g completed: queued to B %q, outstanding %v", q, r.n.outstanding("B", g, 1))
		}
	})
}

// TestNodeOfferAfterCompletion: g completes at its threshold, and then B offers an index the node
// lacks and asked no one for. Stop-pull holds it back: no ask is queued, and none is outstanding
// (seacast-lite.md §4.4's gated, [c6]).
func TestNodeOfferAfterCompletion(t *testing.T) {
	g := rigGroup(1)
	r := newNodeRig(t, askRigCfg(), func() Queue { return NewQueue(8, nil) }, "B", "C")
	r.count, r.threshold = 2, 1
	r.n.Known(r.now, g)
	r.frame("C", rigChunk(g, 0)) // g completes at its threshold
	r.frame("B", Have{Group: g, Bits: bitsOf(1), Offer: true})
	if q := r.queued("B"); strings.Contains(q, "ask:") || r.n.outstanding("B", g, 1) {
		t.Fatalf("an offer after g completed: queued to B %q, outstanding %v", q, r.n.outstanding("B", g, 1))
	}
}
