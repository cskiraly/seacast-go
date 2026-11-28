package seacast

import (
	"testing"
	"time"
)

// countRules counts the rules the node applies, and the writer's counts.
func countRules(r *nodeRig) map[nodeRule]int {
	rules := map[nodeRule]int{}
	r.n.hooks.rule = func(nr nodeRule) { rules[nr]++ }
	r.n.w.cfg.Counted = func(c Counter) { rules[c]++ }
	return rules
}

// TestNodePromiseCounted: an ask's write opens its promise, counted once; at its due the broken
// promise is counted, and the park; a second promise of the peer broken while it is parked counts
// no second park.
func TestNodePromiseCounted(t *testing.T) {
	g := rigGroup(1)
	cfg := askRigCfg()
	cfg.ParkTTL = 30 * time.Second
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "B")
	r.n.Known(r.now, g)
	rules := countRules(r)
	r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
	r.drain("B", nil)
	if rules[nrPromiseOpened] != 1 || rules[nrPromiseBroken] != 0 {
		t.Fatalf("at the write: opened %d, broken %d; want 1 and 0", rules[nrPromiseOpened], rules[nrPromiseBroken])
	}
	r.advance(r.n.cfg.Promise + time.Millisecond)
	if rules[nrPromiseBroken] != 1 || rules[nrParked] != 1 || !r.n.promises.Parked("B", g, r.now) {
		t.Fatalf("at the due: broken %d, parks %d, parked %v; want 1, 1, true", rules[nrPromiseBroken], rules[nrParked],
			r.n.promises.Parked("B", g, r.now))
	}
	at := r.now
	r.n.promises.Open(g, 1, "B", at)
	r.n.due(g, 1, "B", at, at.Add(r.n.cfg.Promise))
	if rules[nrPromiseBroken] != 2 || rules[nrParked] != 1 {
		t.Errorf("a second break while parked: broken %d, parks %d; want 2 and 1", rules[nrPromiseBroken], rules[nrParked])
	}
}

// TestNodePromisesClosedWithConnCounted: two promises open to B close with its link, each counted.
func TestNodePromisesClosedWithConnCounted(t *testing.T) {
	g := rigGroup(1)
	r := newNodeRig(t, askRigCfg(), func() Queue { return NewQueue(8, nil) }, "B")
	r.n.Known(r.now, g)
	rules := countRules(r)
	r.frame("B", Have{Group: g, Bits: bitsOf(0, 1), Offer: true})
	r.drain("B", nil)
	if rules[nrPromiseOpened] != 2 {
		t.Fatalf("promises opened %d, want 2", rules[nrPromiseOpened])
	}
	r.n.LinkDown(r.now, Link{end: r.n.ends["B"]})
	if rules[nrPromiseClosedWithConn] != 2 {
		t.Errorf("promises closed with the connection %d, want 2", rules[nrPromiseClosedWithConn])
	}
}

// TestNodeLastResortCounted: B, the one announcer, breaks its promise and is parked; the retry then
// arms the last resort, counted, whose timer asks B, parked, once, counted as an ask and as one a
// parked peer was asked. With an ask of the chunk to B queued at the timer instead, it waits again,
// counted, and asks nothing.
func TestNodeLastResortCounted(t *testing.T) {
	g := rigGroup(1)
	scene := func(t *testing.T, queuedAtTimer bool) map[nodeRule]int {
		cfg := askRigCfg()
		cfg.LastResort, cfg.ParkTTL = true, 30*time.Second
		r := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "B")
		r.n.Known(r.now, g)
		rules := countRules(r)
		r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
		r.drain("B", nil)
		r.advance(r.n.cfg.Promise + time.Millisecond)
		if rules[nrParked] != 1 || rules[nrLastResortArmed] != 1 {
			t.Fatalf("after the due: parks %d, last resorts armed %d; want 1 and 1", rules[nrParked], rules[nrLastResortArmed])
		}
		if queuedAtTimer && !r.n.want("B", g, 0) {
			t.Fatal("the queued ask was refused")
		}
		r.advance(r.n.cfg.Promise)
		return rules
	}
	t.Run("asked", func(t *testing.T) {
		rules := scene(t, false)
		if rules[nrLastResortAsk] != 1 || rules[nrParkedAsked] != 1 || rules[nrLastResortDeferred] != 0 {
			t.Errorf("last-resort asks %d, to a parked peer %d, waits %d; want 1, 1, 0", rules[nrLastResortAsk],
				rules[nrParkedAsked], rules[nrLastResortDeferred])
		}
	})
	t.Run("deferred", func(t *testing.T) {
		rules := scene(t, true)
		if rules[nrLastResortDeferred] == 0 || rules[nrLastResortAsk] != 0 {
			t.Errorf("waits %d, last-resort asks %d; want at least 1 and 0", rules[nrLastResortDeferred], rules[nrLastResortAsk])
		}
	})
}

// TestNodeRetryCounted: a retry's ask is counted, and an ask to a peer outside the chunk's ordered
// list is counted beyond it.
func TestNodeRetryCounted(t *testing.T) {
	g := rigGroup(1)
	r := newNodeRig(t, askRigCfg(), func() Queue { return NewQueue(8, nil) }, "B", "C")
	r.n.Known(r.now, g)
	rules := countRules(r)
	r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
	r.frame("C", Have{Group: g, Bits: bitsOf(0), Offer: true})
	r.drain("B", nil)
	r.retryAfterWindow(g, 0)
	if rules[nrOfferRetry] != 1 || rules[nrBeyondList] != 0 {
		t.Errorf("retry asks %d, beyond the list %d; want 1 and 0", rules[nrOfferRetry], rules[nrBeyondList])
	}
	(nodeRetryEnv[string]{n: r.n}).countBeyond("D", g, 0)
	if rules[nrBeyondList] != 1 {
		t.Errorf("an ask to a peer off the list: beyond the list %d, want 1", rules[nrBeyondList])
	}
}

// TestWriterCounted: a push a full queue refuses is unpushed and owed as an offer, an answer it
// refuses is owed, the owed index rides on the next write, counted with it, and an expiry's discards
// are counted.
func TestWriterCounted(t *testing.T) {
	g := rigGroup(1)
	q := NewQueue(2, nil)
	q.Push(Entry{ID: 100, Lane: LaneNormal, Items: []EntryItem{filler(100)}})
	r := newNodeRig(t, Config{}, func() Queue { return q }, "p")
	r.n.Known(r.now, g)
	rules := countRules(r)
	if !r.n.push("p", rigChunk(g, 5)) { // the queue is full after it
		t.Fatal("the push of chunk 5 was refused")
	}
	r.n.send("p", Have{Group: g, Bits: bitsOf(4, 5), Offer: true}, 0)
	if rules[nrOfferOwed] != 1 {
		t.Fatalf("a refused offer of 4 and 5, 5 pushed: owed as offers %d, want 1", rules[nrOfferOwed])
	}
	r.n.push("p", rigChunk(g, 1))
	if rules[nrUnpushed] != 1 || rules[nrOfferOwed] != 2 {
		t.Fatalf("a refused push: unpushed %d, owed as offers %d; want 1 and 2", rules[nrUnpushed], rules[nrOfferOwed])
	}
	r.n.send("p", rigChunk(g, 2), MarkSolicited)
	if rules[nrAnswerOwed] != 1 {
		t.Fatalf("a refused answer: owed %d, want 1", rules[nrAnswerOwed])
	}
	b, ok := r.pop("p")
	if !ok {
		t.Fatal("the filler's pop")
	}
	r.done("p", b)
	if rules[nrOwedSent] != 2 {
		t.Fatalf("owed indices written %d, want 2 (1 and 4; batch %q)", rules[nrOwedSent], describe(b.Entry))
	}
	r.n.Expire(r.now, g) // the push of chunk 5 still queued
	if rules[nrExpiredDiscard] == 0 {
		t.Errorf("the expiry's discards: %d, want at least 1", rules[nrExpiredDiscard])
	}
}

// TestNodeExpiredEvent: an expiry is told to the host once, under its group.
func TestNodeExpiredEvent(t *testing.T) {
	g := rigGroup(1)
	r := newNodeRig(t, Config{}, func() Queue { return NewQueue(8, nil) }, "p")
	r.n.Known(r.now, g)
	r.n.Expire(r.now, g)
	r.n.Expire(r.now, g)
	k := 0
	for _, e := range r.events {
		if e.Kind == EventExpired {
			k++
			if e.Group != g {
				t.Errorf("the expiry's group %v, want %v", e.Group, g)
			}
		}
	}
	if k != 1 {
		t.Errorf("expiry events %d, want 1", k)
	}
}

// TestNodePublishRefusesUnordered: a publication that is not one group's chunks, chunk i at place i,
// is refused, and sends nothing; chunk 0 alone is a publication.
func TestNodePublishRefusesUnordered(t *testing.T) {
	g, h := rigGroup(1), rigGroup(2)
	for _, c := range []struct {
		name   string
		shards []Chunk
		refuse bool
	}{
		{"index 3 alone", []Chunk{rigChunk(g, 3)}, true},
		{"0 and 2", []Chunk{rigChunk(g, 0), rigChunk(g, 2)}, true},
		{"two groups", []Chunk{rigChunk(g, 0), rigChunk(h, 1)}, true},
		{"0 alone", []Chunk{rigChunk(g, 0)}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newNodeRig(t, Config{}, func() Queue { return NewQueue(8, nil) }, "p")
			res := r.n.Publish(r.now, PublishInput{Shards: c.shards})
			if res.Refused != c.refuse {
				t.Fatalf("refused %v, want %v", res.Refused, c.refuse)
			}
			if q := r.queued("p"); c.refuse && q != "" {
				t.Errorf("queued after a refused publication: %q", q)
			}
		})
	}
}
