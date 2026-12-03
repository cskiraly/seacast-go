package seacast

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// The trace (Config.Trace): each ask with its reason, each chunk a frame carries with whether it
// was held, and nothing the node sends changes with it.

// traceRun runs one scenario on a node with the IHAVE limits at 2 asks, the ask cap at K = 4 of 8,
// and peers B and C, with the trace when traced. It returns the trace's events, one string each,
// and everything the node queued to B and C, in order.
func traceRun(t *testing.T, traced bool) (events, sent []string) {
	g := rigGroup(1)
	cfg := askRigCfg()
	cfg.IHaveLimits, cfg.MaxIHaveMessages, cfg.MaxIHaveLength = true, 10, 2
	if traced {
		cfg.Trace = func(e TraceEvent[string]) {
			at := e.At.Sub(time.Unix(100, 0)).Milliseconds()
			switch e.Kind {
			case TraceAsk:
				events = append(events, fmt.Sprintf("%d ask %v %d %v", at, e.Peer, e.Index, e.Why))
			case TraceArrival:
				events = append(events, fmt.Sprintf("%d arrival %v %d held %v expired %v", at, e.Peer, e.Index,
					e.Held, e.Expired))
			}
		}
	}
	r, _ := capRig(t, 0, cfg, "B", "C")
	r.n.Known(r.now, g)
	t0 := r.now
	out := func() {
		for _, p := range []string{"B", "C"} {
			for _, s := range r.drain(p, map[GroupID]string{g: "g"}) {
				sent = append(sent, p+" "+s)
			}
		}
	}
	r.frame("B", Have{Group: g, Bits: allBits(8), Offer: true}) // asks 0, 1; the limits hold 2 to 7
	r.frame("C", Have{Group: g, Bits: bitsOf(0), Offer: true})  // 0 is in flight
	out()
	r.n.Heartbeat(t0.Add(10*time.Millisecond), BeatLimits) // 2, 3 asked; the cap holds 4 to 7
	out()
	r.now = t0.Add(20 * time.Millisecond)
	r.frame("B", rigChunk(g, 2))
	r.frame("C", rigChunk(g, 2))
	out()
	r.now = t0.Add(r.n.cfg.Window + r.n.cfg.RetrySlack + time.Millisecond)
	r.n.now = r.now
	r.n.retry(g, 0) // B was asked for 0 and is outstanding: C is asked
	out()
	r.n.Heartbeat(r.now, BeatLimits) // the windows of 1 and 3 closed: the refill asks 4 and 5
	out()
	return events, sent
}

// TestTraceReasons: the trace names each ask's reason, and each arrival with whether the chunk
// was held.
func TestTraceReasons(t *testing.T) {
	events, _ := traceRun(t, true)
	want := []string{
		"0 ask B 0 offer", "0 ask B 1 offer",
		"10 ask B 2 heldback", "10 ask B 3 heldback",
		"20 arrival B 2 held false expired false", "20 arrival C 2 held true expired false",
		"251 ask C 0 retry",
		"251 ask B 4 refill", "251 ask B 5 refill",
	}
	if !slices.Equal(events, want) {
		t.Errorf("trace\n  %s\nwant\n  %s", strings.Join(events, "\n  "), strings.Join(want, "\n  "))
	}
}

// TestTraceChangesNothing: what the node queues to its peers is the same with the trace as without.
func TestTraceChangesNothing(t *testing.T) {
	_, without := traceRun(t, false)
	_, with := traceRun(t, true)
	if len(without) == 0 || !slices.Equal(with, without) {
		t.Errorf("sent with the trace\n  %s\nwithout\n  %s", strings.Join(with, "\n  "), strings.Join(without, "\n  "))
	}
}

// traceWhys is a Trace that records each ask's peer, index and reason, and each arrival's peer,
// index and whether its group had expired, in got.
func traceWhys(got *[]string) func(TraceEvent[string]) {
	return func(e TraceEvent[string]) {
		if e.Kind == TraceAsk {
			*got = append(*got, fmt.Sprintf("ask %v %d %v", e.Peer, e.Index, e.Why))
		} else {
			*got = append(*got, fmt.Sprintf("arrival %v %d expired %v", e.Peer, e.Index, e.Expired))
		}
	}
}

// TestTraceOtherReasons: the gate's opening, the last resort and a claim's probe give their asks
// their own reasons, and a chunk of an expired group arrives as expired.
func TestTraceOtherReasons(t *testing.T) {
	g := rigGroup(1)
	check := func(t *testing.T, got []string, want string) {
		t.Helper()
		if !slices.Contains(got, want) {
			t.Errorf("trace\n  %s\nwant %q in it", strings.Join(got, "\n  "), want)
		}
	}
	t.Run("gate", func(t *testing.T) { // as TestNodeGateRetriesTiedGroup
		var got []string
		cfg := askRigCfg()
		cfg.PendingPerPeer, cfg.Trace = 1, traceWhys(&got)
		r := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "p")
		r.gateShut = true
		r.n.Known(r.now, g)
		c0, c1 := rigChunk(g, 0), rigChunk(g, 1)
		r.n.Admit(r.now, r.n.ends["p"], c0, r.ChunkID(c0))
		r.n.Admit(r.now, r.n.ends["p"], c1, r.ChunkID(c1))
		r.gateShut = false
		work := r.n.GroupKnown(r.now, g)
		for _, k := range work.Copies {
			if r.n.PreDeliver(r.now, k.Attempt, k.Chunk) {
				r.n.Delivered(r.now, k.Attempt, k.Chunk)
			}
		}
		r.n.FinishGate(r.now, work.Token)
		check(t, got, "ask p 1 gate")
	})
	t.Run("last resort", func(t *testing.T) { // as TestNodeLastResortCounted
		var got []string
		cfg := askRigCfg()
		cfg.LastResort, cfg.ParkTTL, cfg.Trace = true, 30*time.Second, traceWhys(&got)
		r := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "B")
		r.n.Known(r.now, g)
		r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
		r.drain("B", nil)
		r.advance(r.n.cfg.Promise + time.Millisecond)
		r.advance(r.n.cfg.Promise)
		check(t, got, "ask B 0 lastresort")
	})
	t.Run("probe", func(t *testing.T) { // as TestNodeProbeAsked
		var got []string
		pr := newProbeRig(t, Config{Trace: traceWhys(&got)}, 2*time.Second)
		pr.claim("a")
		check(t, got, "ask a 7 probe")
	})
	t.Run("expired", func(t *testing.T) {
		var got []string
		r := newNodeRig(t, Config{Trace: traceWhys(&got)}, func() Queue { return NewQueue(8, nil) }, "p")
		r.n.Known(r.now, g)
		r.frame("p", rigChunk(g, 0))
		r.n.Expire(r.now, g)
		r.frame("p", rigChunk(g, 1))
		check(t, got, "arrival p 0 expired false")
		check(t, got, "arrival p 1 expired true")
	})
}

// TestAskWhyNames: every reason has its own name.
func TestAskWhyNames(t *testing.T) {
	seen := map[string]bool{}
	for w := AskWhyOffer; w <= AskWhyProbe; w++ {
		s := w.String()
		if s == "unknown" || seen[s] {
			t.Errorf("AskWhy %d is %q", w, s)
		}
		seen[s] = true
	}
	if AskWhy(0).String() != "unknown" || (AskWhyProbe+1).String() != "unknown" {
		t.Error("a reason out of range has a name")
	}
}

// TestTraceAllocatesNothing: the node allocates nothing to tell its trace of an ask or an arrival.
func TestTraceAllocatesNothing(t *testing.T) {
	g := rigGroup(1)
	cfg := askRigCfg()
	n := 0
	cfg.Trace = func(TraceEvent[string]) { n++ }
	r, _ := capRig(t, -1, cfg, "B")
	c := rigChunk(g, 0)
	allocs := testing.AllocsPerRun(100, func() {
		r.n.traceAsk("B", g, 0, AskWhyOffer)
		r.n.traceArrival("B", c)
	})
	if allocs != 0 || n == 0 {
		t.Errorf("%v allocations a run, %d events", allocs, n)
	}
}

// TestTraceWrongType: a Trace of another peer type is refused when the node is made.
func TestTraceWrongType(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("no panic")
		}
	}()
	cfg := askRigCfg()
	cfg.Trace = func(TraceEvent[int]) {}
	newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "B")
}
