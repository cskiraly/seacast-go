package seacast

import (
	"testing"
	"time"
)

// The claimant's side of the probe: the rig's node holds indices 0 to 3 of the group, and c probes
// it.

// chunksOf is the chunks among items that are index i of g.
func chunksOf(items []EntryItem, g GroupID, i uint32) int {
	n := 0
	for _, it := range items {
		if c, ok := it.Msg.(Chunk); ok && c.Group == g && c.Index == i {
			n++
		}
	}
	return n
}

// faults is the faults of kind f the host was handed for end.
func (pr *probeRig) faults(end End, f Fault) int {
	n := 0
	for _, e := range pr.events {
		if e.Kind == EventFault && e.Fault == f && e.End == end {
			n++
		}
	}
	return n
}

// decoding is the probe rig with its duty passed: the node decodes the group, holding 0 to 3.
func decoding(t *testing.T, cfg Config) *probeRig {
	t.Helper()
	pr := newProbeRig(t, cfg, 2*time.Second)
	pr.at(2500 * time.Millisecond)
	if s := pr.n.m.Lookup(pr.g); s == nil || s.State != Decoding || pr.decodes() != 1 {
		t.Fatalf("after the duty: %+v, decodes %d; want DECODING and 1", s, pr.decodes())
	}
	return pr
}

// TestNodeClaimantAnswers: c's holding names 0 to 3, as the node's does. c's marked ask of 1 is its
// probe of our claim: answered once, past the writer's held filter, with no fault. c's second marked
// ask of the group, of 2, is a plain ask of a chunk c's holding names (the cap): a fault, not
// answered. A later answer of 1 to c is cancelled at the writer: the exemption was spent.
func TestNodeClaimantAnswers(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	pr.n.w.cfg.Cancel = true // the writer's cancel of a chunk the peer holds ([c8])
	end := pr.n.ends["c"]
	pr.frame("c", Have{Group: pr.g, Bits: holdBits(0, 1, 2, 3)})
	pr.writes("c")
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(1), Probe: true})
	if got := chunksOf(pr.writes("c"), pr.g, 1); got != 1 || pr.faults(end, FaultAskedClaimed) != 0 ||
		pr.rules[nrProbeServed] != 1 {
		t.Fatalf("c's probe of 1: written %d, faults %d, served %d; want 1, 0, 1", got,
			pr.faults(end, FaultAskedClaimed), pr.rules[nrProbeServed])
	}
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(2), Probe: true})
	if got := chunksOf(pr.writes("c"), pr.g, 2); got != 0 || pr.faults(end, FaultAskedClaimed) != 1 ||
		pr.rules[nrProbeServed] != 1 {
		t.Errorf("c's second marked ask, of 2: written %d, faults %d, served %d; want 0, 1, 1", got,
			pr.faults(end, FaultAskedClaimed), pr.rules[nrProbeServed])
	}
	c1, _ := pr.n.chunk(pr.g, 1)
	pr.n.respond("c", nil, []Chunk{c1})
	if got := chunksOf(pr.writes("c"), pr.g, 1); got != 0 {
		t.Errorf("a later answer of 1 to c: written %d, want 0", got)
	}
}

// TestNodeClaimantKeeps: the node decodes the group, holding 0 to 3. c's marked ask of 5 is kept, not
// answered; a second one keeps nothing more. When 5 arrives, c gets it once, past the writer's held
// filter though c's holding names it by then.
func TestNodeClaimantKeeps(t *testing.T) {
	pr := decoding(t, Config{})
	pr.n.w.cfg.Cancel = true // the writer's cancel of a chunk the peer holds ([c8])
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(5), Probe: true})
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(5), Probe: true})
	if got := chunksOf(pr.writes("c"), pr.g, 5); got != 0 || pr.rules[nrProbeKept] != 1 || pr.rules[nrProbeServed] != 0 {
		t.Fatalf("c's probes of 5 while decoding: written %d, kept %d, served %d; want 0, 1, 0", got,
			pr.rules[nrProbeKept], pr.rules[nrProbeServed])
	}
	pr.frame("c", Have{Group: pr.g, Bits: holdBits(5)})
	pr.frame("a", rigChunk(pr.g, 5))
	if got := chunksOf(pr.writes("c"), pr.g, 5); got != 1 || pr.rules[nrProbeServed] != 1 {
		t.Errorf("5 filled: written to c %d, served %d; want 1 and 1", got, pr.rules[nrProbeServed])
	}
	if _, kept := pr.n.keptProbes[pr.g]["c"]; kept {
		t.Errorf("c's probe still kept after its answer")
	}
}

// TestNodeClaimantKeptDecoded: as TestNodeClaimantKeeps, but the decode ends first: the rebuilt 5
// answers c's kept probe, past the writer's held filter though c's holding names 5.
func TestNodeClaimantKeptDecoded(t *testing.T) {
	pr := decoding(t, Config{})
	pr.n.w.cfg.Cancel = true // the writer's cancel of a chunk the peer holds ([c8])
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(5), Probe: true})
	pr.frame("c", Have{Group: pr.g, Bits: holdBits(5)})
	pr.writes("c")
	pr.finish(0, nil)
	if got := chunksOf(pr.writes("c"), pr.g, 5); got != 1 || pr.rules[nrProbeServed] != 1 {
		t.Errorf("5 rebuilt: written to c %d, served %d; want 1 and 1", got, pr.rules[nrProbeServed])
	}
}

// TestNodeClaimantKeptLimit: with SERVE_LIMIT 1, c's kept probe of 5 is not answered once c had an
// answer of the group, and goes.
func TestNodeClaimantKeptLimit(t *testing.T) {
	pr := decoding(t, Config{ServeLimit: 1})
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(5), Probe: true})
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(2)})
	if got := chunksOf(pr.writes("c"), pr.g, 2); got != 1 {
		t.Fatalf("c's plain ask of 2: written %d, want 1", got)
	}
	pr.frame("a", rigChunk(pr.g, 5))
	if got := chunksOf(pr.writes("c"), pr.g, 5); got != 0 || pr.rules[nrProbeServed] != 0 || len(pr.n.keptProbes) != 0 {
		t.Errorf("5 filled, c at its limit: written %d, served %d, kept %v; want 0, 0, none", got,
			pr.rules[nrProbeServed], pr.n.keptProbes)
	}
}

// TestNodeClaimantClose: c's probe of 1 is answered and a's probe of 6 kept. c's link closes: c's
// cap goes and a's kept probe stays. a's link closes: its kept probe goes. a links again and the
// decode ends: no probe of a's is answered.
func TestNodeClaimantClose(t *testing.T) {
	pr := decoding(t, Config{})
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(1), Probe: true})
	pr.frame("a", Want{Group: pr.g, Bits: holdBits(6), Probe: true})
	if !pr.n.probeServed[pr.g]["c"] || len(pr.n.keptProbes[pr.g]) != 1 || pr.n.keptProbes[pr.g]["a"] != 6 {
		t.Fatalf("before the close: served %v, kept %v; want c's and a's 6", pr.n.probeServed, pr.n.keptProbes)
	}
	pr.n.LinkDown(pr.now, Link{end: pr.n.ends["c"]})
	if len(pr.n.probeServed) != 0 || pr.n.keptProbes[pr.g]["a"] != 6 {
		t.Errorf("after c's close: served %v, kept %v; want none, a's 6", pr.n.probeServed, pr.n.keptProbes)
	}
	pr.n.LinkDown(pr.now, Link{end: pr.n.ends["a"]})
	if len(pr.n.keptProbes) != 0 {
		t.Errorf("after a's close: kept %v, want none", pr.n.keptProbes)
	}
	pr.refs["a"] = pr.n.AttachQueue(pr.now, pr.n.LinkUp(pr.now, "a", ConnUnknown, nil).End(), NewQueue(64, nil))
	pr.finish(0, nil)
	if pr.rules[nrProbeServed] != 1 {
		t.Errorf("a linked again, the decode done: served %d, want c's 1", pr.rules[nrProbeServed])
	}
}

// TestNodeClaimantExpiry: c's probe of 1 is answered and a's probe of 6 kept. The group expires: c's
// cap and a's kept probe go.
func TestNodeClaimantExpiry(t *testing.T) {
	pr := decoding(t, Config{})
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(1), Probe: true})
	pr.frame("a", Want{Group: pr.g, Bits: holdBits(6), Probe: true})
	if !pr.n.probeServed[pr.g]["c"] || pr.n.keptProbes[pr.g]["a"] != 6 {
		t.Fatalf("before the expiry: served %v, kept %v; want c's and a's 6", pr.n.probeServed, pr.n.keptProbes)
	}
	pr.n.Expire(pr.now, pr.g)
	if len(pr.n.probeServed) != 0 || len(pr.n.keptProbes) != 0 {
		t.Errorf("after the expiry: served %v, kept %v; want none", pr.n.probeServed, pr.n.keptProbes)
	}
}

// TestNodeClaimantKeptOwed: c's queue refuses the answer of its kept probe: the writer owes it, and
// writes it once the queue takes entries again, past the writer's held filter though c's holding
// names 5.
func TestNodeClaimantKeptOwed(t *testing.T) {
	pr := decoding(t, Config{})
	pr.n.w.cfg.Cancel = true // the writer's cancel of a chunk the peer holds ([c8])
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(5), Probe: true})
	pr.frame("c", Have{Group: pr.g, Bits: holdBits(5)})
	pr.writes("c")
	pr.refuse["c"] = true
	pr.frame("a", rigChunk(pr.g, 5))
	we := pr.n.w.endOfEnd(pr.n.ends["c"])
	if len(we.owedAnswers) != 1 || chunksOf(we.owedAnswers, pr.g, 5) != 1 {
		t.Fatalf("the refused answer: owed %v, want chunk 5", we.owedAnswers)
	}
	pr.refuse["c"] = false
	if got := chunksOf(pr.writes("c"), pr.g, 5); got != 1 {
		t.Errorf("the owed answer, the queue taking entries again: written %d, want 1", got)
	}
}

// TestNodeClaimantKeptCapped: while c's probe of 5 is kept, c's marked ask of 2, which the node
// holds, is a plain ask (probe_of_claim's probe_waiting clause): answered, without the cap. 5's
// arrival answers c's kept probe.
func TestNodeClaimantKeptCapped(t *testing.T) {
	pr := decoding(t, Config{})
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(5), Probe: true})
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(2), Probe: true})
	if got := chunksOf(pr.writes("c"), pr.g, 2); got != 1 || pr.rules[nrProbeServed] != 0 {
		t.Fatalf("c's marked ask of 2: written %d, served %d; want 1 and 0", got, pr.rules[nrProbeServed])
	}
	pr.frame("a", rigChunk(pr.g, 5))
	if got := chunksOf(pr.writes("c"), pr.g, 5); got != 1 || pr.rules[nrProbeServed] != 1 {
		t.Errorf("5 filled: written to c %d, served %d; want 1 and 1", got, pr.rules[nrProbeServed])
	}
}

// TestNodeClaimantFrameProbe: c's holding names 0 to 3. One frame from c asks for 1 plainly, then for
// 2 marked, then for 1 marked. The plain ask of 1 is the frame's probe of 1 (on_want's probes),
// answered at once, at the first of the two asks, with the cap. The marked ask of 2, past the cap, is
// a plain ask of a chunk c's holding names: a fault. The marked ask of 1 is passed over: its index
// was answered.
func TestNodeClaimantFrameProbe(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	end := pr.n.ends["c"]
	pr.frame("c", Have{Group: pr.g, Bits: holdBits(0, 1, 2, 3)})
	pr.writes("c")
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(1)}, Want{Group: pr.g, Bits: holdBits(2), Probe: true},
		Want{Group: pr.g, Bits: holdBits(1), Probe: true})
	items := pr.writes("c")
	if one, two := chunksOf(items, pr.g, 1), chunksOf(items, pr.g, 2); one != 1 || two != 0 ||
		pr.faults(end, FaultAskedClaimed) != 1 || pr.rules[nrProbeServed] != 1 {
		t.Errorf("c's frame: 1 written %d, 2 written %d, faults %d, served %d; want 1, 0, 1, 1", one, two,
			pr.faults(end, FaultAskedClaimed), pr.rules[nrProbeServed])
	}
}

// TestNodeClaimantExpiredTwin: on a row of cells, c's column-form copy of column 7's index 0 fills
// row 0 at 7, where the store keeps it in its column form. Column 7 expires. a's probe of row 0's
// index 7 is answered with that copy: the writer keeps no exemption mark for the expired column.
func TestNodeClaimantExpiredTwin(t *testing.T) {
	pr := newCellProbeRig(t)
	col7 := NewGroupID(TypeColumn, [32]byte{3}, 7)
	pr.frame("c", rigCell(col7, 0))
	pr.writes("a")
	pr.n.Expire(pr.now, col7)
	pr.frame("a", Want{Group: pr.g, Bits: holdBits(7), Probe: true})
	we := pr.n.w.endOfEnd(pr.n.ends["a"])
	if pr.rules[nrProbeServed] != 1 || we.exempt.has(col7, 0) || pr.n.w.probed[col7] {
		t.Errorf("a's probe of 7: served %d, the expired column's exemption %v, marked probed %v; want 1, none, no",
			pr.rules[nrProbeServed], we.exempt.has(col7, 0), pr.n.w.probed[col7])
	}
}

// TestNodeClaimantKeptDetached: c's probe of 5 is kept while the node decodes, and c's queue is
// detached, its link up. 5 arrives: its answer has no queue to go to, so the probe stays kept and
// its cap free. A queue attached, c gets 5 once.
func TestNodeClaimantKeptDetached(t *testing.T) {
	pr := decoding(t, Config{})
	end := pr.n.ends["c"]
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(5), Probe: true})
	pr.writes("c")
	pr.n.DetachQueue(pr.now, pr.refs["c"])
	pr.frame("a", rigChunk(pr.g, 5))
	if pr.n.keptProbes[pr.g]["c"] != 5 || pr.n.probeServed[pr.g]["c"] || pr.rules[nrProbeServed] != 0 {
		t.Fatalf("5 filled, c's queue detached: kept %v, served %v (%d); want c's 5 kept, none served",
			pr.n.keptProbes, pr.n.probeServed, pr.rules[nrProbeServed])
	}
	pr.refs["c"] = pr.n.AttachQueue(pr.now, end, NewQueue(64, nil))
	if got := chunksOf(pr.writes("c"), pr.g, 5); got != 1 || pr.rules[nrProbeServed] != 1 {
		t.Errorf("c's queue attached: 5 written %d, served %d; want 1 and 1", got, pr.rules[nrProbeServed])
	}
	if _, kept := pr.n.keptProbes[pr.g]["c"]; kept {
		t.Errorf("c's probe still kept after its answer")
	}
}

// TestNodeClaimantDetachedFrame: c's queue is detached, its link up. c's probe of 1, which the node
// holds, is kept, not answered: the answer has no queue to go to. A queue attached, c gets 1 once.
func TestNodeClaimantDetachedFrame(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	end := pr.n.ends["c"]
	pr.n.DetachQueue(pr.now, pr.refs["c"])
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(1), Probe: true})
	if pr.n.keptProbes[pr.g]["c"] != 1 || pr.rules[nrProbeServed] != 0 {
		t.Fatalf("c's probe of 1, its queue detached: kept %v, served %d; want c's 1 kept, none served",
			pr.n.keptProbes, pr.rules[nrProbeServed])
	}
	pr.refs["c"] = pr.n.AttachQueue(pr.now, end, NewQueue(64, nil))
	if got := chunksOf(pr.writes("c"), pr.g, 1); got != 1 || pr.rules[nrProbeServed] != 1 {
		t.Errorf("c's queue attached: 1 written %d, served %d; want 1 and 1", got, pr.rules[nrProbeServed])
	}
}

// TestNodeClaimantKeptPublished: c's probe of 5 is kept while the node decodes, and c's holding names
// 5. The node publishes the group's 8 chunks: c's probe is answered as 5 is stored, past the writer's
// held filter: c gets 5 once.
func TestNodeClaimantKeptPublished(t *testing.T) {
	pr := decoding(t, Config{})
	pr.n.w.cfg.Cancel = true // the writer's cancel of a chunk the peer holds ([c8])
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(5), Probe: true})
	pr.frame("c", Have{Group: pr.g, Bits: holdBits(5)})
	pr.writes("c")
	var shards []Chunk
	for i := range uint32(8) {
		shards = append(shards, rigChunk(pr.g, i))
	}
	pr.n.Publish(pr.now, PublishInput{Shards: shards})
	pr.written()
	if got := chunksOf(pr.writes("c"), pr.g, 5); got != 1 || pr.rules[nrProbeServed] != 1 {
		t.Errorf("the group published: 5 written to c %d, served %d; want 1 and 1", got, pr.rules[nrProbeServed])
	}
}
