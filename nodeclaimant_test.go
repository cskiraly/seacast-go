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
// answers c's kept probe.
func TestNodeClaimantKeptDecoded(t *testing.T) {
	pr := decoding(t, Config{})
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(5), Probe: true})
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
// entries go and a's stay. The group expires: its entries go.
func TestNodeClaimantClose(t *testing.T) {
	pr := decoding(t, Config{})
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(1), Probe: true})
	pr.frame("a", Want{Group: pr.g, Bits: holdBits(6), Probe: true})
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(7), Probe: true}) // the cap: a plain ask, not kept
	if !pr.n.probeServed[pr.g]["c"] || len(pr.n.keptProbes[pr.g]) != 1 || pr.n.keptProbes[pr.g]["a"] != 6 {
		t.Fatalf("before the close: served %v, kept %v; want c's and a's 6", pr.n.probeServed, pr.n.keptProbes)
	}
	pr.n.LinkDown(pr.now, Link{end: pr.n.ends["c"]})
	if len(pr.n.probeServed) != 0 || pr.n.keptProbes[pr.g]["a"] != 6 {
		t.Errorf("after c's close: served %v, kept %v; want none, a's 6", pr.n.probeServed, pr.n.keptProbes)
	}
	pr.n.Expire(pr.now, pr.g)
	if len(pr.n.keptProbes) != 0 {
		t.Errorf("after the expiry: kept %v, want none", pr.n.keptProbes)
	}
}

// TestNodeClaimantKeptOwed: c's queue refuses the answer of its kept probe: the writer owes it.
func TestNodeClaimantKeptOwed(t *testing.T) {
	pr := decoding(t, Config{})
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(5), Probe: true})
	pr.writes("c")
	pr.refuse["c"] = true
	pr.frame("a", rigChunk(pr.g, 5))
	we := pr.n.w.endOfEnd(pr.n.ends["c"])
	if len(we.owedAnswers) != 1 || chunksOf(we.owedAnswers, pr.g, 5) != 1 {
		t.Errorf("the refused answer: owed %v, want chunk 5", we.owedAnswers)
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

// TestNodeClaimantFrameProbe: c's holding names 0 to 3. One frame from c asks for 1 plainly and then
// marked as a probe: the plain ask is the frame's probe of 1 (on_want's probes), answered once, with
// no fault.
func TestNodeClaimantFrameProbe(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	end := pr.n.ends["c"]
	pr.frame("c", Have{Group: pr.g, Bits: holdBits(0, 1, 2, 3)})
	pr.writes("c")
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(1)}, Want{Group: pr.g, Bits: holdBits(1), Probe: true})
	if got := chunksOf(pr.writes("c"), pr.g, 1); got != 1 || pr.faults(end, FaultAskedClaimed) != 0 ||
		pr.rules[nrProbeServed] != 1 {
		t.Errorf("c's frame: written %d, faults %d, served %d; want 1, 0, 1", got,
			pr.faults(end, FaultAskedClaimed), pr.rules[nrProbeServed])
	}
}
