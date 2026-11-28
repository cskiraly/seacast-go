package seacast

import (
	"testing"
	"time"
)

// The probe at the node that asks, at the edges of its scene: a write reported late, asks beside
// the probe, the group expired meanwhile.

// plainAsks is the asks among items that are not probes, of index i of g.
func plainAsks(items []EntryItem, g GroupID, i uint32) int {
	n := 0
	for _, it := range items {
		if it.Ask != nil && !isProbe(it) && it.Ask.Ask.Cell.Group == g && it.Ask.Ask.Cell.Index == i {
			n++
		}
	}
	return n
}

// TestNodeProbeReportLate: the probe's write ends at t0 + 900 ms, and its report reaches the node at
// t0 + 1.05 s, after the duty's time at t0 + 1 s. The wait for the verdict starts at the write all
// the same: at the duty the node finds the write, gives no verdict yet and doesn't decode, and a's
// copy at t0 + 1.1 s passes the probe.
func TestNodeProbeReportLate(t *testing.T) {
	pr := newProbeRig(t, Config{}, 500*time.Millisecond)
	pr.claim("a")
	end := pr.n.ends["a"]
	pr.at(900 * time.Millisecond)
	b, ok := pr.pop("a")
	if !ok {
		t.Fatal("no probe queued to a")
	}
	b, mode := pr.n.w.Finalize(pr.refs["a"], b)
	if mode != WriteBytes {
		t.Fatalf("the probe's batch: %v, want WriteBytes", mode)
	}
	pr.n.w.Done(pr.refs["a"], b, WriteOK, pr.now) // its report waits in the rig
	pr.at(1050 * time.Millisecond)
	if pr.decodes() != 0 || pr.rules[nrProbeNoVerdict] != 0 {
		t.Errorf("at the duty, with the write's report not taken: decodes %d, no verdict %d; want 0 and 0",
			pr.decodes(), pr.rules[nrProbeNoVerdict])
	}
	pr.written()
	pr.at(1100 * time.Millisecond)
	pr.frame("a", rigChunk(pr.g, 7))
	pr.at(2 * time.Second)
	if pr.penalties(end) != 0 || pr.decodes() != 0 || pr.rules[nrVerdictPassed] != 1 || pr.parked("a") {
		t.Errorf("after a's copy: penalties %d, decodes %d, passed %d, parked %v; want 0, 0, 1, false",
			pr.penalties(end), pr.decodes(), pr.rules[nrVerdictPassed], pr.parked("a"))
	}
}

// TestNodeProbeAskBeside: while the probe of index 7 is queued to a, a's holding names 7 again. The
// probe is outstanding, so B asks a no plain ask of 7 beside it.
func TestNodeProbeAskBeside(t *testing.T) {
	pr := newProbeRig(t, Config{AskOnOffer: true}, 2*time.Second)
	pr.claim("a")
	pr.frame("a", Have{Group: pr.g, Bits: holdBits(7), Offer: true})
	items := pr.writes("a")
	if got := probes(items, pr.g); len(got) != 1 || got[0] != 7 || plainAsks(items, pr.g, 7) != 0 {
		t.Errorf("written to a: probes %v, plain asks of 7 %d; want the probe of 7 and none", got,
			plainAsks(items, pr.g, 7))
	}
}

// TestNodeProbeSettleDropsAsks: while the probe of 7 waits, c's holding names 7 and B asks c for it,
// past stop-pull as the probed cell. a's connection closes before c's queue is written: the probe is
// settled, the probed cell is pulled from nobody, and the ask queued to c is not written, nor
// counted as queued.
func TestNodeProbeSettleDropsAsks(t *testing.T) {
	pr := newProbeRig(t, Config{AskOnOffer: true}, 2*time.Second)
	pr.claim("a")
	pr.writes("a")
	pr.frame("c", Have{Group: pr.g, Bits: holdBits(7), Offer: true})
	if !pr.n.outstanding("c", pr.g, 7) {
		t.Fatalf("c's ask of 7 is not outstanding before the probe settles")
	}
	pr.n.LinkDown(pr.now, Link{end: pr.n.ends["a"]})
	if pr.n.outstanding("c", pr.g, 7) {
		t.Errorf("c's ask of 7 is still outstanding after the probe settled and the ask was dropped")
	}
	if n := plainAsks(pr.writes("c"), pr.g, 7); n != 0 {
		t.Errorf("asks of 7 written to c after the probe settled: %d, want 0", n)
	}
}

// TestNodeProbeExpiredPopped: the probe's batch is popped, and the group expires before it is
// finalized: the probe is not written.
func TestNodeProbeExpiredPopped(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	pr.claim("a")
	b, ok := pr.pop("a")
	if !ok || len(probes(b.Entry.Items, pr.g)) != 1 {
		t.Fatalf("a's batch: %v, %+v; want the probe", ok, b.Entry)
	}
	pr.n.Expire(pr.now, pr.g)
	if _, mode := pr.n.w.Finalize(pr.refs["a"], b); mode != SkipWrite {
		t.Errorf("the popped probe after its group's expiry: %v, want SkipWrite", mode)
	}
}

// TestNodeProbeOnce: the one deferral. After a's claim made the probe, c's claiming holding makes no
// second probe, and nothing is asked of c.
func TestNodeProbeOnce(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	pr.claim("a")
	pr.claim("c")
	if p := pr.n.probes[pr.g]; p == nil || p.asked != "a" || pr.rules[nrProbeAsked] != 1 {
		t.Errorf("after c's claim: the probe %+v, asked %d; want a's and 1", p, pr.rules[nrProbeAsked])
	}
	if got := probes(pr.writes("c"), pr.g); len(got) != 0 {
		t.Errorf("probes written to c: %v, want none", got)
	}
}

// TestNodeAskedCountsAsks: with SERVE_LIMIT set, a plain ask queued to a counts in a's allowance.
func TestNodeAskedCountsAsks(t *testing.T) {
	pr := newProbeRig(t, Config{ServeLimit: 64, AskOnOffer: true}, 2*time.Second)
	g2 := rigGroup(2)
	pr.frame("a", Have{Group: g2, Bits: holdBits(5), Offer: true})
	if b := pr.n.askedOf[g2]["a"]; b == nil || !b.Has(5) || b.Count() != 1 {
		t.Errorf("a's count of asks of group 2 after B asked a for 5: %v, want {5}", b)
	}
}

// TestNodeProbeWaitGoes: the writer's wait for the probe goes at its verdict.
func TestNodeProbeWaitGoes(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	pr.claim("a")
	end := pr.n.ends["a"]
	we := pr.n.w.endOfEnd(end)
	if !we.waits.has(pr.g, 7) {
		t.Fatal("no writer's wait for the probe queued")
	}
	pr.writes("a")
	pr.at(2500 * time.Millisecond)
	if pr.penalties(end) != 1 || we.waits.has(pr.g, 7) {
		t.Errorf("after the verdict: penalties %d, writer's wait %v; want 1 and none", pr.penalties(end),
			we.waits.has(pr.g, 7))
	}
}
