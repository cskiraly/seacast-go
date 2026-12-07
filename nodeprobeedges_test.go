package seacast

import (
	"testing"
	"time"
)

// The probe at the node that asks, at the edges of its scene: a write reported late, a copy of the
// probed cell under another form or another copy's validation, the claimant's throttled copy, asks
// beside the probe, the group published or expired meanwhile.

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

// meshDecodeHost is a host's mesh with the decode host's jobs.
type meshDecodeHost struct {
	*meshHost
	d *decodeHost
}

func (h meshDecodeHost) Decode(tok Token, job DecodeJob) { h.d.Decode(tok, job) }

// newCellProbeRig is the probe's scene on a row of the rig's cells, whose type decodes later, on a
// host's mesh where a and c subscribe to the row and column types: a sends the row-form cells 0 to 3
// of row 0, which completes at K with its duty armed, and fills columns 0 to 3 at index 0.
func newCellProbeRig(t *testing.T) *probeRig { return newCellProbeRigHost(t, nil) }

// newCellProbeRigHost is newCellProbeRig with the host that wrap makes of the rig's, when wrap is
// set.
func newCellProbeRigHost(t *testing.T, wrap func(meshDecodeHost) Host) *probeRig {
	pr := &probeRig{rules: map[nodeRule]int{}, refuse: map[string]bool{}}
	cfg := Config{Retry: true, Promise: 400 * time.Millisecond, ParkTTL: time.Minute, DeferWindow: time.Second}
	newNodeRigWith(t, cfg, func(r *nodeRig) Host {
		r.types, r.cells, r.count, r.threshold, r.later = []TypeID{TypeRow, TypeColumn}, true, 8, 4, 2*time.Second
		pr.decodeHost = &decodeHost{nodeRig: r}
		h := meshDecodeHost{newMeshHost(r), pr.decodeHost}
		if wrap != nil {
			return wrap(h)
		}
		return h
	}, func() Queue { return NewQueue(64, nil) }, "a", "c")
	pr.n.hooks.rule = func(nr nodeRule) { pr.rules[nr]++ }
	for _, p := range []string{"a", "c"} {
		for _, s := range []Subscription{
			{Topic: "row", On: true, Join: Join{ObjectType: TypeRow, Interest: InterestAll, Duty: DutyForward}},
			{Topic: "col", On: true, Join: Join{ObjectType: TypeColumn, Interest: InterestAll, Duty: DutyForward}},
		} {
			pr.n.Subscribed(pr.now, Link{end: pr.n.ends[p]}, s)
		}
	}
	pr.g, pr.t0 = NewGroupID(TypeRow, [32]byte{3}, 0), pr.now
	for i := range uint32(4) {
		pr.frame("a", rigCell(pr.g, i))
	}
	pr.drain("a", nil)
	pr.drain("c", nil)
	if s := pr.n.m.Lookup(pr.g); s == nil || s.State != groupComplete || s.ReconsiderAt.IsZero() {
		t.Fatalf("row 0 after cells 0 to 3: %+v, want COMPLETE with its duty armed", s)
	}
	return pr
}

// TestNodeProbeProjectedDuplicate: the probe asks a for index 7 of row 0. c's column-form copy of the
// cell (column 7 at index 0) fills the row at 7 first; then a sends the same column-form copy, which
// the host's seen cache takes as a duplicate. Its projection into the row is a's own copy of the
// probed cell, so a passes the probe: not parked, not penalised.
func TestNodeProbeProjectedDuplicate(t *testing.T) {
	pr := newCellProbeRig(t)
	pr.claim("a")
	if p := pr.n.probes[pr.g]; p == nil || p.asked != "a" || p.index != 7 {
		t.Fatalf("the probe %+v, want a asked for index 7", p)
	}
	pr.writes("a")
	end := pr.n.ends["a"]
	col := rigCell(NewGroupID(TypeColumn, [32]byte{3}, 7), 0)
	pr.frame("c", col)
	if dup := pr.n.Duplicate(pr.now, Attempt[string]{End: end, Peer: "a", ID: pr.ChunkID(col),
		Group: pr.n.groupToken(col.Group)}, col); dup != DupAcked {
		t.Fatalf("a's column-form copy: %v, want DupAcked", dup)
	}
	pr.advance(3 * time.Second)
	if pr.parked("a") || pr.penalties(end) != 0 || pr.rules[nrVerdictPassed] != 1 {
		t.Errorf("after a's duplicate: parked %v, penalties %d, passed %d; want false, 0, 1", pr.parked("a"),
			pr.penalties(end), pr.rules[nrVerdictPassed])
	}
}

// probeValidator keeps the node's level 1 jobs for the test.
type probeValidator struct{ jobs []valJob }

func (v *probeValidator) Validate(tok Token, job ValidateJob) {
	v.jobs = append(v.jobs, valJob{tok, job})
}

// TestNodeProbeCopyWhileValidating: c's copy of the probed index is with level 1 when a's copy of
// the same id comes, on the node's own pipeline with a Validator, and on the host's pipeline, whose
// seen cache hands the node a's copy before c's is delivered. Once c's copy is accepted, a's copy
// counts as the claimant's own: a passes the probe.
func TestNodeProbeCopyWhileValidating(t *testing.T) {
	for _, host := range []bool{false, true} {
		pr := newProbeRig(t, Config{}, 2*time.Second)
		pr.claim("a")
		pr.writes("a")
		end := pr.n.ends["a"]
		c7 := rigChunk(pr.g, 7)
		mid := pr.ChunkID(c7)
		if host {
			adm, att := pr.n.Admit(pr.now, pr.n.ends["c"], c7, mid)
			if adm != AdmitContinue {
				t.Fatalf("c's copy at Admit: %v", adm)
			}
			pr.n.Duplicate(pr.now, Attempt[string]{End: end, Peer: "a", ID: mid, Group: pr.n.groupToken(pr.g)}, c7)
			if pr.n.PreDeliver(pr.now, att, c7) {
				pr.n.Delivered(pr.now, att, c7)
			}
			pr.written()
		} else {
			v := &probeValidator{}
			pr.n.validator = v
			pr.frame("c", c7)
			pr.frame("a", c7)
			if len(v.jobs) != 1 {
				t.Fatalf("level 1 jobs: %d, want c's copy alone", len(v.jobs))
			}
			pr.n.Verified(pr.now, v.jobs[0].tok, v.jobs[0].job.Work())
			pr.written()
		}
		pr.at(2500 * time.Millisecond)
		if pr.parked("a") || pr.penalties(end) != 0 || pr.rules[nrVerdictPassed] != 1 {
			t.Errorf("host pipeline %v: parked %v, penalties %d, passed %d; want false, 0, 1", host, pr.parked("a"),
				pr.penalties(end), pr.rules[nrVerdictPassed])
		}
	}
}

// TestNodeProbeCopyWhileIgnored: as TestNodeProbeCopyWhileValidating, but level 1 ignores c's copy.
// a's copy of the same id is a copy the node keeps nothing of either, so a answered: it passes the
// probe, with neither a park nor a penalty.
func TestNodeProbeCopyWhileIgnored(t *testing.T) {
	for _, host := range []bool{false, true} {
		pr := newProbeRig(t, Config{}, 2*time.Second)
		pr.claim("a")
		pr.writes("a")
		end := pr.n.ends["a"]
		c7 := rigChunk(pr.g, 7)
		mid := pr.ChunkID(c7)
		if host {
			adm, att := pr.n.Admit(pr.now, pr.n.ends["c"], c7, mid)
			if adm != AdmitContinue {
				t.Fatalf("c's copy at Admit: %v", adm)
			}
			pr.n.Duplicate(pr.now, Attempt[string]{End: end, Peer: "a", ID: mid, Group: pr.n.groupToken(pr.g)}, c7)
			pr.n.Validated(pr.now, att, c7, ObservedIgnore)
		} else {
			v := &probeValidator{}
			pr.n.validator = v
			pr.frame("c", c7)
			pr.frame("a", c7)
			if len(v.jobs) != 1 {
				t.Fatalf("level 1 jobs: %d, want c's copy alone", len(v.jobs))
			}
			pr.n.Verified(pr.now, v.jobs[0].tok, VerdictIgnore)
		}
		pr.at(2500 * time.Millisecond)
		if pr.parked("a") || pr.penalties(end) != 0 || pr.rules[nrVerdictPassed] != 1 {
			t.Errorf("host pipeline %v: parked %v, penalties %d, passed %d; want false, 0, 1", host, pr.parked("a"),
				pr.penalties(end), pr.rules[nrVerdictPassed])
		}
	}
}

// TestNodeProbeOtherIgnoredNoID: the host ignores c's copy of the probed index under an attempt with
// no id, and a sent no copy: a did not answer, so its probe fails, as an unanswered one does.
func TestNodeProbeOtherIgnoredNoID(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	pr.claim("a")
	pr.writes("a")
	end := pr.n.ends["a"]
	c7 := rigChunk(pr.g, 7)
	pr.n.Validated(pr.now, Attempt[string]{End: pr.n.ends["c"], Peer: "c", Group: pr.n.groupToken(pr.g)}, c7,
		ObservedIgnore)
	pr.at(2500 * time.Millisecond)
	if pr.penalties(end) != 1 || pr.rules[nrVerdictPassed] != 0 {
		t.Errorf("after c's ignored copy with no id: a's penalties %d, passed %d; want 1, 0", pr.penalties(end),
			pr.rules[nrVerdictPassed])
	}
}

// TestNodeProbeThrottledAnswer: the host throttles a's copy of the probed index. The sender answered:
// its probe passes, and it is neither parked nor penalised. The cell is still missing, so the duty
// decodes.
func TestNodeProbeThrottledAnswer(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	pr.claim("a")
	pr.writes("a")
	end := pr.n.ends["a"]
	c7 := rigChunk(pr.g, 7)
	pr.n.Validated(pr.now, Attempt[string]{End: end, Peer: "a", ID: pr.ChunkID(c7), Group: pr.n.groupToken(pr.g)}, c7,
		ObservedThrottled)
	pr.at(2500 * time.Millisecond)
	if pr.parked("a") || pr.penalties(end) != 0 || pr.rules[nrVerdictPassed] != 1 || pr.decodes() != 1 {
		t.Errorf("after a's throttled copy: parked %v, penalties %d, passed %d, decodes %d; want false, 0, 1, 1",
			pr.parked("a"), pr.penalties(end), pr.rules[nrVerdictPassed], pr.decodes())
	}
}

// TestNodeProbePublished: B publishes the group while the probe written to a waits. The duty stays
// armed, as publish leaves it: at its time a gets its verdict (a fault: no copy came), the group is
// whole, nothing is decoded, and the probed index's waits go.
func TestNodeProbePublished(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	pr.claim("a")
	pr.writes("a")
	end := pr.n.ends["a"]
	var shards []Chunk
	for i := range uint32(8) {
		shards = append(shards, rigChunk(pr.g, i))
	}
	pr.n.Publish(pr.now, PublishInput{Shards: shards})
	pr.written()
	pr.at(2500 * time.Millisecond)
	we := pr.n.w.endOfEnd(end)
	if pr.penalties(end) != 1 || pr.decodes() != 0 || pr.n.probes[pr.g] == nil || !pr.n.probes[pr.g].verdict ||
		we.waits.has(pr.g, 7) {
		t.Errorf("after the publish and the duty: penalties %d, decodes %d, probe %+v, writer's wait %v; "+
			"want 1, 0, judged, no wait", pr.penalties(end), pr.decodes(), pr.n.probes[pr.g], we.waits.has(pr.g, 7))
	}
}
