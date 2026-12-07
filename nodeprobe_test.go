package seacast

import (
	"testing"
	"time"
)

// The claims and the probe at the node that asks (seacast.md §4.6, R5), in the scenes of the gossipsub
// binding's tests of them.

// probeRig is the binding's scene: this node is B, linked to a and c. The payload has 8 chunks, K = 4,
// no decode at K and a decode later after its completion (DECODE_LATER), so its later duty is armed.
// a sends chunks 0 to 3, and B completes at K at t0 with its duty at t0 + later. The rig's draws take
// the last candidate, so the probe asks index 7 of the last eligible claimant.
type probeRig struct {
	*decodeHost
	g      GroupID
	t0     time.Time
	rules  map[nodeRule]int
	refuse map[string]bool
}

// refusingQueue refuses every push while refuse says so, as a full queue does.
type refusingQueue struct {
	Queue
	refuse func() bool
}

func (q refusingQueue) Push(e Entry) PushResult {
	if q.refuse() {
		return PushResult{}
	}
	return q.Queue.Push(e)
}

func newProbeRig(t *testing.T, cfg Config, later time.Duration) *probeRig {
	cfg.Retry, cfg.Promise, cfg.ParkTTL = true, 400*time.Millisecond, time.Minute
	if cfg.DeferWindow == 0 {
		cfg.DeferWindow = time.Second
	}
	pr := &probeRig{rules: map[nodeRule]int{}, refuse: map[string]bool{}}
	names, k := []string{"a", "c"}, 0
	queue := func() Queue {
		p := names[k]
		k++
		return refusingQueue{NewQueue(64, nil), func() bool { return pr.refuse[p] }}
	}
	newNodeRigWith(t, cfg, func(r *nodeRig) Host {
		pr.decodeHost = &decodeHost{nodeRig: r}
		return pr.decodeHost
	}, queue, names...)
	r := pr.nodeRig
	r.count, r.threshold, r.later = 8, 4, later
	r.n.hooks.rule = func(nr nodeRule) { pr.rules[nr]++ }
	pr.g, pr.t0 = rigGroup(1), r.now
	for i := range uint32(4) {
		r.frame("a", rigChunk(pr.g, i))
	}
	r.drain("a", nil)
	r.drain("c", nil)
	if s := r.n.m.Lookup(pr.g); s == nil || s.State != groupComplete || !s.ReconsiderAt.Equal(pr.t0.Add(later)) {
		t.Fatalf("the group after chunks 0 to 3: %+v, want COMPLETE with its duty at t0 + %v", s, later)
	}
	return pr
}

// claim is p's holding of every index of the group, claiming it whole.
func (pr *probeRig) claim(p string) {
	var all Bits
	for i := range uint32(8) {
		all.Set(i)
	}
	pr.frame(p, Have{Group: pr.g, Bits: all, ClaimAll: true})
}

// writes writes every entry queued for p and gives the items written, after Finalize.
func (pr *probeRig) writes(p string) []EntryItem {
	var out []EntryItem
	for {
		b, ok := pr.pop(p)
		if !ok {
			return out
		}
		b, mode := pr.n.w.Finalize(pr.refs[p], b)
		if mode == WriteBytes {
			out = append(out, b.Entry.Items...)
			pr.n.w.Done(pr.refs[p], b, WriteOK, pr.now)
		}
		pr.written()
	}
}

// probes is the probe asks among items, by index.
func probes(items []EntryItem, g GroupID) []uint32 {
	var out []uint32
	for _, it := range items {
		if isProbe(it) && it.Ask.Ask.Cell.Group == g {
			out = append(out, it.Ask.Ask.Cell.Index)
		}
	}
	return out
}

// penalties is the probe faults the host was handed for p's end.
func (pr *probeRig) penalties(end End) int {
	n := 0
	for _, e := range pr.events {
		if e.Kind == EventFault && e.Fault == FaultProbeFailed && e.End == end {
			n++
		}
	}
	return n
}

// at moves the rig's clock to t0 + d.
func (pr *probeRig) at(d time.Duration) { pr.advance(pr.t0.Add(d).Sub(pr.now)) }

func (pr *probeRig) parked(p string) bool { return pr.n.promises.Parked(p, pr.g, pr.now) }

// decodes is the decodes started for the rig's group.
func (pr *probeRig) decodes() int {
	n := 0
	for _, c := range pr.jobs {
		if c.job.Group == pr.g {
			n++
		}
	}
	return n
}

// TestNodeProbeAsked: a's claim defers the armed duty once: the probe asks a, the one claimant, for an
// index B lacks, marked, by index, in an entry of its own. The probed index passes stop-pull and no
// other does. The probe's write opens its promise, and the duty stays at its own time, later than the
// probe's window.
func TestNodeProbeAsked(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	pr.claim("a")
	p := pr.n.probes[pr.g]
	if p == nil || p.index != 7 || p.asked != "a" {
		t.Fatalf("the probe after a's claim: %+v, want index 7 asked of a", p)
	}
	if pr.rules[nrClaimNoted] != 1 || pr.rules[nrProbeAsked] != 1 {
		t.Errorf("claims noted %d, probes asked %d, want 1 and 1", pr.rules[nrClaimNoted], pr.rules[nrProbeAsked])
	}
	oe := nodeOfferEnv[string]{pr.n}
	if oe.Gated(pr.g, 7) || !oe.Gated(pr.g, 6) {
		t.Errorf("gated: index 7 %v, index 6 %v; want false and true", oe.Gated(pr.g, 7), oe.Gated(pr.g, 6))
	}
	items := pr.writes("a")
	var asks []WireAsk
	for _, it := range items {
		if it.Ask != nil {
			asks = append(asks, it.Ask.Ask)
		}
	}
	if len(asks) != 1 || !asks[0].Flags.Probe || !asks[0].ByIndex || asks[0].Cell != (Projection{pr.g, 7}) {
		t.Fatalf("asks written to a: %+v, want the probe of index 7, by index", asks)
	}
	if !p.sent || !pr.n.promises.Promised("a", pr.g, 7) {
		t.Errorf("after the write: sent %v, promised %v; want both", p.sent, pr.n.promises.Promised("a", pr.g, 7))
	}
	if s := pr.n.m.Lookup(pr.g); !s.ReconsiderAt.Equal(pr.t0.Add(2 * time.Second)) {
		t.Errorf("the duty after the write: %v, want t0 + 2s", s.ReconsiderAt.Sub(pr.t0))
	}
}

// TestNodeProbeUnanswered: nothing comes. At DEFER_WINDOW after the write the claimant's promise breaks:
// a is parked in the group and in no other, and the probed index, not yet judged, still passes
// stop-pull. At the duty the verdict penalises a, the node decodes, and the probed index passes
// stop-pull no more. A close after that settles nothing again.
func TestNodeProbeUnanswered(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	pr.claim("a")
	pr.writes("a")
	end := pr.n.ends["a"]
	pr.at(time.Second - time.Millisecond)
	if pr.parked("a") {
		t.Fatal("a parked before DEFER_WINDOW")
	}
	pr.at(time.Second + time.Millisecond)
	if !pr.parked("a") || pr.n.promises.Parked("a", rigGroup(2), pr.now) {
		t.Errorf("at DEFER_WINDOW: parked here %v, elsewhere %v; want true and false", pr.parked("a"),
			pr.n.promises.Parked("a", rigGroup(2), pr.now))
	}
	if (nodeOfferEnv[string]{pr.n}).Gated(pr.g, 7) {
		t.Error("the probed index is gated past the probe's due")
	}
	pr.at(2 * time.Second)
	if pr.penalties(end) != 1 || pr.decodes() != 1 || !(nodeOfferEnv[string]{pr.n}).Gated(pr.g, 7) {
		t.Errorf("at the duty: penalties %d, decodes %d, gated %v; want 1, 1, true", pr.penalties(end), pr.decodes(),
			(nodeOfferEnv[string]{pr.n}).Gated(pr.g, 7))
	}
	pr.n.LinkDown(pr.now, Link{end: end})
	if pr.rules[nrProbeNoVerdict] != 0 {
		t.Errorf("a close after the verdict settled the probe again: no verdict %d", pr.rules[nrProbeNoVerdict])
	}
}

// TestNodeProbeThirdCopy: c's copy of the probed index comes before the due. Only the claimant's own
// copy closes its promise while the probe waits: a is parked at the due, and the verdict penalises it.
// The claim held, so the duty ends without a decode.
func TestNodeProbeThirdCopy(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	pr.claim("a")
	pr.writes("a")
	end := pr.n.ends["a"]
	pr.at(100 * time.Millisecond)
	pr.frame("c", rigChunk(pr.g, 7))
	pr.at(time.Second + time.Millisecond)
	if !pr.parked("a") || pr.rules[nrVerdictPassed] != 0 {
		t.Errorf("at the due: parked %v, passed %d; want true and 0", pr.parked("a"), pr.rules[nrVerdictPassed])
	}
	pr.at(2 * time.Second)
	if pr.penalties(end) != 1 || pr.decodes() != 0 || pr.rules[nrClaimVerified] != 1 {
		t.Errorf("at the duty: penalties %d, decodes %d, verified %d; want 1, 0, 1", pr.penalties(end), pr.decodes(),
			pr.rules[nrClaimVerified])
	}
}

// TestNodeProbeOwnCopy: the claimant's own copy of the probed index, first or a duplicate after c's,
// passes the probe at once: its promise closes, and the probed index passes stop-pull no more. a is
// not parked, not penalised, and the duty ends without a decode.
func TestNodeProbeOwnCopy(t *testing.T) {
	for _, dup := range []bool{false, true} {
		pr := newProbeRig(t, Config{}, 2*time.Second)
		pr.claim("a")
		pr.writes("a")
		end := pr.n.ends["a"]
		pr.at(100 * time.Millisecond)
		if dup {
			pr.frame("c", rigChunk(pr.g, 7))
			pr.at(300 * time.Millisecond)
		}
		pr.frame("a", rigChunk(pr.g, 7))
		oe := nodeOfferEnv[string]{pr.n}
		if pr.rules[nrVerdictPassed] != 1 || pr.n.promises.Promised("a", pr.g, 7) || !oe.Gated(pr.g, 7) {
			t.Errorf("duplicate %v, at a's copy: passed %d, promised %v, gated %v; want 1, false, true", dup,
				pr.rules[nrVerdictPassed], pr.n.promises.Promised("a", pr.g, 7), oe.Gated(pr.g, 7))
		}
		pr.at(2 * time.Second)
		if pr.parked("a") || pr.penalties(end) != 0 || pr.decodes() != 0 || pr.rules[nrVerdictPassed] != 1 {
			t.Errorf("duplicate %v: parked %v, penalties %d, decodes %d, passed %d; want false, 0, 0, 1", dup,
				pr.parked("a"), pr.penalties(end), pr.decodes(), pr.rules[nrVerdictPassed])
		}
	}
}

// TestNodeProbeCloseBeforeDue: the duty's own time is t0 + 100 ms, and the probe holds it to t0 + 1 s.
// a's connection closes at t0 + 300 ms, before the due: its promise goes with it, so nothing is
// charged; the probe gets no verdict, and the duty returns to its own time, which has passed, so the
// node decodes at once.
func TestNodeProbeCloseBeforeDue(t *testing.T) {
	pr := newProbeRig(t, Config{}, 100*time.Millisecond)
	pr.claim("a")
	if s := pr.n.m.Lookup(pr.g); !s.ReconsiderAt.Equal(pr.t0.Add(time.Second)) {
		t.Fatalf("the duty after the deferral: t0 + %v, want t0 + 1s", s.ReconsiderAt.Sub(pr.t0))
	}
	pr.writes("a")
	end := pr.n.ends["a"]
	pr.at(300 * time.Millisecond)
	pr.n.LinkDown(pr.now, Link{end: end})
	pr.at(300 * time.Millisecond)
	if pr.rules[nrProbeNoVerdict] != 1 || pr.decodes() != 1 {
		t.Errorf("at the close: no verdict %d, decodes %d; want 1 and 1", pr.rules[nrProbeNoVerdict], pr.decodes())
	}
	if !(nodeOfferEnv[string]{pr.n}).Gated(pr.g, 7) {
		t.Error("the probed index passes stop-pull after its probe was settled")
	}
	pr.at(2500 * time.Millisecond)
	if pr.penalties(end) != 0 || pr.parked("a") {
		t.Errorf("after the close: penalties %d, parked %v; want 0 and false", pr.penalties(end), pr.parked("a"))
	}
}

// TestNodeProbeCloseAfterDue: a's connection closes after the due, which parked it, and before the
// verdict: no verdict, the probed index passes stop-pull no more, and the node decodes at the duty's
// own time.
func TestNodeProbeCloseAfterDue(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	pr.claim("a")
	pr.writes("a")
	end := pr.n.ends["a"]
	pr.at(1300 * time.Millisecond)
	if !pr.parked("a") {
		t.Fatal("a not parked after the due")
	}
	pr.n.LinkDown(pr.now, Link{end: end})
	if pr.decodes() != 0 || !(nodeOfferEnv[string]{pr.n}).Gated(pr.g, 7) {
		t.Errorf("at the close: decodes %d, gated %v; want 0 before the duty's own time, and true", pr.decodes(),
			(nodeOfferEnv[string]{pr.n}).Gated(pr.g, 7))
	}
	pr.at(2500 * time.Millisecond)
	if pr.penalties(end) != 0 || pr.rules[nrProbeNoVerdict] != 1 || pr.decodes() != 1 {
		t.Errorf("after the duty: penalties %d, no verdict %d, decodes %d; want 0, 1, 1", pr.penalties(end),
			pr.rules[nrProbeNoVerdict], pr.decodes())
	}
}

// TestNodeProbeUnwritten: the probe is still queued at the duty: it gets no verdict, the node decodes,
// and the probe, settled, is not written after.
func TestNodeProbeUnwritten(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	pr.claim("a")
	end := pr.n.ends["a"]
	pr.at(2500 * time.Millisecond)
	if pr.penalties(end) != 0 || pr.rules[nrProbeNoVerdict] != 1 || pr.decodes() != 1 {
		t.Errorf("at the duty: penalties %d, no verdict %d, decodes %d; want 0, 1, 1", pr.penalties(end),
			pr.rules[nrProbeNoVerdict], pr.decodes())
	}
	if got := probes(pr.writes("a"), pr.g); len(got) != 0 {
		t.Errorf("probes written after the verdict: %v, want none", got)
	}
}

// TestNodeProbeRefused: a's queue refuses the probe: it gets no verdict, the probed index passes
// stop-pull no more, and the duty stays at its own time, where the node decodes.
func TestNodeProbeRefused(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	pr.refuse["a"] = true
	pr.claim("a")
	end := pr.n.ends["a"]
	if pr.rules[nrProbeRefused] != 1 || pr.rules[nrProbeNoVerdict] != 1 || !(nodeOfferEnv[string]{pr.n}).Gated(pr.g, 7) {
		t.Errorf("refused %d, no verdict %d, gated %v; want 1, 1, true", pr.rules[nrProbeRefused],
			pr.rules[nrProbeNoVerdict], (nodeOfferEnv[string]{pr.n}).Gated(pr.g, 7))
	}
	if s := pr.n.m.Lookup(pr.g); !s.ReconsiderAt.Equal(pr.t0.Add(2 * time.Second)) {
		t.Errorf("the duty after the refusal: t0 + %v, want t0 + 2s", s.ReconsiderAt.Sub(pr.t0))
	}
	pr.at(2500 * time.Millisecond)
	if pr.penalties(end) != 0 || pr.decodes() != 1 {
		t.Errorf("at the duty: penalties %d, decodes %d; want 0 and 1", pr.penalties(end), pr.decodes())
	}
}

// TestNodeProbeAllowance: with SERVE_LIMIT 64, a claimant B asked 64 distinct indices of the group has
// no allowance left, and the draw prefers claimants with some. a asked 63 times is probed; a asked 64
// times, the only claimant, is probed all the same. With a and c both claiming when the duty defers,
// the one out of allowance is not probed, whichever it is.
func TestNodeProbeAllowance(t *testing.T) {
	asked := func(pr *probeRig, g GroupID, p string, k uint32) {
		var b Bits
		for i := range k {
			b.Set(i)
		}
		pr.n.askedOf = map[GroupID]map[string]*Bits{g: {p: &b}}
	}
	pr := newProbeRig(t, Config{ServeLimit: 64}, 2*time.Second)
	asked(pr, pr.g, "a", 63)
	pr.claim("a")
	if p := pr.n.probes[pr.g]; p == nil || p.asked != "a" {
		t.Errorf("a asked 63 times: the probe %+v, want a probed", p)
	}
	pr = newProbeRig(t, Config{ServeLimit: 64}, 2*time.Second)
	asked(pr, pr.g, "a", 64)
	pr.claim("a")
	if p := pr.n.probes[pr.g]; p == nil || p.asked != "a" || pr.rules[nrProbeNone] != 0 {
		t.Errorf("a asked 64 times, alone: the probe %+v, none %d; want a probed and 0", p, pr.rules[nrProbeNone])
	}
	for _, c := range [][2]string{{"a", "c"}, {"c", "a"}} {
		out, in := c[0], c[1]
		pr = newProbeRig(t, Config{ServeLimit: 64}, 2*time.Second)
		g2 := rigGroup(2)
		pr.g = g2
		for i := range uint32(3) {
			pr.frame("a", rigChunk(g2, i))
		}
		pr.claim("a")
		pr.claim("c")
		asked(pr, g2, out, 64)
		pr.frame("a", rigChunk(g2, 3))
		pr.drain("a", nil)
		pr.drain("c", nil)
		pr.advance(2 * time.Second)
		if p := pr.n.probes[g2]; p == nil || p.asked != in {
			t.Errorf("%s out of allowance, %s with some, both claiming at the duty: the probe %+v, want %s probed", out, in, p, in)
		}
	}
}

// TestNodeProbeLateWrite: the probe is written 300 ms after the deferral. Its promise and the
// verdict's wait start at the write: the duty moves to DEFER_WINDOW after it, and the verdict comes
// then, not DEFER_WINDOW after the deferral.
func TestNodeProbeLateWrite(t *testing.T) {
	pr := newProbeRig(t, Config{}, 500*time.Millisecond)
	pr.claim("a")
	if s := pr.n.m.Lookup(pr.g); !s.ReconsiderAt.Equal(pr.t0.Add(time.Second)) {
		t.Fatalf("the duty at the deferral: t0 + %v, want t0 + 1s", s.ReconsiderAt.Sub(pr.t0))
	}
	pr.at(300 * time.Millisecond)
	pr.writes("a")
	end := pr.n.ends["a"]
	if s := pr.n.m.Lookup(pr.g); !s.ReconsiderAt.Equal(pr.t0.Add(1300 * time.Millisecond)) {
		t.Errorf("the duty after the write: t0 + %v, want t0 + 1.3s", s.ReconsiderAt.Sub(pr.t0))
	}
	pr.at(1200 * time.Millisecond)
	if pr.penalties(end) != 0 || pr.decodes() != 0 || pr.parked("a") {
		t.Errorf("at t0 + 1.2s: penalties %d, decodes %d, parked %v; want 0, 0, false", pr.penalties(end), pr.decodes(),
			pr.parked("a"))
	}
	pr.at(1400 * time.Millisecond)
	if pr.penalties(end) != 1 || pr.decodes() != 1 || !pr.parked("a") {
		t.Errorf("at t0 + 1.4s: penalties %d, decodes %d, parked %v; want 1, 1, true", pr.penalties(end), pr.decodes(),
			pr.parked("a"))
	}
}

// TestNodeClaimBeforeArming: a claims before the group completes: the claim is noted, and nothing is
// probed. The group then completes at K and arms its duty, still with no probe. At the duty the claim
// defers it once: a is probed, with no decode, and the duty moves to DEFER_WINDOW after. Nothing comes:
// the verdict penalises a, and the node decodes.
func TestNodeClaimBeforeArming(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	g2 := rigGroup(2)
	pr.g = g2
	for i := range uint32(3) {
		pr.frame("a", rigChunk(g2, i))
	}
	pr.claim("a")
	if pr.rules[nrClaimNoted] != 1 || pr.n.probes[g2] != nil {
		t.Fatalf("a claim before the completion: noted %d, probe %+v; want 1 and none", pr.rules[nrClaimNoted], pr.n.probes[g2])
	}
	pr.frame("a", rigChunk(g2, 3))
	pr.drain("a", nil)
	pr.drain("c", nil)
	t1 := pr.now
	if s := pr.n.m.Lookup(g2); s.State != groupComplete || !s.ReconsiderAt.Equal(t1.Add(2*time.Second)) || pr.n.probes[g2] != nil {
		t.Fatalf("at the completion: %+v, probe %+v; want COMPLETE, the duty at +2s, no probe", s, pr.n.probes[g2])
	}
	pr.advance(2 * time.Second)
	if p := pr.n.probes[g2]; p == nil || p.asked != "a" || pr.decodes() != 0 {
		t.Fatalf("at the duty: the probe %+v, decodes %d; want a probed and none", p, pr.decodes())
	}
	if s := pr.n.m.Lookup(g2); !s.ReconsiderAt.Equal(pr.now.Add(time.Second)) {
		t.Errorf("the duty after the deferral: now + %v, want now + 1s", s.ReconsiderAt.Sub(pr.now))
	}
	pr.writes("a")
	end := pr.n.ends["a"]
	pr.advance(1100 * time.Millisecond)
	if pr.penalties(end) != 1 || pr.decodes() != 1 || !pr.parked("a") {
		t.Errorf("after the deferral: penalties %d, decodes %d, parked %v; want 1, 1, true", pr.penalties(end), pr.decodes(),
			pr.parked("a"))
	}
}

// TestNodeNoteClaimEveryHolding: a claim noted before the duty was armed, then a later claiming holding
// once it is armed: that holding defers the duty at once.
func TestNodeNoteClaimEveryHolding(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	g2 := rigGroup(2)
	pr.g = g2
	for i := range uint32(3) {
		pr.frame("a", rigChunk(g2, i))
	}
	pr.claim("a")
	pr.frame("a", rigChunk(g2, 3))
	if pr.n.probes[g2] != nil {
		t.Fatal("a probe at the completion, before a later claim")
	}
	pr.claim("a")
	if p := pr.n.probes[g2]; p == nil || p.asked != "a" || p.index < 4 {
		t.Errorf("a later claiming holding: the probe %+v, want a probed for an index B lacks", p)
	}
}

// TestNodeProbeCellOffer: c offers the probed index after stop-pull: B asks c for it, as the probe's
// cell passes stop-pull while the probe waits. c's copy leaves the claimant's promise open, so a is
// parked at the due.
func TestNodeProbeCellOffer(t *testing.T) {
	pr := newProbeRig(t, Config{AskOnOffer: true}, 2*time.Second)
	pr.claim("a")
	pr.writes("a")
	var b Bits
	b.Set(7)
	pr.frame("c", Have{Group: pr.g, Bits: b, Offer: true})
	var asked bool
	for _, it := range pr.writes("c") {
		if it.Ask != nil && !isProbe(it) && it.Ask.Ask.Cell == (Projection{pr.g, 7}) {
			asked = true
		}
	}
	if !asked {
		t.Fatal("c's offer of the probed index: not asked")
	}
	pr.frame("c", rigChunk(pr.g, 7))
	if !pr.n.promises.Promised("a", pr.g, 7) || pr.n.promises.Promised("c", pr.g, 7) {
		t.Errorf("after c's copy: a's promise %v, c's %v; want a's open and c's closed",
			pr.n.promises.Promised("a", pr.g, 7), pr.n.promises.Promised("c", pr.g, 7))
	}
	pr.at(time.Second + time.Millisecond)
	if !pr.parked("a") {
		t.Error("a not parked at the due")
	}
}

// TestNodeProbeWaitsAtWriter: c's copy of the probed index comes while the probe is still queued: the
// writer writes the probe (probe_waits) and drops a plain ask of the same index (filter_entry's held),
// and the probe's write opens its promise all the same.
func TestNodeProbeWaitsAtWriter(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	pr.claim("a")
	pr.frame("c", rigChunk(pr.g, 7))
	pr.writes("c")
	pr.n.w.enqueueOne(pr.n.ends["a"], pr.n.entry(), LaneNormal,
		EntryItem{ID: pr.n.item(), Ask: &AskItem{Item: 999, Ask: WireAsk{ByIndex: true, Cell: Projection{pr.g, 7}}, Purpose: AskWant}})
	var plain int
	items := pr.writes("a")
	for _, it := range items {
		if it.Ask != nil && !isProbe(it) {
			plain++
		}
	}
	if got := probes(items, pr.g); len(got) != 1 || got[0] != 7 || plain != 0 {
		t.Errorf("written to a: probes %v, plain asks %d; want the probe of 7 and none", got, plain)
	}
	if !pr.n.promises.Promised("a", pr.g, 7) {
		t.Error("the probe written after c's copy opened no promise")
	}
}

// TestNodeProbeExpiry: the group's expiry takes its probe, its exemption, the writer's wait and the
// node's count of asks (kept while SERVE_LIMIT is set).
func TestNodeProbeExpiry(t *testing.T) {
	pr := newProbeRig(t, Config{ServeLimit: 64}, 2*time.Second)
	pr.claim("a")
	if pr.n.askedOf[pr.g]["a"] == nil {
		t.Fatal("the probe's ask is not in the node's count of asks")
	}
	pr.n.Expire(pr.now, pr.g)
	we := pr.n.w.endOfEnd(pr.n.ends["a"])
	if pr.n.probes[pr.g] != nil || pr.n.askedOf[pr.g] != nil || we.waits.has(pr.g, 7) {
		t.Errorf("after the expiry: probe %+v, asks %v, writer's wait %v; want none", pr.n.probes[pr.g],
			pr.n.askedOf[pr.g], we.waits.has(pr.g, 7))
	}
}
