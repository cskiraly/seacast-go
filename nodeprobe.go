package seacast

import (
	"cmp"
	"maps"
	"slices"
	"time"
)

// The claims and the probe at the node that asks (seacast.md §4.6, R5). A peer's holding that claims
// g whole, on a link that has joined g's type, is a claim. On a group whose later duty is armed and
// still short, a claim defers the duty once, verified by one ask of one claimant: the probe, an ask
// of an index the node lacks, marked, which passes stop-pull until it is settled. Its promise starts
// at its write and lasts DEFER_WINDOW; while the probe waits, only the claimant's own copy closes it,
// and a broken one parks the claimant in the group (promise_due). The claimant's own copy, first or a
// duplicate, passes the probe at once (probe_answer). Otherwise the verdict is the later duty's first
// step: a probe written fails it (a fault), and a probe not written gets none. A claim that held,
// whose probed index reached the node, ends the duty.

// nodeProbe is a group's deferral on a claim: the index probed and the claimant asked.
type nodeProbe[P cmp.Ordered] struct {
	index uint32
	asked P
	// dutyAt is the duty's own time at the deferral, to which a probe with no verdict returns.
	dutyAt time.Time
	// sent: written (probe_sent). verdict: settled (probe_ok set); passed: by the claimant's own
	// copy; noVerdict: with none.
	sent, verdict, passed, noVerdict bool
	// keptID is the id of the claimant's copy of the probed cell that came while another copy of the
	// id was under validation: its acceptance is the claimant's own copy too (answerKept).
	keptID string
}

// deferWindow is DEFER_WINDOW.
func (n *Node[P]) deferWindow() time.Duration {
	if n.cfg.DeferWindow > 0 {
		return n.cfg.DeferWindow
	}
	return time.Second
}

// claimants is g's claims: the links whose holding of g claims it whole, on a link that has joined
// g's type, in the links' order.
func (n *Node[P]) claimants(g GroupID) []P {
	var out []P
	for _, q := range n.links {
		if h := n.peers.Of(q, g); h != nil && h.ClaimAll && n.joined(q, g.Type()) {
			out = append(out, q)
		}
	}
	return out
}

// noteClaim is note_claim(p, g), from on_holding: on a group whose later duty is armed and still short,
// with no deferral yet, the claim defers the duty.
func (n *Node[P]) noteClaim(g GroupID) {
	n.count(nrClaimNoted)
	s := n.m.Lookup(g)
	if s == nil || s.ReconsiderAt.IsZero() || s.State != groupComplete || n.probes[g] != nil {
		return
	}
	if m := n.mine[g]; m != nil && m.Bits.Count() >= n.indexCount(g) {
		return
	}
	n.deferOnClaim(g)
}

// deferOnClaim is defer_on_claim(g): an index the node lacks, drawn, asked of a claimant drawn among
// the connected ones, those with allowance left first (the node's own asks of each against
// ServeLimit, as a client may prefer a claimant it has pulled less from). The duty moves to
// DEFER_WINDOW after, at the earliest; a probe its queue refuses gets no verdict, and the duty returns
// to its own time. With no index lacking or no claimant connected there is no probe. It says whether
// it made one. It reads no gate: a group whose gate closed after it completed is probed all the same
// (ObjectType.Authenticable).
func (n *Node[P]) deferOnClaim(g GroupID) bool {
	var lack []uint32
	for i := range n.indexCount(g) {
		if k := uint32(i); !n.mine.Held(g, k) { // lint:ignore uintcast -- an index below the group's count.
			lack = append(lack, k)
		}
	}
	all := n.claimants(g)
	var cands []P
	for _, q := range all {
		if b := n.askedOf[g][q]; n.cfg.ServeLimit <= 0 || b == nil || b.Count() < n.cfg.ServeLimit {
			cands = append(cands, q)
		}
	}
	if len(cands) == 0 {
		cands = all // none with allowance left: the draw takes any, whose queue may refuse
	}
	if len(lack) == 0 || len(cands) == 0 {
		n.count(nrProbeNone)
		return false
	}
	i := lack[n.draws.OfferDraw(len(lack))]
	q := cands[n.draws.OfferDraw(len(cands))]
	s := n.m.Group(g)
	pr := &nodeProbe[P]{index: i, asked: q, dutyAt: s.ReconsiderAt}
	if pr.dutyAt.IsZero() {
		pr.dutyAt = n.now // deferred by the later duty itself: its own time is now
	}
	if n.probes == nil {
		n.probes = map[GroupID]*nodeProbe[P]{}
	}
	n.probes[g] = pr
	n.w.probeWaits(n.ends[q], g, i, true) // our writer keeps it though another copy comes first
	queued := n.sendProbe(q, g, i)
	n.count(nrProbeAsked)
	if !queued {
		n.count(nrProbeRefused)
		n.settleProbe(g, pr, false)
		n.m.Arm(n.env(), g, laterOf(n.now, pr.dutyAt))
		return true
	}
	at := n.now.Add(n.deferWindow())
	if s.ReconsiderAt.After(at) {
		at = s.ReconsiderAt
	}
	n.m.Arm(n.env(), g, at)
	return true
}

// sendProbe queues the probe of index i of g to q, an entry of its own, and says whether its queue
// took it. Queued, it is an outstanding ask of the cell to q (seacast-lite.md §6.1), so that no plain
// ask of the cell to q follows it.
func (n *Node[P]) sendProbe(q P, g GroupID, i uint32) bool {
	ask := AskItem{Item: n.item(), Ask: WireAsk{ByIndex: true, Cell: Projection{Group: g, Index: i},
		Flags: WantFlags{Probe: true}}, Purpose: AskWant}
	end := n.ends[q]
	n.traceAsk(q, g, i, AskWhyProbe)
	e := Entry{ID: n.entry(), Lane: LaneNormal, Items: []EntryItem{{ID: ask.Item, Ask: &ask}}}
	var rec []ItemReceipt
	if n.w.whole(end) {
		a := n.w.Enqueue(end, e)
		rec = a.Items
		n.simulated(q, a.Simulated)
	} else {
		rec = n.receipts(1)
		n.w.enqueueEntry(end, e, rec)
	}
	n.noteQueued(q, e.Items, rec)
	queued := rec[0].Fate == Queued
	if n.hooks.sent != nil {
		n.hooks.sent(q, []AskItem{ask})
	}
	return queued
}

// probeWritten is the first write of our probe of index i of g to p, at at (filter_entry's
// probe_sent): its promise starts then and lasts DEFER_WINDOW, and the duty waits until the later of
// its end and the duty's own time.
func (n *Node[P]) probeWritten(p P, g GroupID, i uint32, at time.Time) {
	pr := n.probes[g]
	if pr == nil || pr.index != i || pr.asked != p || pr.sent || pr.verdict {
		return
	}
	pr.sent = true
	w := n.deferWindow()
	if n.promises.Open(g, i, p, at) {
		n.after(TimerProbe, max(0, w-n.now.Sub(at)), func() { n.promiseDue(g, i, p, at) })
	}
	due := at.Add(w)
	if s := n.m.Lookup(g); s != nil && s.ReconsiderAt.After(due) {
		due = s.ReconsiderAt
	}
	n.m.Arm(n.env(), g, due)
}

// probeAnswer is probe_answer(g, i, p): p's copy of index i of g, accepted or a duplicate, is the
// claimant's own copy of the probed index, which passes the probe and keeps its promise.
func (n *Node[P]) probeAnswer(g GroupID, i uint32, p P) {
	pr := n.probes[g]
	if pr == nil || pr.index != i || pr.asked != p || pr.verdict {
		return
	}
	pr.passed = true
	n.settleProbe(g, pr, true)
	n.promises.CloseFrom(g, i, p)
	n.count(nrVerdictPassed)
}

// judgeProbe is the later duty's first step: the verdict on the claimant, once, if the probe is not
// settled yet. A probe written fails it, a fault of the claimant; one not written gets none. A write
// that ended before the duty, whose report the node has not taken yet, starts the probe's wait at
// its own time (probeWritten), and the verdict waits for that wait's end.
func (n *Node[P]) judgeProbe(g GroupID) {
	pr := n.probes[g]
	if pr == nil || pr.verdict {
		return
	}
	if end, up := n.ends[pr.asked]; up && !pr.sent {
		if at, ok := n.w.probeWrittenAt(end, g, pr.index); ok {
			n.probeWritten(pr.asked, g, pr.index, at)
			return
		}
	}
	n.settleProbe(g, pr, pr.sent)
	if pr.sent {
		n.fault(pr.asked, FaultProbeFailed)
	}
}

// settleProbe is settle_probe: the probe's verdict, once (judged true for a pass or a fail, false for
// none). Settled, the probed index no longer passes stop-pull, and a probe still queued is not
// written (probe_settled).
func (n *Node[P]) settleProbe(g GroupID, pr *nodeProbe[P], judged bool) {
	pr.verdict = true
	if !judged {
		pr.noVerdict = true
		n.count(nrProbeNoVerdict)
	}
	if end, up := n.ends[pr.asked]; up {
		n.w.probeWaits(end, g, pr.index, false)
		n.w.settleProbe(end, g, pr.index)
	}
	for _, d := range n.w.dropCellAsks(g, pr.index) { // pulled from nobody now (gated)
		if p, ok := n.endPeer[d.end]; ok {
			n.unqueue(p, d.ask)
		}
	}
}

// settleByProbe is reconsider's claims, after the view: a probe still waiting, whose write's report
// came after the duty's time, holds the duty until its wait ends (judgeProbe re-armed it); a probe
// whose index reached the node ends the duty (the claim held); a claim with no deferral yet starts
// the one deferral, and ends the duty if it made a probe.
func (n *Node[P]) settleByProbe(g GroupID) bool {
	if pr := n.probes[g]; pr != nil {
		if !pr.verdict {
			return true
		}
		if (nodeChunkEnv[P]{n}).Received(g, pr.index) {
			n.count(nrClaimVerified)
			return true
		}
		return false
	}
	return len(n.claimants(g)) > 0 && n.deferOnClaim(g)
}

// probesClose is claims_close(p): p's claims went with its holdings, and its promises with its
// connection. A probe of p not yet settled gets no verdict, and its duty returns to its own time, at
// once if that has passed.
func (n *Node[P]) probesClose(p P) {
	for _, g := range slices.Sorted(maps.Keys(n.probes)) {
		pr := n.probes[g]
		if pr.asked != p || pr.verdict {
			continue
		}
		n.settleProbe(g, pr, false)
		n.m.Arm(n.env(), g, laterOf(n.now, pr.dutyAt))
	}
}

// probeExempt says whether an ask of index i of g passes stop-pull: the probed index, until the probe
// is settled.
func (n *Node[P]) probeExempt(g GroupID, i uint32) bool {
	pr := n.probes[g]
	return pr != nil && pr.index == i && !pr.verdict
}

// probeWaiting is the claimant of our probe of index i of g while it waits: its promise stays open to
// any copy but the claimant's (probe_promise).
func (n *Node[P]) probeWaiting(g GroupID, i uint32) (P, bool) {
	if pr := n.probes[g]; pr != nil && pr.index == i && !pr.verdict {
		return pr.asked, true
	}
	var none P
	return none, false
}

// keepProbeCopy keeps p's copy c, under id mid, which came while another copy of mid was under
// validation: where c, in any group it projects into, is the probed cell of a probe of p still
// waiting, its acceptance is p's own copy (answerKept). Without a probe it costs nothing.
func (n *Node[P]) keepProbeCopy(p P, c Chunk, mid string) {
	if len(n.probes) == 0 {
		return
	}
	for _, x := range (nodeChunkEnv[P]{n}).Project(c) {
		if pr := n.probes[x.Group]; pr != nil && pr.index == x.Index && pr.asked == p && !pr.verdict {
			pr.keptID = mid
		}
	}
}

// answerKept is the acceptance of c, under id mid: a claimant's copy of mid kept meanwhile
// (keepProbeCopy) answers its probe.
func (n *Node[P]) answerKept(c Chunk, mid string) {
	if len(n.probes) == 0 || !n.ids[mid].stored {
		return
	}
	for _, x := range (nodeChunkEnv[P]{n}).Project(c) {
		if pr := n.probes[x.Group]; pr != nil && pr.keptID == mid {
			n.probeAnswer(x.Group, x.Index, pr.asked)
		}
	}
}

// noteAsked records an ask of index i of g queued to p, while ServeLimit or KeepAsked is set: a
// claimant's allowance counts the distinct indices asked of it, and Asked reads them.
func (n *Node[P]) noteAsked(p P, g GroupID, i uint32) {
	if n.cfg.ServeLimit <= 0 && !n.cfg.KeepAsked {
		return
	}
	if n.askedOf == nil {
		n.askedOf = map[GroupID]map[P]*Bits{}
	}
	byPeer := n.askedOf[g]
	if byPeer == nil {
		byPeer = map[P]*Bits{}
		n.askedOf[g] = byPeer
	}
	b := byPeer[p]
	if b == nil {
		b = &Bits{}
		byPeer[p] = b
	}
	b.Set(i)
}

// forgetProbe drops g's probe and asks counted, at its expiry, our answered and kept probes of it as
// the claimant, and its probe marks at the writer.
func (n *Node[P]) forgetProbe(g GroupID) {
	delete(n.probes, g)
	delete(n.askedOf, g)
	delete(n.probeServed, g)
	delete(n.keptProbes, g)
	n.w.forgetProbes(g)
}

// laterOf is the later of a and b.
func laterOf(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}
