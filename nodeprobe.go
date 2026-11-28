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
// of an index the node lacks, marked, which passes stop-pull. Its promise runs DEFER_WINDOW from its
// write, and only the claimant's own copy keeps it: a broken one parks the claimant in the group.
// The verdict is the later duty's first step: the claimant's own copy passes it, a probe written and
// not answered fails it (a fault), and a probe not written gets none. A claim that held, whose
// probed index reached the node, ends the duty.
//
// As in the gossipsub binding, the probe's promise is a timer of its own, the probed index passes
// stop-pull until the group expires or the claimant's connection closes before the due, and a group
// whose claimants have no allowance left is not deferred.

// nodeProbe is a group's deferral on a claim: the index probed and the claimant asked.
type nodeProbe[P cmp.Ordered] struct {
	index uint32
	asked P
	// at is when it was asked, which names its due; dutyAt is the duty's own time at the deferral,
	// to which a probe with no verdict returns.
	at, dutyAt time.Time
	// sent: written (probe_sent). own: the claimant's own copy came (probe_answer). verdict: settled,
	// at the later duty or with none; noVerdict: settled with none. judged: its promise came due.
	// cancelled: the claimant's connection closed before the due.
	sent, own, verdict, noVerdict, judged, cancelled bool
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
	if s == nil || s.ReconsiderAt.IsZero() || s.State != Complete || n.probes[g] != nil {
		return
	}
	if m := n.mine[g]; m != nil && m.Bits.Count() >= n.indexCount(g) {
		return
	}
	n.deferOnClaim(g)
}

// deferOnClaim is defer_on_claim(g): an index the node lacks, drawn, asked of a claimant drawn among
// the connected ones with allowance left (the node's own asks of it against ServeLimit). The duty
// moves to DEFER_WINDOW after, at the earliest; a probe its queue refuses gets no verdict, and the
// duty returns to its own time. With no index or no such claimant there is no probe, and the duty
// goes on as armed. It says whether it made a probe.
func (n *Node[P]) deferOnClaim(g GroupID) bool {
	var lack []uint32
	for i := range n.indexCount(g) {
		if k := uint32(i); !n.mine.Held(g, k) { // lint:ignore uintcast -- an index below the group's count.
			lack = append(lack, k)
		}
	}
	var cands []P
	for _, q := range n.claimants(g) {
		if b := n.askedOf[g][q]; n.cfg.ServeLimit > 0 && b != nil && b.Count() >= n.cfg.ServeLimit {
			continue // its allowance is spent
		}
		cands = append(cands, q)
	}
	if len(lack) == 0 || len(cands) == 0 {
		n.count(nrProbeNone)
		return false
	}
	i := lack[n.draws.OfferDraw(len(lack))]
	q := cands[n.draws.OfferDraw(len(cands))]
	s := n.m.Group(g)
	pr := &nodeProbe[P]{index: i, asked: q, at: n.now, dutyAt: s.ReconsiderAt}
	if n.probes == nil {
		n.probes = map[GroupID]*nodeProbe[P]{}
	}
	n.probes[g] = pr
	end := n.ends[q]
	n.w.probeWaits(end, g, i, true) // our writer keeps it though another copy comes first
	n.noteAsked(q, g, i)
	queued := n.sendProbe(q, g, i)
	n.count(nrProbeAsked)
	if !queued {
		pr.verdict, pr.noVerdict = true, true
		n.count(nrProbeRefused)
		n.count(nrProbeNoVerdict)
		n.w.probeWaits(end, g, i, false)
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
// took it.
func (n *Node[P]) sendProbe(q P, g GroupID, i uint32) bool {
	ask := AskItem{Item: n.item(), Ask: WireAsk{ByIndex: true, Cell: Projection{Group: g, Index: i},
		Flags: WantFlags{Probe: true}}, Purpose: AskWant}
	end := n.ends[q]
	e := Entry{ID: n.entry(), Lane: LaneNormal, Items: []EntryItem{{ID: ask.Item, Ask: &ask}}}
	var queued bool
	if n.w.whole(end) {
		queued = n.w.Enqueue(end, e).Items[0].Fate == Queued
	} else {
		rec := n.receipts(1)
		n.w.enqueueEntry(end, e, rec)
		queued = rec[0].Fate == Queued
	}
	if n.hooks.sent != nil {
		n.hooks.sent(q, []AskItem{ask})
	}
	return queued
}

// probeWritten is the write of our probe of index i of g to p (filter_entry's probe_sent): its
// promise runs DEFER_WINDOW from now, and the duty waits until the later of that and its own time.
func (n *Node[P]) probeWritten(p P, g GroupID, i uint32) {
	pr := n.probes[g]
	if pr == nil || pr.index != i || pr.asked != p || pr.sent || pr.verdict || pr.cancelled {
		return
	}
	pr.sent = true
	at := pr.at
	n.after(TimerProbe, n.deferWindow(), func() { n.probeDue(g, p, at) })
	due := n.now.Add(n.deferWindow())
	if s := n.m.Lookup(g); s != nil && s.ReconsiderAt.After(due) {
		due = s.ReconsiderAt
	}
	n.m.Arm(n.env(), g, due)
}

// probeDue is the probe's promise at DEFER_WINDOW: it counts whether the node holds the probed index
// from anyone, and without the claimant's own copy the claimant is parked in the group, as for a
// broken promise. A probe gone, another probe, or a claimant whose connection closed meanwhile is
// charged nothing.
func (n *Node[P]) probeDue(g GroupID, p P, at time.Time) {
	pr := n.probes[g]
	if pr == nil || pr.asked != p || !pr.at.Equal(at) || pr.cancelled {
		return
	}
	if _, up := n.ends[p]; !up {
		return
	}
	pr.judged = true
	if (nodeChunkEnv[P]{n}).Received(g, pr.index) {
		n.count(nrProbeAnswered)
	} else {
		n.count(nrProbeBroken)
	}
	if !pr.own {
		n.promises.Park(p, g, n.now.Add(n.cfg.ParkTTL))
	}
}

// probeAnswer is probe_answer(g, i, p): p's copy of index i of g, accepted or a duplicate, is the
// claimant's own copy of the probed index.
func (n *Node[P]) probeAnswer(g GroupID, i uint32, p P) {
	pr := n.probes[g]
	if pr == nil || pr.index != i || pr.asked != p || pr.own || pr.verdict || pr.cancelled {
		return
	}
	pr.own = true
	n.count(nrProbeOwnCopy)
	if end, up := n.ends[p]; up {
		n.w.probeWaits(end, g, i, false)
	}
}

// judgeProbe is the later duty's first step: the verdict on the claimant, once. Its own copy passes
// it; a probe written and not answered fails it, a fault of the claimant; a probe not written and
// not answered gets none. Settled, the probe still queued is not written (probe_settled).
func (n *Node[P]) judgeProbe(g GroupID) {
	pr := n.probes[g]
	if pr == nil || pr.cancelled || pr.verdict {
		return
	}
	pr.verdict = true
	if end, up := n.ends[pr.asked]; up {
		n.w.probeWaits(end, g, pr.index, false)
		n.w.settleProbe(end, g, pr.index)
	}
	switch {
	case !pr.sent && !pr.own:
		pr.noVerdict = true
		n.count(nrProbeNoVerdict)
	case pr.own:
		n.count(nrVerdictPassed)
	default:
		n.fault(pr.asked, FaultProbeFailed)
	}
}

// settleByProbe is reconsider's claims, after the view: a probe whose index reached the node ends the
// duty (the claim held); a claim with no deferral yet starts the one deferral, and ends the duty if
// it made a probe.
func (n *Node[P]) settleByProbe(g GroupID) bool {
	if pr := n.probes[g]; pr != nil {
		if (nodeChunkEnv[P]{n}).Received(g, pr.index) {
			n.count(nrClaimVerified)
			return true
		}
		return false
	}
	return len(n.claimants(g)) > 0 && n.deferOnClaim(g)
}

// probesClose is claims_close(p), with the probe's promise: p's claims went with its holdings. A probe
// of p whose promise had not come due is cancelled, so nothing is charged, and its exemption goes. A
// probe of p with no verdict yet, and not passed by p's own copy, gets none, and its duty returns to
// its own time, at once if that has passed.
func (n *Node[P]) probesClose(p P) {
	for _, g := range slices.Sorted(maps.Keys(n.probes)) {
		pr := n.probes[g]
		if pr.asked != p {
			continue
		}
		if !pr.cancelled && !pr.judged {
			pr.cancelled = true
			n.count(nrProbeCancelled)
		}
		if pr.verdict || pr.own {
			continue
		}
		pr.verdict, pr.noVerdict = true, true
		n.count(nrProbeNoVerdict)
		n.m.Arm(n.env(), g, laterOf(n.now, pr.dutyAt))
	}
}

// probeExempt says whether an ask of index i of g passes stop-pull: the probed index, until the
// group expires or the probe is cancelled.
func (n *Node[P]) probeExempt(g GroupID, i uint32) bool {
	pr := n.probes[g]
	return pr != nil && pr.index == i && !pr.cancelled
}

// noteAsked records an ask of index i of g queued to p, while ServeLimit is set: a claimant's
// allowance counts the distinct indices asked of it.
func (n *Node[P]) noteAsked(p P, g GroupID, i uint32) {
	if n.cfg.ServeLimit <= 0 {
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

// forgetProbe drops g's probe and asks counted, at its expiry, and its probe marks at the writer.
func (n *Node[P]) forgetProbe(g GroupID) {
	delete(n.probes, g)
	delete(n.askedOf, g)
	n.w.forgetProbes(g)
}

// laterOf is the later of a and b.
func laterOf(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}
