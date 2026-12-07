package seacast

import (
	"maps"
	"slices"
)

// The claimant's side of the probe (seacast.md §4.6, R5): a peer's ask marked as a probe, of an index
// our holding claims, is answered whatever the peer's holding says, once per peer and group (the cap),
// and its answer passes the peer's writer's duplicate cancel once. A probe of an index we claim but
// have not stored, while we decode, is kept and answered when the cell is stored or rebuilt.

// claimsIndex says whether our holding of g claims index i: held, or any index while g decodes, as
// the holding's ClaimAll says (holdingOf).
func (n *Node[P]) claimsIndex(g GroupID, i uint32) bool {
	if n.mine.Held(g, i) {
		return true
	}
	s := n.m.Lookup(g)
	return s != nil && s.State == groupDecoding
}

// probeOfClaim is probe_of_claim: p's ask of index i of g, marked a probe, is its probe of our claim
// while we claim i and no marked ask of g from p was answered yet; a later one is a plain ask (the
// cap), as is one of another index while p's probe of g is kept (keepProbe).
func (n *Node[P]) probeOfClaim(p P, g GroupID, i uint32) bool {
	if j, kept := n.keptProbes[g][p]; kept && j != i {
		return false
	}
	return !n.probeServed[g][p] && n.claimsIndex(g, i)
}

// anyProbe says whether the frame's messages ms hold an ask marked a probe.
func anyProbe(ms []Message) bool {
	for _, m := range ms {
		if w, ok := m.(Want); ok && w.Probe {
			return true
		}
	}
	return false
}

// probedIn says whether the frame's messages ms hold an ask of index i of g marked a probe: a plain
// ask of the index in the same frame is that probe, if it would pass as one (on_want's probes).
func probedIn(ms []Message, g GroupID, i uint32) bool {
	for _, m := range ms {
		if w, ok := m.(Want); ok && w.Probe && w.Group == g && w.Bits.Has(i) {
			return true
		}
	}
	return false
}

// serveProbe is serve_probe: c answers p's probe of g. The cap for p's marked asks of g is taken,
// and the writer lets c past p's duplicate cancel once, by c's own cell.
func (n *Node[P]) serveProbe(p P, g GroupID, c Chunk) {
	if n.probeServed == nil {
		n.probeServed = map[GroupID]map[P]bool{}
	}
	if n.probeServed[g] == nil {
		n.probeServed[g] = map[P]bool{}
	}
	n.probeServed[g][p] = true
	if end, up := n.ends[p]; up {
		n.w.exemptAnswer(end, c.Group, c.Index)
	}
	n.count(nrProbeServed)
}

// keepProbe keeps p's probe of index i of g, which we claim and have not stored: we decode. The
// first per asker and group is kept; it is answered when the cell is stored or rebuilt
// (serveKeptProbes).
func (n *Node[P]) keepProbe(p P, g GroupID, i uint32) {
	if _, kept := n.keptProbes[g][p]; kept {
		return
	}
	if n.keptProbes == nil {
		n.keptProbes = map[GroupID]map[P]uint32{}
	}
	if n.keptProbes[g] == nil {
		n.keptProbes[g] = map[P]uint32{}
	}
	n.keptProbes[g][p] = i
	n.count(nrProbeKept)
}

// serveKeptProbes is serve_waiting_probe: chunk i of g is stored, received, rebuilt or published,
// and each probe kept for it is answered as a probe is, once, with its exemption, unless its asker's
// probe of g was answered meanwhile, the asker reached SERVE_LIMIT in g, its link is down, g was
// dropped, or the host's ServePolicy refuses the answer; while the asker's end has no queue, the
// probe stays kept (serveKept). The answer is noted as pushed under every group its chunk fills, and
// goes through respond, which owes it if the asker's queue refuses it.
func (n *Node[P]) serveKeptProbes(g GroupID, i uint32) {
	kept := n.keptProbes[g]
	if len(kept) == 0 {
		return
	}
	for _, q := range slices.Sorted(maps.Keys(kept)) {
		if kept[q] == i {
			n.serveKept(q, g, i)
		}
	}
}

// serveKeptOf answers p's kept probes whose cells are stored: p's queue was just attached.
func (n *Node[P]) serveKeptOf(p P) {
	if len(n.keptProbes) == 0 {
		return
	}
	for _, g := range slices.Sorted(maps.Keys(n.keptProbes)) {
		if i, kept := n.keptProbes[g][p]; kept {
			n.serveKept(p, g, i)
		}
	}
}

// serveKept answers q's probe of index i of g, kept until the cell was stored, if it is. While q's
// link is up and its end has no queue, the probe stays kept, its cap free: its answer would be
// dropped, not owed, and the asker would fault an honest claimant. It is answered at the attach.
func (n *Node[P]) serveKept(q P, g GroupID, i uint32) {
	c, ok := n.chunk(g, i)
	if !ok {
		return
	}
	end, up := n.ends[q]
	if up && !n.w.attached(end) {
		return
	}
	kept := n.keptProbes[g]
	delete(kept, q)
	if len(kept) == 0 {
		delete(n.keptProbes, g)
	}
	if !up || n.invalid(g) || n.probeServed[g][q] || n.served.Limited(g, q, n.cfg.ServeLimit) ||
		!n.allowServe(end, c) {
		return
	}
	n.served.Note(g, q)
	n.serveProbe(q, g, c)
	n.notePush(q, c) // under every group c fills, unlike an answer from on_want
	n.respond(q, nil, []Chunk{c})
}

// claimantClose drops p's answered and kept probes, at its link's close.
func (n *Node[P]) claimantClose(p P) {
	for g, byPeer := range n.probeServed {
		delete(byPeer, p)
		if len(byPeer) == 0 {
			delete(n.probeServed, g)
		}
	}
	for g, byPeer := range n.keptProbes {
		delete(byPeer, p)
		if len(byPeer) == 0 {
			delete(n.keptProbes, g)
		}
	}
}
