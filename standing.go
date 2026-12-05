package seacast

import (
	"maps"
	"slices"
)

// Standing requests (seacast.md §4.5's on_want and serve_standing, §4.10): an ask of a chunk the
// node lacks, marked standing or from a DECLARED asker, is kept and answered when the chunk is
// stored. The node routes no request, so none is a routed one, and a DECLARED asker's WANT doesn't
// add to its interest (want_p). SERVE_BUDGET is not applied.

// missing is on_want's branch for p's ask of index i of g, which the node lacks. p's probe of our
// claim, the first of p's for g, is kept (probe_waiting) in place of p's standing request of the
// index. Otherwise the ask is kept as a standing request when it is marked standing or p is
// DECLARED for g's type, unless p's kept probe of g is of that index.
func (n *Node[P]) missing(p P, g GroupID, i uint32, flagged, standing bool) {
	if flagged && n.keepProbeInPlace(p, g, i) {
		return
	}
	if j, kept := n.keptProbes[g][p]; kept && j == i {
		return
	}
	if standing || n.declared(p, g) {
		n.stand(p, g, i)
	}
}

// keepProbeInPlace keeps p's probe of index i of g if it is p's first for g (probe_waiting), in
// place of p's standing request of the index, and says whether it kept it.
func (n *Node[P]) keepProbeInPlace(p P, g GroupID, i uint32) bool {
	if _, kept := n.keptProbes[g][p]; kept {
		return false
	}
	n.keepProbe(p, g, i)
	n.unstand(p, g, i)
	return true
}

// declared says whether p's interest in g is DECLARED: on a host mesh, p has no JOIN of g's type
// with interest ALL; without one, p's kept JOIN of the type says DECLARED. A DERIVED peer outside
// its custody is not DECLARED.
func (n *Node[P]) declared(p P, g GroupID) bool {
	if n.mesh != nil {
		return n.interest(p, g) != nil
	}
	j, ok := n.rel.JoinOf(p, g.Type())
	return ok && j.Interest == InterestDeclared
}

// stand keeps p's standing request of index i of g, once.
func (n *Node[P]) stand(p P, g GroupID, i uint32) {
	byIndex := n.standing[g]
	if slices.Contains(byIndex[i], p) {
		return
	}
	if byIndex == nil {
		if n.standing == nil {
			n.standing = map[GroupID]map[uint32][]P{}
		}
		byIndex = map[uint32][]P{}
		n.standing[g] = byIndex
	}
	byIndex[i] = append(byIndex[i], p)
	n.count(nrStandingKept)
}

// unstand drops p's standing request of index i of g.
func (n *Node[P]) unstand(p P, g GroupID, i uint32) {
	byIndex := n.standing[g]
	waiting := slices.DeleteFunc(byIndex[i], func(q P) bool { return q == p })
	switch {
	case len(waiting) > 0:
		byIndex[i] = waiting
	case byIndex != nil:
		delete(byIndex, i)
		if len(byIndex) == 0 {
			delete(n.standing, g)
		}
	}
}

// serveStanding is serve_standing(g, i): chunk i of g is stored, received, rebuilt or published, and
// each peer whose standing request waited for it is answered, in the order the requests came
// (serveStandingTo).
func (n *Node[P]) serveStanding(g GroupID, i uint32) {
	waiting := n.standing[g][i]
	if len(waiting) == 0 {
		return
	}
	for _, q := range slices.Clone(waiting) {
		n.serveStandingTo(q, g, i)
	}
}

// serveStandingOf answers p's standing requests whose chunks are stored: p's queue was just
// attached.
func (n *Node[P]) serveStandingOf(p P) {
	for _, g := range slices.Sorted(maps.Keys(n.standing)) {
		for _, i := range slices.Sorted(maps.Keys(n.standing[g])) {
			if slices.Contains(n.standing[g][i], p) {
				n.serveStandingTo(p, g, i)
			}
		}
	}
}

// serveStandingTo answers q's standing request of index i of g, if the node holds the chunk, once:
// not if q's holding names the index, q is at SERVE_LIMIT in g, its link is down, g was dropped, or
// the host's ServePolicy refuses the answer. While q's link is up and its end has no queue, the request stays:
// its answer would be dropped, not owed. The answer goes through respond: recorded as pushed, so
// that no offer follows it, and noted under every group the chunk fills (notePush), and owed by the
// writer if q's queue refuses it.
func (n *Node[P]) serveStandingTo(q P, g GroupID, i uint32) {
	c, ok := n.chunk(g, i)
	if !ok {
		return
	}
	end, up := n.ends[q]
	if up && !n.w.attached(end) {
		return
	}
	n.unstand(q, g, i)
	h := n.peers.Of(q, g)
	if !up || n.invalid(g) || h != nil && h.Bits.Has(i) || n.served.Limited(g, q, n.cfg.ServeLimit) ||
		!n.allowServe(end, c) {
		return
	}
	n.served.Note(g, q)
	n.count(nrStandingServed)
	n.notePush(q, c)
	n.respond(q, nil, []Chunk{c})
}

// standingClose drops p's standing requests and its places for groups not yet open: p's link
// closed.
func (n *Node[P]) standingClose(p P) {
	for g, byIndex := range n.standing {
		for i, waiting := range byIndex {
			if waiting = slices.DeleteFunc(waiting, func(q P) bool { return q == p }); len(waiting) > 0 {
				byIndex[i] = waiting
			} else {
				delete(byIndex, i)
			}
		}
		if len(byIndex) == 0 {
			delete(n.standing, g)
		}
	}
	delete(n.wantGroups, p)
}

// dropWantsBeyond is drop_wants_beyond(g) when g is made known, by its type's count; at its first
// chunk dropBeyond does it, and at its publication publish, by the chunks published.
func (n *Node[P]) dropWantsBeyond(g GroupID) {
	if c := n.indexCount(g); c > 0 {
		n.standBeyond(g, uint32(c)) // lint:ignore uintcast -- a group's index count.
	}
}

// standBeyond drops g's standing requests of an index at or past k.
func (n *Node[P]) standBeyond(g GroupID, k uint32) {
	byIndex := n.standing[g]
	maps.DeleteFunc(byIndex, func(i uint32, _ []P) bool { return i >= k })
	if byIndex != nil && len(byIndex) == 0 {
		delete(n.standing, g)
	}
}

// admittedGroup is admitted_group(p, g): whether a WANT of p's that names g is within WantGroupsPerPeer,
// the groups not yet open p's WANTs may name at a time. A group not open takes one of p's places,
// once; one past them is refused.
func (n *Node[P]) admittedGroup(p P, g GroupID) bool {
	limit := n.cfg.WantGroupsPerPeer
	if limit <= 0 || n.open[g] || n.mine[g] != nil {
		return true
	}
	places := n.wantGroups[p]
	if _, in := places[g]; in {
		return true
	}
	if len(places) >= limit {
		n.count(nrWantGroupRefused)
		return false
	}
	if places == nil {
		if n.wantGroups == nil {
			n.wantGroups = map[P]map[GroupID]struct{}{}
		}
		places = map[GroupID]struct{}{}
		n.wantGroups[p] = places
	}
	places[g] = struct{}{}
	return true
}

// releaseWantGroup frees every peer's place for g: g opened or expired.
func (n *Node[P]) releaseWantGroup(g GroupID) {
	for p, places := range n.wantGroups {
		delete(places, g)
		if len(places) == 0 {
			delete(n.wantGroups, p)
		}
	}
}
