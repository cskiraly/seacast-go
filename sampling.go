package seacast

import "time"

// What only sampling needs, in this version. SEACAST's node runs broadcast and sampling with one
// state machine: probes, gates, serving, retries, relations and the writer are shared, and the
// payload uses the claim probes too. What sampling alone adds today is small, and is here: a type's
// projection of a chunk into the groups it fills (R4, a cell into its row and its column), and the
// gates that a block header opens for a block's cell groups. A cell's bytes and its header are
// package wire's (wire.IDCell and the cell chunk's encoding).
//
// Most of sampling is specified and not yet implemented: coverage, routed requests and the repair
// sample after a verified claim (seacast.md §4.10, §4.6). Standing requests are the node's
// (onwantstanding.go). When it lands, the policy
// that reads only its inputs (which peers cover which cells, which request goes where) is meant for
// a package of its own, internal/sampling, with the node keeping what shares its state.

// Projector is an optional part of an ObjectType: project (R4), every group and index a chunk of
// the type fills, its own among them. A chunk of a type without it fills its own group at its own
// index.
type Projector interface {
	Project(c Chunk) []Projection
}

// projector is c's type's project, if it has one.
func (n *Node[P]) projector(c Chunk) (Projector, bool) {
	t, ok := n.objectType(c.Group)
	if !ok {
		return nil, false
	}
	pr, ok := t.(Projector)
	return pr, ok
}

// Project is c's type's project, or its own group and index for a type without one.
func (e nodeChunkEnv[P]) Project(c Chunk) []Projection {
	if pr, ok := e.n.projector(c); ok {
		return pr.Project(c)
	}
	return []Projection{{c.Group, c.Index}}
}

// HeaderValidated is on_header_validated for root (seacast.md §4.2): the gates of root's cell
// groups open, those the registry now finds authenticable, and the header commits each of them.
// First, what named an index beyond a group's count goes (drop_beyond), as the gossipsub binding
// does before it opens the gates. The kept copies go as at BlockInstalled; the groups whose ledger
// is retried are root's offered or tied ones, whose ties the release turns into offers.
func (n *Node[P]) HeaderValidated(now time.Time, root [32]byte) GateWork[P] {
	n.now = now
	n.count(nrGate)
	gate := func(g GroupID) bool { return g.Type() != TypePayload && g.Key() == root && n.authenticable(g) }
	groups := n.gateGroups(root, gate)
	for _, g := range groups {
		n.dropBeyond(g)
		delete(n.met, g)
	}
	return n.openGate(root, gate, gate, groups, false)
}
