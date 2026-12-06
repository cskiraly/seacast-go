package seacast

import (
	"slices"
	"time"
)

// The node's own relations are kept per type (relTypes): it sends a JOIN for each type when a link
// comes up and keeps each type's relations at each heartbeat, per family it has duty in and, at
// M = 1, one colour. A type without Custody has one family, 0, and is JOINed with interest ALL; a
// type with Custody, such as the columns, is JOINed as DERIVED where the node custodies some of its
// families, and its relations are kept in those (custody.go).

// relTypes is the types whose relations the node keeps: each type its registry runs when it runs
// more than one, and otherwise the payload, as before the node kept relations per type, or the lone
// type of a node without relations (Config.LoneType).
func (n *Node[P]) relTypes() []TypeID {
	if len(n.types) > 1 {
		return n.types
	}
	return []TypeID{n.cfg.LoneType}
}

// joinLink sends p the node's JOIN for each of its types (§4.1's send_join).
func (n *Node[P]) joinLink(p P) {
	for _, t := range n.relTypes() {
		n.rel.SendJoin(n.relEnv(), p, n.relEnv().OurJoin(t))
	}
}

// upkeep is the relations' upkeep for each of the node's types at a heartbeat (§4.1's
// maintain_relations).
func (n *Node[P]) upkeep(now time.Time) {
	n.now = now
	for _, t := range n.relTypes() {
		n.rel.MaintainRelations(n.relEnv(), t)
	}
}

// gossipEligible reports whether the heartbeat's gossip may offer p group g: p is linked and joined
// on g's type, and outside the node's relations of g's family; without relations, every link of a
// node that doesn't forward the type and none of one that does, which pushes to each.
func (n *Node[P]) gossipEligible(p P, g GroupID) bool {
	return n.gossipEligibleIn(p, g.Type(), n.family(g))
}

// gossipEligibleIn is gossipEligible for a group of type t and family fam.
func (n *Node[P]) gossipEligibleIn(p P, t TypeID, fam FamilyID) bool {
	if !n.joined(p, t) {
		return false
	}
	switch {
	case n.cfg.Relations: // at M = 1, the family's one colour
		return !slices.Contains(n.rel.OutPushees(t, fam, 0), p) && !slices.Contains(n.rel.InPushers(t, fam, 0), p)
	case n.dutyFor(t) == DutyForward:
		return false
	}
	return true
}

// gossipEligibleType says whether p may be offered some group of type t: for a type with Custody
// and the node's own relations, p joined on t (each group's family is decided by GossipTo); for any
// other type, its family 0's gossipEligibleIn.
func (n *Node[P]) gossipEligibleType(p P, t TypeID) bool {
	if _, ok := n.custodyOf(t); ok && n.cfg.Relations {
		return n.joined(p, t)
	}
	return n.gossipEligibleIn(p, t, 0)
}
