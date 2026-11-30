package seacast

import (
	"slices"
	"time"
)

// The node's own relations are kept per type (relTypes): it sends a JOIN for each type when a link
// comes up and keeps each type's relations at each heartbeat, with one family and, at M = 1, one
// colour per type. The same defaults sit in the node's environments of the shared rules: nodeRelEnv's
// OurJoin (interest ALL), FamiliesWithDuty (family 0) and Covers, and nodeGossipEnv's Eligible. A
// type of more families, such as the columns, needs its families' duties before the node keeps
// their relations itself.

// relTypes is the types whose relations the node keeps: each type its registry runs when it runs
// more than one, and otherwise the payload, as before the node kept relations per type.
func (n *Node[P]) relTypes() []TypeID {
	if len(n.types) > 1 {
		return n.types
	}
	return []TypeID{TypePayload}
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

// gossipEligible reports whether the heartbeat's gossip may offer p a group of type t: p is linked
// and joined on t, and outside the node's relations of t; without relations, every link of a node
// that doesn't forward t and none of one that does, which pushes to each.
func (n *Node[P]) gossipEligible(p P, t TypeID) bool {
	if !n.joined(p, t) {
		return false
	}
	switch {
	case n.cfg.Relations: // the type's one family and, at M = 1, its one colour
		return !slices.Contains(n.rel.OutPushees(t, 0, 0), p) && !slices.Contains(n.rel.InPushers(t, 0, 0), p)
	case n.dutyFor(t) == DutyForward:
		return false
	}
	return true
}
