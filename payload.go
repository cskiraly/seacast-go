package seacast

import "time"

// What this version runs for the payload alone. The node's own relations are the payload's: it
// sends the payload's JOIN when a link comes up and keeps the payload's relations at each
// heartbeat, with one family and, at M = 1, one colour. The same defaults sit in the node's
// environments of the shared rules: nodeRelEnv's OurJoin (interest ALL), FamiliesWithDuty (family
// 0) and Covers, and nodeGossipEnv's Eligible (the payload's mesh). A type of more families, such
// as the columns, needs its own JOIN and relations per type before the node keeps them itself.

// joinLink sends the node's JOIN for the payload to p.
func (n *Node[P]) joinLink(p P) {
	n.rel.SendJoin(n.relEnv(), p, n.relEnv().OurJoin(TypePayload))
}

// upkeep is the relations' upkeep for the payload at a heartbeat (§4.1's maintain_relations).
func (n *Node[P]) upkeep(now time.Time) {
	n.now = now
	n.rel.MaintainRelations(n.relEnv(), TypePayload)
}
