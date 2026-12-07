package seacast

import (
	"cmp"
	"time"
)

// The host's mesh: a binding whose host keeps the relations, as gossipsub's router keeps its mesh
// (seacast.md §4.1, "On gossipsub's wires"). A peer's JOIN to a type is its subscription to one of the
// type's topics, which the host commits and reports (Subscribed); the relations are the host's mesh,
// which the node reads through Mesh and doesn't mirror; and an open outside a frame is reported as
// it happens (RelationOpened).

// Mesh is an optional authority: the host's mesh, where the host keeps the relations. A host that
// implements it is the relations' keeper, and the node reads each answer when it needs it.
type Mesh[P cmp.Ordered] interface {
	// Scope is suppression_scope(g): the peers that may push g's chunks to the node, whom its
	// holding of g goes to. On gossipsub's wires, the mesh of g's topic.
	Scope(g GroupID) []P
	// Pool is the peers the node may push chunk q.Index of q.Group to, in the host's order: the
	// source's pool where q.Source, the source_pool its offers go to where q.Offer as well, the
	// repair targets where q.Repair, else the push relation's out-pushees.
	Pool(q PushQuery) []P
	// Eligible is the peers the node's gossip of type t may go to: linked, joined and outside the
	// relations.
	Eligible(t TypeID) []P
}

// GossipTargets is an optional authority: the groups a peer the heartbeat's gossip may draw can be
// offered. On gossipsub's wires a group's chunks travel on one topic, and a peer is offered the group
// only where it is eligible on that topic (joined, outside the topic's mesh and fanout), as gossipsub
// builds a peer's IHAVEs from the topics it is eligible on. A peer that can be offered none of the
// gossip's groups is not drawn. Without it, a peer drawn is offered every group.
type GossipTargets[P cmp.Ordered] interface {
	GossipTo(p P, g GroupID) bool
}

// LinkJoins is an optional authority, read under Config.JoinedByLink: whether a linked peer that sent
// no JOIN for type t counts as joined. On gossipsub's wires such a peer is one that subscribed to none
// of t's topics, read as (DECLARED, NONE) where the node serves t, and not a link of a node that only
// samples t (seacast-bindings.md §6). Without it, every link counts as joined under JoinedByLink.
type LinkJoins interface {
	JoinedByLink(t TypeID) bool
}

// PushQuery names a push the node chooses peers for: chunk Index of Group, the node's own (Source)
// or one it relays.
type PushQuery struct {
	Group  GroupID
	Index  uint32
	Source bool
	// Repair: the peers the node may push its rebuilt chunks of Group to (push_rebuilt's REPAIR_TO).
	Repair bool
	// Offer, with Source: the source_pool (seacast.md §4.7) that the source offers chunk Index to at
	// its acknowledgement, and whose peers a push the queue refuses owes the offer to. A host whose
	// source pushes and offers to the same peers answers it as Source alone.
	Offer bool
}

// MeshBeyond is an optional part of a Mesh: the peers pushed chunk q.Index of q.Group beyond the
// push budget, whatever they hold, as gossipsub pushes every message to the direct and floodsub
// peers of its topic.
type MeshBeyond[P cmp.Ordered] interface {
	Beyond(q PushQuery) []P
}

// beyond is the host's peers beyond the push budget for q (MeshBeyond), none without them.
func (n *Node[P]) beyond(q PushQuery) []P {
	if b, ok := n.mesh.(MeshBeyond[P]); ok {
		return b.Beyond(q)
	}
	return nil
}

// Subscription is a subscription the host committed on a link: the peer's subscription to Topic,
// with its effective JOIN while On.
type Subscription struct {
	Topic Topic
	On    bool
	Join  Join
}

// RelationKey names a relation: a topic and its type, with the family and colour.
type RelationKey struct {
	Topic  Topic
	Type   TypeID
	Family FamilyID
	Colour Colour
}

// OpenCause is why the host's mesh opened a relation outside an incoming frame.
type OpenCause uint8

const (
	// OpenJoined: the node's own subscription, whose GRAFTs put the peers in the relation at once.
	OpenJoined OpenCause = iota + 1
	// OpenHeartbeat: the host's heartbeat sent a GRAFT, which put the peer in the relation at once.
	OpenHeartbeat
)

// Subscribed is a subscription the host committed on l: the peer's JOIN to the topic's type, while
// it is on. Its interest is what the node's pushes of the type follow on a host mesh (interest).
func (n *Node[P]) Subscribed(now time.Time, l Link, sub Subscription) {
	n.now = now
	p, ok := n.endPeer[l.end]
	if !ok {
		return
	}
	n.count(nrSubscribed)
	if !sub.On {
		delete(n.subs[p], sub.Topic)
		return
	}
	if n.subs[p] == nil {
		n.subs[p] = map[Topic]Join{}
	}
	n.subs[p][sub.Topic] = sub.Join
}

// RelationOpened is a relation the host's mesh opened with l's peer outside an incoming frame. The
// node keeps no relation of its own on a host mesh: Mesh answers who is related, so the open
// changes nothing the node records. With JoinPush, the peer is announced what the node stores of
// the relation's type (join_push).
func (n *Node[P]) RelationOpened(now time.Time, l Link, rel RelationKey, _ OpenCause) {
	n.now = now
	p, ok := n.endPeer[l.end]
	if !ok {
		return
	}
	n.count(nrRelationOpened)
	n.meshJoinPush(p, rel.Type, rel.Family)
}

// meshJoinPush is join_push at a relation the host's mesh opened with p for family fam of type t:
// with JoinPush, what the node stores of the family is announced to p. On gossipsub's wires a
// relation has one colour.
func (n *Node[P]) meshJoinPush(p P, t TypeID, fam FamilyID) {
	if n.cfg.JoinPush {
		nodeRelEnv[P]{n}.Announce(p, t, fam, 0)
	}
}

// interest is interest_of_peer(p, g) for the node's pushes (nil: all of it). Without a host mesh it
// follows p's kept JOIN of g's type (relationscustody.go's peerCovers): all of g where the JOIN covers
// g's family (ALL, DERIVED with the family in p's custody, or no JOIN kept), none otherwise. On a host
// mesh, a peer's JOIN is its subscription: ALL while it subscribes to a topic of g's type with
// interest ALL, and none otherwise, as for a peer with no subscription, which counts as (DECLARED,
// NONE) and is pushed nothing.
func (n *Node[P]) interest(p P, g GroupID) *Bits {
	if n.mesh == nil {
		if n.peerCovers(p, g.Type(), n.family(g)) {
			return nil
		}
		return &Bits{}
	}
	for _, j := range n.subs[p] {
		if j.ObjectType == g.Type() && j.Interest == InterestAll {
			return nil
		}
	}
	return &Bits{}
}

// wantsPush says whether chunk i of g is within p's interest.
func (n *Node[P]) wantsPush(p P, g GroupID, i uint32) bool {
	b := n.interest(p, g)
	return b == nil || b.Has(i)
}

// pool is the peers the node may push chunk i of g to: the host's Pool on a host mesh, else
// fallback.
func (n *Node[P]) pool(g GroupID, i uint32, source bool, fallback []P) []P {
	if n.mesh != nil {
		return n.mesh.Pool(PushQuery{Group: g, Index: i, Source: source})
	}
	return fallback
}

// sourcePool is seacast.md §4.7's source_pool for chunk i of g: the host's on a host mesh; with the
// node's own relations, its out-pushees of g's family and, at M = 1, its one colour, or every link
// when it has none; else every link. SourcePoolLinks makes it every link with relations
// too.
func (n *Node[P]) sourcePool(g GroupID, i uint32) []P {
	if n.mesh != nil {
		return n.mesh.Pool(PushQuery{Group: g, Index: i, Source: true, Offer: true})
	}
	if n.cfg.Relations && !n.cfg.SourcePoolLinks {
		if out := n.rel.outPushees(g.Type(), n.family(g), 0); len(out) > 0 {
			return out
		}
	}
	return n.links
}
