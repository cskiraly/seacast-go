package seacast

// --- The node's state ---

// scope is suppression_scope (§4.2): the links that may push g's family to the node: the host's
// on a host mesh. Without relations, every link may.
func (n *Node[P]) scope(g GroupID) []P {
	if n.mesh != nil {
		return n.mesh.Scope(g)
	}
	if n.cfg.Relations { // g's family and, at M = 1, its one colour
		return n.rel.inPushers(g.Type(), n.family(g), 0)
	}
	return n.links
}

// joined says whether the link to p has joined type t: p's JOIN received, and ours sent and admitted
// to the queue, not owed (§4.1's joined). Without the node's relations no link sends a JOIN. On a
// host's mesh a link has joined t while p subscribes to a topic of t (Subscribed), as a gossipsub
// link to a topic both ends subscribe to. Without either, every link counts as joined to LoneType,
// the payload unless set.
func (n *Node[P]) joined(p P, t TypeID) bool {
	if n.cfg.Relations {
		return n.rel.Joined(p, t) && n.w.Joined(n.ends[p], t)
	}
	if n.mesh != nil {
		for _, j := range n.subs[p] {
			if j.ObjectType == t {
				return true
			}
		}
		if n.cfg.JoinedByLink {
			_, linked := n.ends[p]
			return linked && (n.linkJoins == nil || n.linkJoins.JoinedByLink(t))
		}
		return false
	}
	return t == n.cfg.LoneType
}

// hold stores c and claims it: the source's own chunks.
func (n *Node[P]) hold(c Chunk) {
	n.keep(c)
	n.claim(c.Group, c.Index)
}

// keep stores c under its index and records its id as stored: seen, and a copy of it acknowledged.
func (n *Node[P]) keep(c Chunk) { n.keepAt(c.Group, c.Index, c) }

// keepAt is keep with c stored as chunk i of g: a group it projects into (R4).
func (n *Node[P]) keepAt(g GroupID, i uint32, c Chunk) {
	n.storeAt(g, i, c)
	mid := n.host.ChunkID(c)
	n.ids[mid] = idRec{group: c.Group, stored: true}
	if n.seen != nil {
		n.seen.MarkSeen(mid)
	}
}

// storeAt stores c as chunk i of g and records nothing of its id: a chunk the node rebuilt, which
// decode_group stores without mark_seen (seacast.md §4.6's options), so that a copy of it another
// node pushes is validated and forwarded on the node's other axes.
func (n *Node[P]) storeAt(g GroupID, i uint32, c Chunk) {
	if n.store != nil {
		n.store.Put(g, i, c)
		return
	}
	if n.chunks[g] == nil {
		n.chunks[g] = map[uint32]Chunk{}
	}
	n.chunks[g][i] = c
}

// chunk is chunk i of g, if the node stores it.
func (n *Node[P]) chunk(g GroupID, i uint32) (Chunk, bool) {
	if n.store != nil {
		return n.store.Get(g, i)
	}
	c, ok := n.chunks[g][i]
	return c, ok
}

// claim sets index i of g in the node's holding, and says whether it was not there yet. The writer
// learns it, so a queued ask for it goes.
func (n *Node[P]) claim(g GroupID, i uint32) bool {
	e := n.mine[g]
	if e == nil {
		e = &Holding{}
		n.mine[g] = e
		if n.ages() {
			n.armBeat() // the holding ages at each heartbeat
		}
	}
	e.TTL = n.cfg.HoldTTL
	if e.Bits.Has(i) {
		return false
	}
	e.Bits.Set(i)
	n.w.noteHeld(g, i)
	return true
}

// idRec is the node's record of a chunk id: the group of its chunk, and whether a chunk was stored
// under it (seacast-lite.md §8.1: ids are kept per group). The expiry of the chunk's group ends a
// record with nothing stored; a stored id goes with the group that stores the chunk (forgetIDs). An
// id seen and not stored is one rejected, or an accepted copy the node did not store: a second id of
// an index it holds, or a chunk of a group it dropped.
type idRec struct {
	group            GroupID
	stored, rejected bool
}

// isSeen and markSeen are the seen cache: the host's where it keeps one, and the node's own record
// always.
func (n *Node[P]) isSeen(mid string) bool {
	if _, ok := n.ids[mid]; ok {
		return true
	}
	return n.seen != nil && n.seen.Seen(mid)
}

// markSeen records mid, an id of a chunk of g, as seen; a record of it already, stored or not, stays.
func (n *Node[P]) markSeen(g GroupID, mid string) {
	if _, ok := n.ids[mid]; !ok {
		n.ids[mid] = idRec{group: g}
	}
	if n.seen != nil {
		n.seen.MarkSeen(mid)
	}
}

// markRejected records mid, an id of a chunk of g, as seen and rejected.
func (n *Node[P]) markRejected(g GroupID, mid string) {
	n.markSeen(g, mid)
	r := n.ids[mid]
	r.rejected = true
	n.ids[mid] = r
}

// ackable says whether a later copy of mid may be acknowledged: its id was stored, or with
// AckByHolding it was not rejected.
func (n *Node[P]) ackable(mid string) bool {
	r := n.ids[mid]
	if n.cfg.AckByHolding {
		return !r.rejected
	}
	return r.stored
}

// objectType is g's type; ok is false for a type the node doesn't run.
func (n *Node[P]) objectType(g GroupID) (ObjectType, bool) {
	return n.reg.Type(g.Type())
}

// dutyFor is the node's duty on type t (duty_for).
func (n *Node[P]) dutyFor(t TypeID) Duty {
	if d, ok := n.cfg.Duties[t]; ok {
		return d
	}
	return n.cfg.Duty
}

// family is g's family: its type's Families, else 0.
func (n *Node[P]) family(g GroupID) FamilyID {
	if t, ok := n.objectType(g); ok {
		if f, ok := t.(Families); ok {
			return f.Family(g)
		}
	}
	return 0
}

// rNode is type t's R_NODE: RNodes's where it names t, else RNode.
func (n *Node[P]) rNode(t TypeID) int {
	if r, ok := n.cfg.RNodes[t]; ok {
		return r
	}
	return n.cfg.RNode
}

// invalid says whether the node dropped g: its decode failed (drop_group).
func (n *Node[P]) invalid(g GroupID) bool {
	s := n.m.Lookup(g)
	return s != nil && s.State == groupInvalid
}

// indexCount is g's index count, 0 for a type the node doesn't run.
func (n *Node[P]) indexCount(g GroupID) int {
	if t, ok := n.objectType(g); ok {
		return t.IndexCount(g)
	}
	return 0
}

// authenticable says whether g's gate is open.
func (n *Node[P]) authenticable(g GroupID) bool {
	t, ok := n.objectType(g)
	return ok && t.Authenticable(g)
}

// fault is a Fault against p, for its score.
func (n *Node[P]) fault(p P, f Fault) {
	n.host.Event(NodeEvent{Kind: EventFault, End: n.ends[p], Fault: f})
}

// count is a rule applied, for a test's count.
func (n *Node[P]) count(r nodeRule) {
	if n.hooks.rule != nil {
		n.hooks.rule(r)
	}
	if n.cfg.Counted != nil {
		n.cfg.Counted(r)
	}
}
