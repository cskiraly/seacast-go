package seacast

import (
	"cmp"
	"slices"
)

// The column's derived interest (seacast.md §1.1's column row, §1.2's DERIVED): a node that custodies
// some of a type's families JOINs it as (DERIVED, FORWARD) with its custody count, and both ends of
// the link compute the families it custodies from its node id and that count, with the type's
// custody function. Its interest in a group is every index when the group's family is among them and
// none otherwise; its relations are kept in those families only. A node that custodies every family
// JOINs with interest ALL. A node at count 0 JOINs with interest ALL too, unless the type is in
// Config.ZeroCustody: then it JOINs as DERIVED with count 0 and custodies no family. Either end reads
// a DERIVED count of 0 as no family, whatever the custody function returns for it, as
// get_custody_groups(node_id, 0) is empty. Sampling (DECLARED and its WANTs) is not built here.

// Custody is an optional part of an ObjectType with Families: the type's custody function,
// get_custody_groups(node_id, custody_count) for the column, and the number of its families. It is
// the one place that says which families a node custodies; the node derives interest, duty and
// cover from it.
type Custody interface {
	Custody(node NodeID, custodyCount uint64) []FamilyID
	FamilyCount() int
}

// NodeIDs is an optional part of the host: each peer's node id, and whether the host knows it.
// Without it, or where it doesn't know p's, a peer that JOINs a type as DERIVED counts as covering
// every family, as a peer with interest ALL does.
type NodeIDs[P cmp.Ordered] interface {
	NodeID(p P) (NodeID, bool)
}

// custodyKey names one node's custody of one type at one count.
type custodyKey struct {
	t     TypeID
	id    NodeID
	count uint64
}

// custodyOf is type t's Custody, where t has one and Families too.
func (n *Node[P]) custodyOf(t TypeID) (Custody, bool) {
	if n.reg == nil {
		return nil, false
	}
	ot, ok := n.reg.Type(t)
	if !ok {
		return nil, false
	}
	c, ok := ot.(Custody)
	if _, fams := ot.(Families); !ok || !fams {
		return nil, false
	}
	return c, true
}

// derivedCount is the custody count the node JOINs type t with as DERIVED: Config.CustodyCounts[t],
// where t has Custody and the count is above 0 and below the type's family count, or is 0 and t is in
// Config.ZeroCustody. Otherwise the node JOINs t with interest ALL.
func (n *Node[P]) derivedCount(t TypeID) (uint64, bool) {
	c, ok := n.custodyOf(t)
	if !ok {
		return 0, false
	}
	k := n.cfg.CustodyCounts[t]
	if k == 0 {
		return 0, n.cfg.ZeroCustody[t]
	}
	return k, k < uint64(max(c.FamilyCount(), 0)) // lint:ignore uintcast -- a count, not negative.
}

// custodies says whether the node id custodies family fam of t at the count, by t's Custody; at count
// 0 it custodies none, whatever Custody returns. Each (type, id, count) is computed once.
func (n *Node[P]) custodies(c Custody, t TypeID, id NodeID, count uint64, fam FamilyID) bool {
	if count == 0 {
		return false
	}
	k := custodyKey{t, id, count}
	set, ok := n.custodySets[k]
	if !ok {
		for _, f := range c.Custody(id, count) {
			set.Set(uint32(f))
		}
		if n.custodySets == nil {
			n.custodySets = map[custodyKey]Bits{}
		}
		n.custodySets[k] = set
	}
	return set.Has(uint32(fam))
}

// ownCovers says whether the node's own interest covers family fam of t: always, unless it JOINs t as
// DERIVED, and then where it custodies fam.
func (n *Node[P]) ownCovers(t TypeID, fam FamilyID) bool {
	k, ok := n.derivedCount(t)
	if !ok {
		return true
	}
	c, _ := n.custodyOf(t)
	return n.custodies(c, t, n.cfg.NodeID, k, fam)
}

// joinCovers says whether a peer whose JOIN of its type is j covers family fam (link_cover): ALL
// covers every family; DERIVED those its node id custodies at j's count, or every family where the
// node cannot compute them (no Custody, or no node id for p); DECLARED none.
func (n *Node[P]) joinCovers(p P, j Join, fam FamilyID) bool {
	switch j.Interest {
	case InterestAll:
		return true
	case InterestDerived:
		c, ok := n.custodyOf(j.ObjectType)
		if !ok || n.nodeIDs == nil {
			return true
		}
		id, known := n.nodeIDs.NodeID(p)
		if !known {
			return true
		}
		return n.custodies(c, j.ObjectType, id, j.CustodyCount, fam)
	}
	return false
}

// peerCovers is joinCovers on p's kept JOIN of t; a link with none kept covers every family.
func (n *Node[P]) peerCovers(p P, t TypeID, fam FamilyID) bool {
	j, ok := n.rel.JoinOf(p, t)
	return !ok || n.joinCovers(p, j, fam)
}

// dutyFamilies is FamiliesWithDuty(t): none without FORWARD duty on t; family 0 for a type without
// Custody; the node's custody, in order, where it JOINs t as DERIVED (none at count 0); every family
// otherwise.
func (n *Node[P]) dutyFamilies(t TypeID) []FamilyID {
	if n.dutyFor(t) != DutyForward {
		return nil
	}
	c, ok := n.custodyOf(t)
	if !ok {
		return []FamilyID{0}
	}
	if k, ok := n.derivedCount(t); ok {
		if k == 0 {
			return nil
		}
		fams := slices.Clone(c.Custody(n.cfg.NodeID, k))
		slices.Sort(fams)
		return slices.Compact(fams)
	}
	all := make([]FamilyID, max(c.FamilyCount(), 0))
	for i := range all {
		all[i] = FamilyID(i) // lint:ignore uintcast -- below the type's family count.
	}
	return all
}

// FamiliesWithDuty is the families of type t the node keeps relations in: none without FORWARD duty
// on t; family 0 for a type without Custody; the node's custody, in order, where it JOINs t as
// DERIVED (none at count 0, Config.ZeroCustody); every family otherwise.
func (n *Node[P]) FamiliesWithDuty(t TypeID) []FamilyID { return n.dutyFamilies(t) }

// JoinOf is the JOIN of type t that peer p sent, as the node keeps it, and whether it keeps one.
func (n *Node[P]) JoinOf(p P, t TypeID) (Join, bool) { return n.rel.JoinOf(p, t) }

// anyCustody says whether one of the types the node keeps relations of has Custody.
func (n *Node[P]) anyCustody() bool {
	return slices.ContainsFunc(n.relTypes(), func(t TypeID) bool { _, ok := n.custodyOf(t); return ok })
}
