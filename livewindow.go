package seacast

import (
	"slices"
	"time"
)

// The live window (seacast.md §4.2): a group is committed at a slot, so its slot is fixed, and the
// node's current slot only moves forward (AdvanceSlot). A group's slot is live from its start until
// it is LiveWindow slots behind the current one. A chunk, offer or ask of a group whose slot has
// left the window is ignored, as is a chunk of a later slot. A group's active lifetime ends when
// its slot leaves the window, if it has not ended before; a tombstone an earlier expiry left is
// kept until the window has passed the group's slot, and then goes, the window keeping the group
// out from there on. The type gives a group's slot (Slotted); a group it cannot place keeps the
// slot the node first met it at.

// Slotted is an optional part of an ObjectType: the slot g was committed at, when the type can
// place it.
type Slotted interface {
	SlotOf(g GroupID) (slot uint64, ok bool)
}

// slotOf is g's slot as its type places it.
func (n *Node[P]) slotOf(g GroupID) (uint64, bool) {
	t, ok := n.objectType(g)
	if !ok {
		return 0, false
	}
	s, ok := t.(Slotted)
	if !ok {
		return 0, false
	}
	return s.SlotOf(g)
}

// isExpired says whether g is past its active lifetime: its tombstone, or its slot has left the
// live window.
func (n *Node[P]) isExpired(g GroupID) bool {
	if n.expired[g] {
		return true
	}
	if n.cfg.LiveWindow == 0 || !n.slotKnown {
		return false
	}
	s, ok := n.slotOf(g)
	return ok && s+n.cfg.LiveWindow <= n.slot
}

// future says whether g's slot is ahead of the node's current one: its chunks are ignored, as a
// block from a future slot is.
func (n *Node[P]) future(g GroupID) bool {
	if n.cfg.LiveWindow == 0 || !n.slotKnown {
		return false
	}
	s, ok := n.slotOf(g)
	return ok && s > n.slot
}

// register notes g, where the node first meets it (a chunk, an offer, an ask, a publication), with
// the node's slot then, for a group its type cannot place; a group met before the node had a slot
// takes the first slot it gets.
func (n *Node[P]) register(g GroupID) {
	if n.cfg.LiveWindow == 0 {
		return
	}
	if _, ok := n.regSlot[g]; ok {
		return
	}
	if n.regSlot == nil {
		n.regSlot = map[GroupID]uint64{}
	}
	n.regSlot[g] = n.slot // before the first advance, AdvanceSlot sets it
}

// registrySlot is the slot the window keeps g by: its type's, or else the one the node met it at.
func (n *Node[P]) registrySlot(g GroupID) (uint64, bool) {
	if s, ok := n.slotOf(g); ok {
		return s, true
	}
	s, ok := n.regSlot[g]
	return s, ok && n.slotKnown
}

// AdvanceSlot moves the node's current slot to slot, and says whether it moved: a lower slot is
// ignored, as the window only moves forward. The tombstones the window has passed go; then each
// group met whose slot has left the window expires (Expire), and its tombstone goes with it, the
// window keeping it out. The groups whose tombstones went are forgotten, in the groups' order. Last,
// what the push phase and the start delay keep of a passed group no expiry reached goes
// (forgetPassedPhase).
func (n *Node[P]) AdvanceSlot(now time.Time, slot uint64) bool {
	n.now = now
	if n.slotKnown && slot < n.slot {
		n.count(nrSlotRegress)
		return false
	}
	first := !n.slotKnown
	n.slot, n.slotKnown = slot, true
	if first {
		for g := range n.regSlot { // the groups met before the node had a slot take this one
			n.regSlot[g] = slot
		}
	}
	if n.cfg.LiveWindow == 0 {
		return true
	}
	passed := map[GroupID]bool{}
	for _, g := range sortedKeys(n.expired) {
		if s, ok := n.registrySlot(g); ok && s+n.cfg.LiveWindow <= slot {
			n.forgetTombstone(g)
			passed[g] = true
		}
	}
	for _, g := range sortedKeys(n.regSlot) {
		if n.expired[g] || passed[g] {
			continue
		}
		s, ok := n.registrySlot(g)
		if !ok || s+n.cfg.LiveWindow > slot {
			continue
		}
		n.count(nrWindowExpired)
		n.Expire(now, g)
		n.forgetTombstone(g)
		passed[g] = true
	}
	for g := range passed {
		delete(n.regSlot, g)
	}
	n.forgetPassedPhase(slot)
	return true
}

// forgetTombstone drops g's tombstone, which the window has passed: the window keeps g out, and its
// lifetime's number goes. A group its type places keeps out for good; a group its type cannot place
// may come back, and its new lifetime takes a new number, so that an attempt of an earlier one stays
// stale.
func (n *Node[P]) forgetTombstone(g GroupID) {
	delete(n.expired, g)
	delete(n.lives, g)
	n.w.forgetExpired(g)
}

// sortedKeys is m's groups in order.
func sortedKeys[V any](m map[GroupID]V) []GroupID {
	out := make([]GroupID, 0, len(m))
	for g := range m {
		out = append(out, g)
	}
	slices.Sort(out)
	return out
}
