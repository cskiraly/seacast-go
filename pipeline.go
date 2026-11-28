package seacast

import (
	"cmp"
	"time"
)

// The chunk path of a host that runs its own pipeline: a seen cache, validation and delivery, as
// gossipsub's router does. The node gives its word at each step the host's pipeline takes, on one
// Attempt that Admit stamps and the host keeps with its message:
//
//   - Admit, before the host's seen check: a chunk of an expired group goes (seacast.md §4.2's
//     on_chunk), a copy of one kept for its gate ties its sender, and a chunk whose gate is closed
//     is kept, its sender tied. Otherwise the host's pipeline goes on.
//   - Duplicate, at the host's seen decision for a later copy: the copy is acknowledged with the
//     node's holding where the node holds the chunk under that id ([c14]), and passes the sender's
//     probe (R5). A copy of an id kept for its gate, rejected, or not held is not acknowledged.
//   - Validated, for each verdict the host's validation gives: a reject marks the id, whose later
//     copies are never acknowledged, whatever became of its group or its sender since.
//   - PreDeliver, at the host's second admission once validation accepts: Admit's checks again,
//     on the actual copy, without the seen check. A group that expired meanwhile ends the copy as
//     an ignore, which costs the sender nothing.
//   - Delivered, when the host delivers the copy: on_validated's accept (the fill, the forward and
//     the group's completion), with the sender's acknowledgement where its link is still up.
//
// Level 1 is the host's validation here. The seen cache is the host's: the node's record of an id
// is its own, beside it.

// Admission is Admit's word on a chunk.
type Admission uint8

const (
	// AdmitContinue: the host's pipeline goes on with the chunk: its seen check, validation and
	// delivery.
	AdmitContinue Admission = iota + 1
	// AdmitDrop: the chunk goes no further: its group expired, or its sender is unknown.
	AdmitDrop
	// AdmitKept: the chunk's gate is closed; the node keeps it, and its sender is tied.
	AdmitKept
	// AdmitTiedOnly: the sender is tied and the copy goes: another copy of one kept, or a copy over
	// the sender's reservations.
	AdmitTiedOnly
)

// GroupToken is one lifetime of a group: a group taken up again after its expiry has another, so
// an attempt of the last lifetime acts on nothing of the new one.
type GroupToken struct {
	Group GroupID
	life  uint64
}

// Attempt is one arrival of a chunk on the host's pipeline, as Admit stamped it: the end it came
// on and its sender, its id, the arrival's number and the group's lifetime. The host hands it back
// at each later step.
type Attempt[P comparable] struct {
	End   End
	Peer  P
	ID    string
	Op    uint64
	Group GroupToken
}

// Dup is Duplicate's word on a later copy of a seen id.
type Dup uint8

const (
	// DupAcked: the copy was acknowledged with the node's holding.
	DupAcked Dup = iota + 1
	// DupUnacked: it was not: the id waits for its gate or was rejected, or the node doesn't hold
	// the chunk.
	DupUnacked
	// DupSilent: the sender's link is down, and nothing was sent.
	DupSilent
)

// ObservedVerdict is a verdict of the host's validation, as the node observes it.
type ObservedVerdict uint8

const (
	ObservedAccept ObservedVerdict = iota + 1
	ObservedReject
	ObservedIgnore
	// ObservedThrottled: the host's validation was full, and the copy went unvalidated.
	ObservedThrottled
)

// Admit is the node's word on chunk c, under id, from the peer at end, before the host's seen
// check. A chunk of an expired group, or from an end with no peer, goes (AdmitDrop). Another copy
// of an id kept for its gate ties its sender (AdmitTiedOnly). A chunk whose gate is closed, and
// whose id the host hasn't seen, is kept within its sender's reservations (AdmitKept), its sender
// tied either way. Otherwise the host's pipeline goes on (AdmitContinue).
func (n *Node[P]) Admit(now time.Time, end End, c Chunk, id string) (Admission, Attempt[P]) {
	n.now = now
	n.op++
	p, ok := n.endPeer[end]
	a := Attempt[P]{End: end, Peer: p, ID: id, Op: n.op, Group: n.groupToken(c.Group)}
	if !ok {
		return AdmitDrop, a
	}
	return n.admit(p, c, id, false), a
}

// admit is Admit's checks: validated skips the seen check, as the host's second admission does.
func (n *Node[P]) admit(p P, c Chunk, id string, validated bool) Admission {
	if n.expired[c.Group] {
		n.count(nrExpiredDropped)
		return AdmitDrop
	}
	env := nodeChunkEnv[P]{n}
	if n.pending.Has(id) {
		env.Tie(p, c) // another copy of one that waits: its sender too
		return AdmitTiedOnly
	}
	if n.authenticable(c.Group) {
		return AdmitContinue
	}
	if !validated && n.isSeen(id) {
		return AdmitContinue // on_chunk's seen comes first: the host's seen check takes it
	}
	kept := n.pending.Of(p)
	lim := Limits{PendingPerPeer: n.cfg.PendingPerPeer}
	if _, again := n.pending.Defer(nodeAdmitEnv[P]{nodeTieEnv[P]{n}}, &n.ties, p, c, id, lim); again {
		return AdmitContinue // the gate opened meanwhile
	}
	n.count(nrDefer)
	if n.pending.Of(p) > kept {
		return AdmitKept
	}
	return AdmitTiedOnly
}

// Duplicate is the node's word on a later copy of a seen id, at the host's seen decision. The copy
// is acknowledged to its sender with the node's holding, and passes the sender's probe, where the
// node stored a chunk under the id and still holds it; never where the id waits for its gate or
// was rejected.
func (n *Node[P]) Duplicate(now time.Time, a Attempt[P], c Chunk) Dup {
	n.now = now
	if n.pending.Has(a.ID) || !n.ids[a.ID] || !n.mine.Held(c.Group, c.Index) {
		n.count(nrDupUnacked)
		return DupUnacked
	}
	if _, up := n.ends[a.Peer]; !up {
		return DupSilent
	}
	env := nodeChunkEnv[P]{n}
	env.ProbeAnswer(c.Group, c.Index, a.Peer)
	n.count(nrDupAcked)
	env.SendHave([]P{a.Peer}, c.Group, false)
	return DupAcked
}

// Validated observes the host's verdict v on a's copy. A reject marks the id, so that its later
// copies are never acknowledged, after its group's expiry or its sender's going too; the sender's
// penalty is the host's. An ignore is counted. An accept waits for PreDeliver and Delivered.
func (n *Node[P]) Validated(now time.Time, a Attempt[P], v ObservedVerdict) {
	n.now = now
	switch v {
	case ObservedReject:
		n.markSeen(a.ID)
		n.count(nrRejected)
	case ObservedIgnore:
		n.count(nrIgnored)
	}
}

// PreDeliver is the host's second admission, once validation accepted a's copy c: Admit's checks
// again, without the seen check, and the group's lifetime. False ends the copy: its group expired
// since Admit (an ignore, which costs the sender nothing), or its gate closed and it is kept.
func (n *Node[P]) PreDeliver(now time.Time, a Attempt[P], c Chunk) bool {
	n.now = now
	if a.Group != n.groupToken(c.Group) {
		n.count(nrExpiredDropped)
		return false
	}
	return n.admit(a.Peer, c, a.ID, true) == AdmitContinue
}

// Delivered is the host's delivery of a's copy c: on_validated's accept. The id is seen and c fills
// its group; it is acknowledged to the sender and, newly claimed, to the suppression scope; it is
// forwarded where the node's duty is FORWARD; and the group's completion is checked. An attempt
// of a lifetime that ended does nothing.
func (n *Node[P]) Delivered(now time.Time, a Attempt[P], c Chunk) {
	n.now = now
	if a.Group != n.groupToken(c.Group) {
		return
	}
	n.count(nrDelivered)
	OnValidated(nodeChunkEnv[P]{n}, &n.asks, a.Peer, c, a.ID, VerdictAccept)
}

// Expire ends g's active lifetime (seacast-lite.md §8.1): g keeps a tombstone, and its pull state
// goes with it: its offers, tries and parked asks, its promises and last resorts, what is owed of
// it and its queued chunks, offers and asks (discard_queued) with the pushes they recorded, its gossip
// history and paced jobs.
// The node's chunks and holding of g go too. Its kept copies and ties go at the next heartbeat
// (drop_stale_waits). An attempt of g's lifetime acts on nothing after.
func (n *Node[P]) Expire(now time.Time, g GroupID) {
	n.now = now
	if n.expired[g] {
		return
	}
	if n.expired == nil {
		n.expired, n.lives = map[GroupID]bool{}, map[GroupID]uint64{}
	}
	n.expired[g] = true
	n.lives[g]++
	n.w.noteExpired(g)
	n.forgetQueued(g)
	for _, gs := range n.pushed {
		delete(gs, g) // its pushes queued go unwritten
	}
	DropGroup(nodeDropEnv{n.w}, &n.history, &n.pace, g)
	n.offers.ForgetGroup(g)
	n.asks.ForgetGroup(g)
	n.lastResorts.ForgetGroup(g)
	n.promises.ForgetGroup(g)
	n.heldBack.ForgetGroup(g)
	n.served.Forget(g)
	n.m.Forget(g)
	delete(n.mine, g)
	delete(n.chunks, g)
	if n.store != nil {
		n.store.Drop(g)
	}
	delete(n.open, g)
	delete(n.origin, g)
}

// groupToken is g's lifetime as it stands.
func (n *Node[P]) groupToken(g GroupID) GroupToken {
	return GroupToken{Group: g, life: n.lives[g]}
}

// nodeAdmitEnv is Admit's DeferEnv: the gate, not level 1, which is the host's. A chunk whose gate
// opened goes on.
type nodeAdmitEnv[P cmp.Ordered] struct{ nodeTieEnv[P] }

func (e nodeAdmitEnv[P]) Verify(c Chunk) Verdict {
	if e.n.authenticable(c.Group) {
		return VerdictAccept
	}
	return VerdictDefer
}
