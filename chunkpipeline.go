package seacast

import (
	"cmp"
	"slices"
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
	// ObservedAccept is the host's validation accepting the copy.
	ObservedAccept ObservedVerdict = iota + 1
	// ObservedReject is the host's validation rejecting the copy.
	ObservedReject
	// ObservedIgnore is the host's validation ignoring the copy.
	ObservedIgnore
	// ObservedThrottled: the host's validation was full, and the copy went unvalidated. The chunk is
	// as if the copy had not come: the host forgets its id, which its seen cache marked before
	// validation, so that a later copy is validated.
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
	a := Attempt[P]{End: end, Peer: p, ID: id, Op: n.op}
	if !ok {
		return AdmitDrop, a
	}
	a.Group = n.takeToken(c.Group)
	return n.admit(a, c, false), a
}

// admit is Admit's checks on a's copy c: validated skips the seen check, as the host's second
// admission does. A copy kept keeps its attempt, for the host to resume it at its gate's opening.
func (n *Node[P]) admit(a Attempt[P], c Chunk, validated bool) Admission {
	p, id := a.Peer, a.ID
	n.register(c.Group)
	if n.isExpired(c.Group) {
		n.count(nrExpiredDropped)
		return AdmitDrop
	}
	if n.future(c.Group) {
		n.count(nrFuture) // a chunk of a later slot, as a block from a future slot
		return AdmitDrop
	}
	n.refreshHolding(c.Group) // a copy of g seen (HoldTTL)
	tied := n.ties.Tied(p, c.Group, c.Index)
	if n.pending.Has(id) {
		nodeChunkEnv[P]{n}.Tie(p, c) // another copy of one that waits: its sender too
		n.countTie(p, c, tied)
		return AdmitTiedOnly
	}
	if n.authenticable(c.Group) {
		return AdmitContinue
	}
	if !validated && n.isSeen(id) {
		return AdmitContinue // on_chunk's seen comes first: the host's seen check takes it
	}
	n.meetGate(c.Group)
	kept := n.pending.Of(p)
	lim := Limits{PendingPerPeer: n.cfg.PendingPerPeer}
	if _, again := n.pending.Defer(nodeAdmitEnv[P]{nodeTieEnv[P]{n}}, &n.ties, p, c, id, lim); again {
		return AdmitContinue // the gate opened meanwhile
	}
	n.count(nrDefer)
	n.countTie(p, c, tied)
	if n.pending.Of(p) > kept {
		n.count(nrKept)
		if n.kept == nil {
			n.kept = map[string]Attempt[P]{}
		}
		n.kept[id] = a
		return AdmitKept
	}
	return AdmitTiedOnly
}

// dropStaleWaits is drop_stale_waits: the kept copies and ties of expired groups, or of slots out
// of the live window, go. The host hears of each copy of its pipeline that goes (EventKeptDropped).
func (n *Node[P]) dropStaleWaits() {
	never := func(GroupID) bool { return false }
	for _, w := range dropStaleWaits[P](nodeGateEnv[P]{nodeReleaseEnv[P]{n, never}}, &n.pending, &n.ties) {
		if _, ok := n.kept[w.ID]; !ok {
			continue
		}
		delete(n.kept, w.ID)
		n.host.Event(NodeEvent{Kind: EventKeptDropped, Group: w.Chunk.Group, ID: w.ID})
	}
}

// countTie counts p's tie for c's chunk where it is new: p was not tied for it before (tied).
func (n *Node[P]) countTie(p P, c Chunk, tied bool) {
	if !tied && n.ties.Tied(p, c.Group, c.Index) {
		n.count(nrTied)
	}
}

// GateToken names a gate's opening whose kept copies the host resumes, until FinishGate ends it. The
// zero token names none.
type GateToken struct{ id uint64 }

// KeptCopy is a copy the node kept while its gate was shut, with the attempt Admit stamped on it.
type KeptCopy[P comparable] struct {
	Attempt Attempt[P]
	Chunk   Chunk
}

// GateWork is what a gate's opening leaves the host: the copies of its pipeline the node kept, in
// the order they came, to resume through the pipeline after Admit (the seen check, validation,
// PreDeliver and Delivered), and the token that finishes the opening once they are resumed
// (FinishGate). With no such copy the token is zero, and the host has nothing to finish: the
// opening's rest has run, or runs once the Validator's verdicts on the copies Frame kept are in.
type GateWork[P comparable] struct {
	Token  GateToken
	Copies []KeptCopy[P]
}

// gateOpening is an opening whose kept copies the host resumes: what FinishGate releases.
type gateOpening struct {
	root          [32]byte
	commits, gate func(GroupID) bool
	groups        []GroupID
	// host says the opening waits for the host's FinishGate, and order is the validator's jobs it
	// waits for, in the order their copies came (chunkvalidate.go). block says it is an installation's.
	host, block bool
	order       []uint64
}

// openGate opens root's gate for the groups gate selects, of which commits says which the root
// commits: the copies kept for them leave the store in the order they came. Those Frame kept resume
// level 1: at once, or on the host's Validator, whose verdicts the rest of the opening waits for.
// Those of the host's pipeline go back to the host, and the rest of the opening waits for
// FinishGate too. With nothing to wait for it runs now (releaseGate). block says the opening is an
// installation's, which leaves a header's opening in progress its groups (headerOpening).
func (n *Node[P]) openGate(root [32]byte, commits, gate func(GroupID) bool, groups []GroupID, block bool) GateWork[P] {
	env := nodeGateEnv[P]{nodeReleaseEnv[P]{n, commits}}
	var work GateWork[P]
	var id uint64 // the opening's number, once something waits for it
	open := func() {
		if id != 0 {
			return
		}
		n.gateSeq++
		if n.gates == nil {
			n.gates = map[uint64]gateOpening{}
		}
		id = n.gateSeq
		n.gates[id] = gateOpening{root: root, commits: commits, gate: gate, groups: groups, block: block}
	}
	for _, w := range n.pending.Resume(root, gate) {
		a, ok := n.kept[w.ID]
		if !ok && n.validator != nil { // a copy Frame kept: its level 1 on the host's Validator
			open()
			n.count(nrResume)
			n.validate(w.Peer, n.ends[w.Peer], w.Chunk, w.ID, id)
			continue
		}
		if !ok {
			env.Resume(w) // a copy Frame kept: the node's own level 1, at once
			continue
		}
		delete(n.kept, w.ID) // of a live group: Expire drops the copies of its group
		n.count(nrReleased)
		work.Copies = append(work.Copies, KeptCopy[P]{Attempt: a, Chunk: w.Chunk})
	}
	if len(work.Copies) > 0 {
		open()
		o := n.gates[id]
		o.host = true
		n.gates[id] = o
		work.Token = GateToken{id}
	}
	if id == 0 {
		releaseGate(env, &n.ties, root, gate, groups)
	}
	return work
}

// GroupKnown is g's shape known: its type learned g's index count and threshold, and answers them
// from now on (as the gossipsub binding's payload type notes a group's shape before it tells its
// router). What named an index of g the count has not goes (drop_beyond). Then, if something met
// g's gate closed, the gate opens, as at on_header_validated for g alone: its kept copies go back in
// GateWork. A gate nothing met opens nothing and retries no ledger, as in the gossipsub binding: a
// type whose gate never closed tells the node the count, not an opening. A gate still closed opens
// nothing either, and keeps its mark: the GroupKnown or HeaderValidated of its opening asks what met
// it. ObjectType.Authenticable says where the mark falls short.
func (n *Node[P]) GroupKnown(now time.Time, g GroupID) GateWork[P] {
	n.now = now
	n.dropBeyond(g)
	if !n.met[g] || !n.authenticable(g) {
		return GateWork[P]{}
	}
	delete(n.met, g)
	n.count(nrGate)
	gate := func(x GroupID) bool { return x == g && n.authenticable(x) }
	return n.openGate(g.Key(), gate, gate, n.gateGroups(g.Key(), gate), false)
}

// gateGroups is the groups whose ledger a gate's opening retries: those offered, and those tied
// under root, whose ties the release turns into offers.
func (n *Node[P]) gateGroups(root [32]byte, gate func(GroupID) bool) []GroupID {
	gs := n.offers.Groups(gate)
	for _, g := range n.ties.Groups(root, gate) {
		if !slices.Contains(gs, g) {
			gs = append(gs, g)
		}
	}
	slices.Sort(gs)
	return gs
}

// meetGate records that a word of g, an offer or a copy, met g's closed gate, so that its opening has
// work to do (markMet). With Config.StartDelay, the node tracks g from then on: known_at(g), unless
// recorded.
func (n *Node[P]) meetGate(g GroupID) {
	n.noteKnown(g)
	n.markMet(g)
}

// markMet records that something met g's closed gate, so that its opening has work to do: GroupKnown
// opens only a gate met. It records no known_at(g), for what meets the gate without being a word of
// g: a retry or the last resort (nodeRetryEnv.Authenticable), as seacast-rs's retry_offer records
// none.
func (n *Node[P]) markMet(g GroupID) {
	if n.met == nil {
		n.met = map[GroupID]bool{}
	}
	n.met[g] = true
}

// FinishGate ends the opening tok names, once the host resumed its kept copies: the ties release,
// and the asks that came before the gate and the ledger of each group follow (releaseGate). A token
// finished already, or the zero token, does nothing.
func (n *Node[P]) FinishGate(now time.Time, tok GateToken) {
	n.now = now
	o, ok := n.gates[tok.id]
	if !ok || !o.host {
		return
	}
	o.host = false
	n.gates[tok.id] = o
	n.finishGate(tok.id)
}

// Duplicate is the node's word on a later copy of a seen id, at the host's seen decision. The copy
// is acknowledged to its sender with the node's holding, and passes the sender's probe in each group
// it projects into, where the node stored a chunk under the id and still holds it; never where the
// id waits for its gate or was rejected. A copy of an id the host still validates is the sender's
// copy of its probed cell once the first copy is delivered (keepProbeCopy).
func (n *Node[P]) Duplicate(now time.Time, a Attempt[P], c Chunk) Dup {
	n.now = now
	if n.pending.Has(a.ID) || !n.ackable(a.ID) || !n.mine.Held(c.Group, c.Index) {
		if !n.pending.Has(a.ID) && !n.isSeen(a.ID) {
			n.keepProbeCopy(a.Peer, c, a.ID)
		}
		n.count(nrDupUnacked)
		return DupUnacked
	}
	if _, up := n.ends[a.Peer]; !up {
		return DupSilent
	}
	env := nodeChunkEnv[P]{n}
	if len(n.probes) > 0 {
		for _, x := range env.Project(c) {
			env.ProbeAnswer(x.Group, x.Index, a.Peer)
		}
	}
	n.count(nrDupAcked)
	env.SendHave([]P{a.Peer}, c.Group, false)
	return DupAcked
}

// Validated observes the host's verdict v on a's copy c. A reject marks the id, so that its later
// copies are never acknowledged, after its sender's going too, and after its group's expiry, when
// the tombstone keeps them out and a reject that comes later still marks the id; the sender's
// penalty is the host's. An ignored or throttled copy marks nothing, and it is its sender's answer
// (answeredUnkept). A verdict on a copy of the group's earlier lifetime closes nothing, nor does one
// on a copy of a connection since gone: the sender's promises went with it, and those it has now
// are of its new connection. An accept waits for PreDeliver and Delivered.
func (n *Node[P]) Validated(now time.Time, a Attempt[P], c Chunk, v ObservedVerdict) {
	n.now = now
	switch v {
	case ObservedReject:
		n.markRejected(c.Group, a.ID)
		n.count(nrRejected)
	case ObservedIgnore, ObservedThrottled:
		if v == ObservedIgnore {
			n.count(nrIgnored)
		} else {
			n.count(nrThrottled)
		}
		if a.Group != n.groupToken(c.Group) {
			return
		}
		if end, up := n.ends[a.Peer]; !up || end != a.End {
			return
		}
		n.answeredUnkept(a.Peer, c, a.ID)
	}
}

// answeredUnkept is p's copy c, under id mid, that the node keeps nothing of, as its validation
// ignored or throttled it: p answered. p's promise of the chunk closes without a charge, an ask of
// it still queued to p opens no promise at its write report, and p's probe of the chunk's cell
// passes. So does the probe of a claimant whose copy of mid came while p's was under validation
// (keepProbeCopy): it is a copy of the same chunk, which the node keeps nothing of either. The
// chunk stays missing, and the retry an ask of it armed may ask p again.
func (n *Node[P]) answeredUnkept(p P, c Chunk, mid string) {
	n.promises.CloseFrom(c.Group, c.Index, p)
	delete(n.queued, askKey[P]{chunkKey{c.Group, c.Index}, p})
	if len(n.probes) > 0 {
		for _, x := range (nodeChunkEnv[P]{n}).Project(c) {
			n.probeAnswer(x.Group, x.Index, p)
			if pr := n.probes[x.Group]; pr != nil && mid != "" && pr.keptID == mid {
				n.probeAnswer(x.Group, x.Index, pr.asked)
			}
		}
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
	return n.admit(a, c, true) == AdmitContinue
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
	onValidated(nodeChunkEnv[P]{n}, &n.asks, a.Peer, c, a.ID, VerdictAccept)
	n.answerKept(c, a.ID)
}

// Expire ends g's active lifetime (seacast-lite.md §8.1): g keeps a tombstone, and its pull state
// goes with it: its offers, tries and parked asks, its promises and last resorts, what is owed of
// it and its queued chunks, offers and asks (discard_queued) with the pushes they recorded, its gossip
// history and paced jobs.
// The node's chunks and holding of g go too, and its kept copies and ties (drop_stale_waits, which
// the spec runs at the next heartbeat), its answer counts, and the Validator's jobs of its chunks.
// So do the peers' holdings of g, and what each peer was sent and offered of it (§8.1's peer_has,
// sent_to and offered_to). An attempt of g's lifetime acts on nothing after. A group the node had
// not met is registered at its expiry, so that the live window forgets its tombstone.
func (n *Node[P]) Expire(now time.Time, g GroupID) {
	n.now = now
	if n.expired[g] {
		return
	}
	if n.expired == nil {
		n.expired = map[GroupID]bool{}
	}
	n.expired[g] = true
	n.register(g)
	n.numberLife(g)
	n.dropStaleWaits()
	n.w.noteExpired(g)
	n.forgetQueued(g)
	for _, gs := range n.pushed {
		delete(gs, g) // its pushes queued go unwritten
	}
	for p, gs := range n.peers {
		delete(gs, g)
		if len(gs) == 0 {
			delete(n.peers, p)
		}
	}
	n.w.forgetGroup(g)
	dropGroup(nodeDropEnv{w: n.w, expiry: true, holdings: n.cfg.DiscardHoldings}, &n.history, &n.pace, g)
	n.offers.ForgetGroup(g)
	for p, byGroup := range n.lastOffer {
		delete(byGroup, g)
		if len(byGroup) == 0 {
			delete(n.lastOffer, p)
		}
	}
	n.asks.ForgetGroup(g)
	n.lastResorts.ForgetGroup(g)
	n.promises.ForgetGroup(g)
	n.heldBack.ForgetGroup(g)
	n.forgetCapped(g)
	n.forgetOneAsk(g)
	n.served.Forget(g)
	delete(n.serveTx, g)
	n.m.Forget(g)
	n.forgetIDs(g)
	delete(n.mine, g)
	delete(n.chunks, g)
	delete(n.rebuilt, g)
	if n.store != nil {
		n.store.Drop(g)
	}
	delete(n.open, g)
	delete(n.origin, g)
	delete(n.met, g)
	n.forgetPhase(g)
	n.endValidations(g)
	n.forgetProbe(g)
	delete(n.standing, g)
	n.releaseWantGroup(g)
	n.host.Event(NodeEvent{Kind: EventExpired, Group: g})
}

// forgetIDs drops the node's record of g's ids at g's expiry (seacast-lite.md §8.1: own chunks and
// ids go, leaving the tombstone): every id of a chunk of g that the node didn't store, and the id of
// every chunk stored in g, its own or one a chunk of another group projects into it (R4). A stored
// id goes with the group that stores it: a cell its own group didn't store (that group was INVALID)
// is still served by its other group. The tombstone keeps every later copy of g's chunks out before
// its id is looked at. A record made after the expiry stays: the host pipeline's late reject marks
// its id as the fork does.
func (n *Node[P]) forgetIDs(g GroupID) {
	for mid, r := range n.ids {
		if r.group == g && !r.stored {
			delete(n.ids, mid)
		}
	}
	if n.store == nil {
		for _, c := range n.chunks[g] {
			delete(n.ids, n.host.ChunkID(c))
		}
		return
	}
	for i := range max(0, n.indexCount(g)) {
		if c, ok := n.store.Get(g, uint32(i)); ok { // lint:ignore uintcast -- a group's index.
			delete(n.ids, n.host.ChunkID(c))
		}
	}
}

// groupToken is g's lifetime as it stands, to check a token against: zero, which no token taken
// has, where g's lifetime has no number.
func (n *Node[P]) groupToken(g GroupID) GroupToken {
	return GroupToken{Group: g, life: n.lives[g]}
}

// takeToken is g's lifetime as it stands, numbered now if it has no number yet.
func (n *Node[P]) takeToken(g GroupID) GroupToken {
	if n.lives[g] == 0 {
		n.numberLife(g)
	}
	return n.groupToken(g)
}

// numberLife gives g's lifetime from now a number no lifetime of any group has had.
func (n *Node[P]) numberLife(g GroupID) {
	if n.lives == nil {
		n.lives = map[GroupID]uint64{}
	}
	n.lifeSeq++
	n.lives[g] = n.lifeSeq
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
