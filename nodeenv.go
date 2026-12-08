package seacast

import (
	"cmp"
	"slices"
	"time"
)

// The rules' environments over a Node: each reads the node's state, its config and its host's
// authorities. What the node keeps no state for yet answers as a node that has none: no group
// expires and every slot is live, every group is admitted and every index wanted, and a peer's probe
// of the node's own claim is answered as a plain ask.

func (n *Node[P]) env() nodeEnv[P]       { return nodeEnv[P]{n} }
func (n *Node[P]) relEnv() nodeRelEnv[P] { return nodeRelEnv[P]{n} }

// nodeEnv is the group machine's machineEnv.
type nodeEnv[P cmp.Ordered] struct{ n *Node[P] }

func (e nodeEnv[P]) Now() time.Time { return e.n.now }
func (e nodeEnv[P]) After(d time.Duration, t Timer) {
	e.n.after(TimerGroup, d, func() { e.n.m.Timer(e.n.env(), t) })
}
func (e nodeEnv[P]) Event(g GroupID, ev Event) {
	e.n.host.Event(NodeEvent{Kind: EventGroup, Group: g, Event: ev})
}
func (e nodeEnv[P]) Known(g GroupID) bool { _, ok := e.n.objectType(g); return ok }
func (e nodeEnv[P]) Holdings() Holdings   { return e.n.mine }
func (e nodeEnv[P]) Interest(g GroupID) *Bits {
	var all Bits
	if !e.n.ownCovers(g.Type(), e.n.family(g)) { // our_interest_for: none outside the node's custody
		return &all
	}
	for i := range e.n.indexCount(g) {
		all.Set(uint32(i)) // lint:ignore uintcast -- an index below the group's count.
	}
	return &all
}
func (e nodeEnv[P]) IndexCount(g GroupID) int { return e.n.indexCount(g) }
func (e nodeEnv[P]) Threshold(g GroupID) int {
	if t, ok := e.n.objectType(g); ok {
		return t.Threshold(g)
	}
	return 0
}
func (e nodeEnv[P]) DecodeAtK(g GroupID) bool {
	_, pol, ok := e.n.decoding(g)
	return ok && pol.DecodeAtK(g)
}
func (e nodeEnv[P]) DecodeLater(g GroupID) (time.Duration, bool) {
	if _, pol, ok := e.n.decoding(g); ok {
		return pol.DecodeLater(g)
	}
	return 0, false
}
func (e nodeEnv[P]) KnownAt(GroupID) (time.Time, bool) { return time.Time{}, false }
func (e nodeEnv[P]) Expired(g GroupID) bool            { return e.n.isExpired(g) }

// DropQueuedAsks is stop_pull at the writers: g's asks still queued leave every queue, a probe's
// excepted, and the node's records of them go.
func (e nodeEnv[P]) DropQueuedAsks(g GroupID) {
	for _, d := range e.n.w.dropQueuedAsks(g) {
		if p, ok := e.n.endPeer[d.end]; ok {
			e.n.unqueue(p, d.ask)
		}
	}
}
func (e nodeEnv[P]) ClosePromises(g GroupID) {
	e.n.promises.CloseGroup(g)
	e.n.forgetQueued(g)
}
func (e nodeEnv[P]) SendHolding(g GroupID) { e.n.sendHolding(g, e.n.scope(g)) }
func (e nodeEnv[P]) DropGroup(g GroupID) {
	e.n.forgetQueued(g) // the writer discards them unwritten
	for _, gs := range e.n.pushed {
		delete(gs, g) // and its pushes queued
	}
	dropGroup(nodeDropEnv{w: e.n.w, holdings: e.n.cfg.DiscardHoldings}, &e.n.history, &e.n.pace, g)
}
func (e nodeEnv[P]) StartDecode(g GroupID, op uint64) (int, bool) { return e.n.startDecode(g, op) }
func (e nodeEnv[P]) JudgeProbe(g GroupID)                         { e.n.judgeProbe(g) }

// SettleByClaims is reconsider's known_in_scope test: the node and its suppression scope's peers
// hold every index of g by their holdings, so nothing is left to rebuild. A peer whose claim_all
// came on a joined link counts for nothing, as an unverified claim (R5). Then the claims
// (settleByProbe): a claim that held ends the duty, and a claim with no deferral yet defers it.
func (e nodeEnv[P]) SettleByClaims(g GroupID) bool {
	n := e.n
	c := n.indexCount(g)
	if c <= 0 {
		return false
	}
	var known Bits
	if m := n.mine[g]; m != nil {
		known.Or(m.Bits)
	}
	for _, q := range n.scope(g) {
		if h := n.peers.Of(q, g); h != nil && !(h.ClaimAll && n.joined(q, g.Type())) {
			known.Or(h.Bits)
		}
	}
	if known.Count() >= c {
		return true
	}
	return n.settleByProbe(g)
}

// nodeDropEnv is drop_group's dropGroupEnv: the writer discards g's queued traffic, for a group that
// expired or whose decode failed, its holdings too with holdings (Config.DiscardHoldings). An
// expiry's discards are counted.
type nodeDropEnv struct {
	w                *Writer
	expiry, holdings bool
}

func (e nodeDropEnv) DiscardQueued(g GroupID) {
	n := e.w.discardQueued(g, e.holdings)
	if e.expiry {
		e.w.count(nrExpiredDiscard, n)
	}
}

// nodeChunkEnv is on_chunk's chunkEnv. Level 1 is the type's, and a chunk whose gate is closed is
// deferred in the node's Pending, its sender tied through its Ties. A chunk fills each group its
// type projects it into (Projector), or its own group at its own index. The node forwards it on
// each axis where its duty is FORWARD (Forward).
type nodeChunkEnv[P cmp.Ordered] struct{ n *Node[P] }

func (e nodeChunkEnv[P]) Seen(mid string) bool              { return e.n.isSeen(mid) || e.n.isValidating(mid) }
func (e nodeChunkEnv[P]) Pending(mid string) bool           { return e.n.pending.Has(mid) }
func (e nodeChunkEnv[P]) Accepted(mid string) bool          { return e.n.ids[mid].stored }
func (e nodeChunkEnv[P]) Expired(g GroupID) bool            { return e.n.isExpired(g) }
func (e nodeChunkEnv[P]) Live(c Chunk) bool                 { return !e.n.future(c.Group) }
func (e nodeChunkEnv[P]) countFutureProjection()            { e.n.count(nrFutureProjection) }
func (e nodeChunkEnv[P]) Fault(p P, f Fault)                { e.n.fault(p, f) }
func (e nodeChunkEnv[P]) Opened(g GroupID) bool             { return e.n.open[g] }
func (e nodeChunkEnv[P]) ServeStanding(g GroupID, i uint32) { e.n.serveStanding(g, i) }
func (e nodeChunkEnv[P]) ServeWaitingProbe(g GroupID, i uint32) {
	e.n.serveKeptProbes(g, i)
}
func (e nodeChunkEnv[P]) Claim(g GroupID, i uint32) bool       { return e.n.claim(g, i) }
func (e nodeChunkEnv[P]) Scope(g GroupID) []P                  { return e.n.scope(g) }
func (e nodeChunkEnv[P]) MarkSeen(string)                      { panic("seacast: the node marks an id with its group") }
func (e nodeChunkEnv[P]) markSeenIn(g GroupID, mid string)     { e.n.markSeen(g, mid) }
func (e nodeChunkEnv[P]) forwardEveryID() bool                 { return e.n.cfg.ForwardPerID }
func (e nodeChunkEnv[P]) markRejectedIn(g GroupID, mid string) { e.n.markRejected(g, mid) }
func (e nodeChunkEnv[P]) Duty(g GroupID) Duty                  { return e.n.dutyFor(g.Type()) }

// CheckCompletion is the group machine's completion check, after which g's retries waiting for an
// announcer free (OneAskPerPeer) and the asks held back of g are taken up (takeUp): a chunk of g
// arrived, and there may be room for them.
func (e nodeChunkEnv[P]) CheckCompletion(g GroupID) {
	e.n.m.CheckCompletion(e.n.env(), g)
	e.n.takeUp(g)
}

// ignored is level 1's ignore of p's copy c, under id mid: it is counted, and it is p's answer
// (answeredUnkept).
func (e nodeChunkEnv[P]) ignored(p P, c Chunk, mid string) {
	e.n.count(nrIgnored)
	e.n.answeredUnkept(p, c, mid)
}

// ProbeAnswer is probe_answer: p's copy of chunk i of g, accepted or a duplicate (probeAnswer).
func (e nodeChunkEnv[P]) ProbeAnswer(g GroupID, i uint32, p P) { e.n.probeAnswer(g, i, p) }

// Received and Rebuilt: chunk i of g is stored, from the network or from the node's own decode.
func (e nodeChunkEnv[P]) Received(g GroupID, i uint32) bool {
	_, ok := e.n.chunk(g, i)
	return ok && !e.Rebuilt(g, i)
}
func (e nodeChunkEnv[P]) Rebuilt(g GroupID, i uint32) bool {
	b := e.n.rebuilt[g]
	return b != nil && b.Has(i)
}

// Store keeps c as chunk i of g, rebuilt where it is not from the network, and then without its
// id recorded (storeAt). It is the first chunk of g for the push phase and the start delay where
// the node held none before (noteStored). g is registered for the live window, since a group the
// node stores only through another's chunk (a row through a column's cell) meets register nowhere
// else.
func (e nodeChunkEnv[P]) Store(g GroupID, i uint32, c Chunk, net bool) {
	e.n.register(g)
	e.n.noteStored(g)
	if net {
		e.n.keepAt(g, i, c)
	} else {
		e.n.storeAt(g, i, c)
	}
	if !net {
		b := e.n.rebuilt[g]
		if b == nil {
			b = &Bits{}
			e.n.rebuilt[g] = b
		}
		b.Set(i)
	}
}

func (e nodeChunkEnv[P]) Invalid(g GroupID) bool { return e.n.invalid(g) }
func (e nodeChunkEnv[P]) Verify(c Chunk) Verdict {
	t, ok := e.n.objectType(c.Group)
	if !ok {
		return VerdictReject
	}
	return t.Verify(c)
}
func (e nodeChunkEnv[P]) SendHave(to []P, g GroupID, claim bool) {
	if claim {
		e.n.count(nrHolding)
	} else {
		e.n.count(nrAck)
	}
	e.n.sendHolding(g, to)
}

// Forward pushes c to the peers forward chooses, among every link, the node's out-pushees with its
// relations, or the host's pool on a host mesh, within each peer's interest, and to the host's peers
// beyond the budget (MeshBeyond), and offers it to the rest, less what offerBits drops; never to the
// sender, which with SenderInForward may still take a place of the budget. Past the group's push
// phase (Config.PushPhase) it pushes to none: the peers forward chooses from are offered it, and the
// host's peers beyond the budget get no push from the forward (one that is also in the host's pool
// is offered it, as a pool peer). c joins the gossip's history.
func (e nodeChunkEnv[P]) Forward(from P, c Chunk, acting []Projection) {
	n := e.n
	for _, x := range acting { // on each axis the arrival acts on, with its own type (R4)
		if n.dutyFor(x.Group.Type()) != DutyForward {
			continue // no duty on this axis: the node only serves asks
		}
		e.forwardOn(from, c, x.Group, x.Index)
	}
	if !n.invalid(c.Group) { // never a dropped group's (seacast.md §4.4)
		n.remember(c)
	}
}

// forwardOn is forward's work on one axis: c as chunk i of g.
func (e nodeChunkEnv[P]) forwardOn(from P, c Chunk, g GroupID, i uint32) {
	n := e.n
	pushers, rule := n.links, nrForward
	switch {
	case n.mesh != nil:
		pushers = n.pool(g, i, false, nil)
	case n.cfg.Relations: // g's family and, at M = 1, its one colour
		pushers, rule = n.rel.outPushees(g.Type(), n.family(g), 0), nrForwardRel
	}
	sender := from
	if n.cfg.SenderInForward {
		var none P
		sender = none // a candidate, skipped below
	}
	budget, over := n.rNode(g.Type()), n.pushPhaseOver(g)
	if over {
		n.count(nrPushPhaseOver)
		budget = 0 // the chunk is offered only
	}
	push, offer := forward(n.peers, n.pushed, g, i, sender, pushers, budget,
		func(p P) bool { return n.wantsPush(p, g, i) }, n.pushChoice(g, i))
	for _, p := range push {
		if p == from {
			n.count(nrForwardSender) // its place of the budget taken
			continue
		}
		n.count(rule)
		n.push(p, c)
	}
	var beyond []P
	if !over {
		beyond = n.beyond(PushQuery{Group: g, Index: i})
	}
	for _, p := range beyond {
		if p != from && !slices.Contains(push, p) {
			n.count(nrForwardBeyond)
			n.pushMarked(p, c, MarkPush) // outside the relation: a refusal owes no offer
		}
	}
	var one Bits
	one.Set(i)
	for _, p := range offer {
		if p == from {
			continue
		}
		if b := offerBits(n.peers, n.pushed, p, g, one, nil); len(b) > 0 {
			n.count(nrOffer)
			n.send(p, Have{Group: g, Bits: b, Offer: true}, 0)
		}
	}
}

// ClosePromises is close_promises: chunk i of g arrived, and what was kept to ask for it goes: its
// promises, but the claimant's while our probe of the chunk waits, its offers and the last resort's
// count.
func (e nodeChunkEnv[P]) ClosePromises(g GroupID, i uint32) {
	if q, waits := e.n.probeWaiting(g, i); waits {
		e.n.promises.CloseBut(g, i, q) // probe_promise: the claimant's stays open
	} else {
		e.n.promises.Close(g, i)
	}
	e.n.offers.Close(g, i)
	e.n.lastResorts.Forget(g, i)
	if len(e.n.queued) > 0 { // and the asks still queued: their write opens no promise
		for _, p := range e.n.links {
			delete(e.n.queued, askKey[P]{chunkKey{g, i}, p})
		}
	}
}
func (e nodeChunkEnv[P]) Tie(p P, c Chunk) {
	e.n.noteKnown(c.Group) // a twin tied ahead of its gate meets no meetGate: its group is known here
	e.n.count(nrTieWait)
	e.n.ties.Tie(nodeTieEnv[P](e), p, c, 0)
}

// Defer keeps c in the node's Pending within PendingPerPeer reservations per peer, its sender tied.
// Where level 1 answers otherwise now, the gate opened meanwhile, and c goes on through on_validated.
func (e nodeChunkEnv[P]) Defer(p P, c Chunk) {
	e.n.count(nrDefer)
	e.n.meetGate(c.Group)
	mid := e.n.host.ChunkID(c)
	lim := Limits{PendingPerPeer: e.n.cfg.PendingPerPeer}
	if v, again := e.n.pending.Defer(nodeDeferEnv[P]{nodeTieEnv[P](e)}, &e.n.ties, p, c, mid, lim); again {
		onValidated(e, &e.n.asks, p, c, mid, v)
	}
}

// Open opens g at its first valid chunk: open_group, which frees the peers' places for g among
// their groups not yet open (admitted_group), then drop_beyond. The node keeps nothing else of the
// group's opening yet.
func (e nodeChunkEnv[P]) Open(g GroupID, _ Chunk) {
	e.n.open[g] = true
	e.n.releaseWantGroup(g)
	e.n.dropBeyond(g)
}

// dropBeyond is drop_beyond(g) once g's count is known: what named an index of g the count has not
// goes (dropBeyond), the standing requests of such an index (drop_wants_beyond), and the source's
// acknowledgements of one (origin.DropBeyond).
func (n *Node[P]) dropBeyond(g GroupID) {
	c := n.indexCount(g)
	if c <= 0 {
		return
	}
	k := uint32(c) // lint:ignore uintcast -- a group's index count.
	dropBeyond(nodeBeyondEnv[P]{n}, &n.offers, &n.asks, &n.ties, g, k)
	n.standBeyond(g, k)
	if o := n.origin[g]; o != nil {
		o.DropBeyond(k)
	}
}

// nodeBeyondEnv is drop_beyond's beyondEnv: an ask of the chunk leaves every link's queue, and the
// chunk's promises close as at its arrival.
type nodeBeyondEnv[P cmp.Ordered] struct{ n *Node[P] }

func (e nodeBeyondEnv[P]) Unqueue(g GroupID, i uint32) {
	for _, p := range e.n.links {
		e.n.w.dropTiedAsks(e.n.ends[p], g, i)
	}
}
func (e nodeBeyondEnv[P]) ClosePromises(g GroupID, i uint32) { nodeChunkEnv[P](e).ClosePromises(g, i) }

// nodeTieEnv is tie's TieEnv: the group's root is its key, and every chunk names slot 0, which stays
// live. A tie closes the sender's promise in the node's Promises, and takes the node's asks of the
// chunk to the sender out of its queue.
type nodeTieEnv[P cmp.Ordered] struct{ n *Node[P] }

func (e nodeTieEnv[P]) Root(c Chunk) [32]byte    { return c.Group.Key() }
func (e nodeTieEnv[P]) Slot(Chunk) uint64        { return 0 }
func (e nodeTieEnv[P]) Expired(g GroupID) bool   { return e.n.isExpired(g) }
func (e nodeTieEnv[P]) Live(uint64) bool         { return true }
func (e nodeTieEnv[P]) Admitted(P, GroupID) bool { return true }
func (e nodeTieEnv[P]) IndexCount(g GroupID) (uint32, bool) {
	c := e.n.indexCount(g)
	return uint32(c), c > 0 // lint:ignore uintcast -- a group's index count.
}

// ClosePromiseOf closes p's promise for chunk i of g at a tie: p's copy waits for its root. Its asks
// of the chunk still queued leave its queue (filter_entry's tied_to_root), and the node's record of an
// ask written goes too, so its report opens no promise.
func (e nodeTieEnv[P]) ClosePromiseOf(g GroupID, i uint32, p P) {
	e.n.promises.CloseFrom(g, i, p)
	delete(e.n.queued, askKey[P]{chunkKey{g, i}, p})
	if end, ok := e.n.ends[p]; ok {
		e.n.w.dropTiedAsks(end, g, i)
	}
}

// nodeDeferEnv is defer's DeferEnv: a tie's reads, and level 1 the type's.
type nodeDeferEnv[P cmp.Ordered] struct{ nodeTieEnv[P] }

func (e nodeDeferEnv[P]) Verify(c Chunk) Verdict { return nodeChunkEnv[P](e.nodeTieEnv).Verify(c) }

// nodeReleaseEnv is a release's ReleaseEnv for the gate of a root, which commits the groups commits
// says: the payload's bid one group, a validated header its cell groups. The park and the last
// resort's count are the node's Promises and LastResorts, and the offer table is its own. A dropped
// offer closes the peer's promise; the recovery is the node's retry.
type nodeReleaseEnv[P cmp.Ordered] struct {
	n       *Node[P]
	commits func(GroupID) bool
}

func (e nodeReleaseEnv[P]) Expired(g GroupID) bool  { return e.n.isExpired(g) }
func (e nodeReleaseEnv[P]) Commits(g GroupID) bool  { return e.commits(g) }
func (e nodeReleaseEnv[P]) Live(uint64) bool        { return true } // no slots: an expiry ends a group
func (e nodeReleaseEnv[P]) LiftPark(p P, g GroupID) { e.n.promises.Unpark(p, g) }
func (e nodeReleaseEnv[P]) IndexCount(g GroupID) (uint32, bool) {
	return nodeTieEnv[P]{e.n}.IndexCount(g)
}
func (e nodeReleaseEnv[P]) Joined(p P, g GroupID) bool        { return e.n.joined(p, g.Type()) }
func (e nodeReleaseEnv[P]) Holds(g GroupID, i uint32) bool    { return e.n.mine.Held(g, i) }
func (e nodeReleaseEnv[P]) AddOffer(p P, g GroupID, i uint32) { e.n.addOffer(p, g, i) }
func (e nodeReleaseEnv[P]) Authenticable(g GroupID) bool      { return e.n.authenticable(g) }
func (e nodeReleaseEnv[P]) ClearAskedParked(g GroupID, i uint32, p P) {
	e.n.lastResorts.Discard(g, i, p)
}
func (e nodeReleaseEnv[P]) DropOffer(p P, g GroupID, i uint32) {
	e.n.offers.Drop(p, g, i)
	if e.n.promises.Promised(p, g, i) {
		e.n.count(nrPromiseClosedWithOffer)
	}
	e.n.promises.CloseFrom(g, i, p)
}

// nodeGateEnv is the gate's opening's gateEnv, and drop_stale_waits' StaleEnv: a release's, a copy
// resumed through on_validated with level 1, no ask from before the gate to test, the ledger the
// chunks offered and not held, in index order (with AskRarest, the rarest first), and its retry,
// of the ledger's indices and of a dropped tie's, RetryOffer at once, the ask cap holding a first
// ask.
type nodeGateEnv[P cmp.Ordered] struct{ nodeReleaseEnv[P] }

func (e nodeGateEnv[P]) Resume(w Waiting[P]) {
	e.n.count(nrResume)
	c := nodeChunkEnv[P]{e.n}
	onValidated(c, &e.n.asks, w.Peer, w.Chunk, w.ID, c.Verify(w.Chunk))
}
func (e nodeGateEnv[P]) DropOutside(GroupID) {}
func (e nodeGateEnv[P]) Ledger(g GroupID) []uint32 {
	idx := e.n.offers.Ledger(g, e.n.links, func(i uint32) bool { return e.n.mine.Held(g, i) })
	e.n.orderAsks(g, idx) // with AskRarest the fewest offered first, ties in index order
	return idx
}

// RetryOffer asks chunk i of g as the retry does, and caps the ask if it is i's first: after the
// retry's checks, before it looks for an announcer (firstAskCapper). The cap holds the index back
// for its take-up (askCapRefill), which asks it through the retry once there is room. An index
// asked before, of a dropped tie say, is a retry, and the cap doesn't hold it.
func (e nodeGateEnv[P]) RetryOffer(g GroupID, i uint32) {
	env := nodeRetryEnv[P]{n: e.n, why: AskWhyGate, capFirst: true}
	retryOffer(env, &e.n.asks, g, i, e.n.now, e.n.cfg.Window)
}

// nodeHoldEnv is on_holding's holdingEnv: a holding lives HaveTTL heartbeats, and there is no window
// to release. A chunk is acknowledged at its source for a group published with Paced.
type nodeHoldEnv[P cmp.Ordered] struct{ n *Node[P] }

func (e nodeHoldEnv[P]) Expired(g GroupID) bool     { return e.n.isExpired(g) }
func (e nodeHoldEnv[P]) IndexCount(g GroupID) int   { return e.n.indexCount(g) }
func (e nodeHoldEnv[P]) Admitted(P, GroupID) bool   { return true }
func (e nodeHoldEnv[P]) Joined(p P, t TypeID) bool  { return e.n.joined(p, t) }
func (e nodeHoldEnv[P]) HaveTTL() int               { return e.n.cfg.HaveTTL }
func (e nodeHoldEnv[P]) Fault(p P, f Fault)         { e.n.fault(p, f) }
func (e nodeHoldEnv[P]) Release(P, GroupID, uint32) { e.n.released = true }
func (e nodeHoldEnv[P]) NoteClaim(_ P, g GroupID)   { e.n.noteClaim(g) }
func (e nodeHoldEnv[P]) OriginAcked(g GroupID, i uint32) {
	n := e.n
	o := n.origin[g]
	if o == nil || n.cfg.SourceOffersPublish { // at PUBLISH the acknowledgement does nothing
		return
	}
	offer, newly := o.Ack(i, n.sourcePool(g, i))
	if !newly {
		return
	}
	n.count(nrOriginAcked)
	n.sendHolding(g, n.scope(g))
	var one Bits
	one.Set(i)
	for _, p := range offer { // announce: less what p holds, was pushed or doesn't want
		if b := offerBits(n.peers, n.pushed, p, g, one, n.interest(p, g)); len(b) > 0 {
			n.send(p, Have{Group: g, Bits: b, Offer: true}, 0)
		}
	}
}

// nodeWantEnv is on_want's wantEnv: every link's interest is ALL, so no index is outside, and
// SERVE_LIMIT is the config's. No probe is made.
type nodeWantEnv[P cmp.Ordered] struct{ n *Node[P] }

func (e nodeWantEnv[P]) Joined(p P, t TypeID) bool         { return e.n.joined(p, t) }
func (e nodeWantEnv[P]) Expired(g GroupID) bool            { return e.n.isExpired(g) }
func (e nodeWantEnv[P]) IndexBound(g GroupID) int          { return e.n.indexCount(g) }
func (e nodeWantEnv[P]) Outside(P, GroupID, uint32) bool   { return false }
func (e nodeWantEnv[P]) AdmittedGroup(p P, g GroupID) bool { return e.n.admittedGroup(p, g) }
func (e nodeWantEnv[P]) ServeLimit(GroupID) int            { return e.n.cfg.ServeLimit }
func (e nodeWantEnv[P]) Fault(p P, f Fault)                { e.n.fault(p, f) }
func (e nodeWantEnv[P]) ProbeOfClaim(p P, g GroupID, i uint32) bool {
	return e.n.probeOfClaim(p, g, i)
}
func (e nodeWantEnv[P]) ServeProbe(p P, g GroupID, i uint32) {
	e.n.serveProbe(p, g, Chunk{Group: g, Index: i})
}

// Held is the store's chunk i of g, or, for an ask by id (the frame's askID), the host's message
// cache's copy under the id: the fetch that follows looks the cache up, once, since its lookup
// counts a retransmission.
func (e nodeWantEnv[P]) Held(g GroupID, i uint32) bool {
	if _, ok := e.n.chunk(g, i); ok {
		return true
	}
	return e.n.fr.askID != "" && e.n.cache != nil
}

// nodeOfferEnv is on_offer's offerEnv: an offer waits for its group's start delay with
// Config.StartDelay, nothing may be pulled once its group's pull stopped or while its gate is
// closed, and the ties, the promises, the IHAVE limits and what they hold back are the node's. Its
// draw is the node's.
type nodeOfferEnv[P cmp.Ordered] struct{ n *Node[P] }

func (e nodeOfferEnv[P]) Expired(g GroupID) bool       { return e.n.isExpired(g) }
func (e nodeOfferEnv[P]) IndexCount(g GroupID) int     { return e.n.indexCount(g) }
func (e nodeOfferEnv[P]) Admitted(p P, g GroupID) bool { return e.n.offerAdmitted(p, g) }
func (e nodeOfferEnv[P]) offerUnadmitted()             { e.n.count(nrOfferUnadmitted) }
func (e nodeOfferEnv[P]) outstandingFirst() bool       { return e.n.cfg.OutstandingBeforeParked }

// Deferred is deferred_offers, with Config.StartDelay: an offer of g from p that names an index the
// node wants and doesn't hold records known_at(g), unless recorded, and while g's start delay runs,
// those indices go into the offer table unasked and g's start timer is armed (startWaits). As in
// seacast-rs, this comes before the stopped pull's check: an offer of an index a probe exempts from
// it waits too, and the delay's end asks nothing of a group whose pull stopped.
func (e nodeOfferEnv[P]) Deferred(p P, m Have) bool {
	n := e.n
	if n.cfg.StartDelay <= 0 {
		return false
	}
	var want []uint32
	for _, i := range m.Bits.Indices() {
		if e.Wants(m.Group, i) && !e.Holds(m.Group, i) {
			want = append(want, i)
		}
	}
	if len(want) == 0 {
		return false
	}
	n.noteKnown(m.Group)
	if !n.startWaits(m.Group) {
		return false
	}
	for _, i := range want {
		n.addOffer(p, m.Group, i)
	}
	n.count(nrStartDeferred)
	return true
}
func (e nodeOfferEnv[P]) Wants(g GroupID, _ uint32) bool {
	return e.n.ownCovers(g.Type(), e.n.family(g))
}
func (e nodeOfferEnv[P]) Holds(g GroupID, i uint32) bool { return e.n.mine.Held(g, i) }
func (e nodeOfferEnv[P]) Gated(g GroupID, i uint32) bool {
	if e.n.stopPull(g) && !e.n.probeExempt(g, i) {
		e.n.count(nrStopPullDeclined)
		return true
	}
	if !e.n.authenticable(g) {
		e.n.meetGate(g) // an offer held back: the gate's opening asks for it
		return true
	}
	return false
}
func (e nodeOfferEnv[P]) Tied(p P, g GroupID, i uint32) bool { return e.n.ties.Tied(p, g, i) }
func (e nodeOfferEnv[P]) Parked(p P, g GroupID) bool         { return e.n.promises.Parked(p, g, e.n.now) }
func (e nodeOfferEnv[P]) Outstanding(p P, g GroupID, i uint32) bool {
	if e.n.outstanding(p, g, i) {
		e.n.count(nrAskOutstanding) // OfferCandidates passes the index over
		return true
	}
	return false
}
func (e nodeOfferEnv[P]) Intn(k int) int { return e.n.draws.OfferDraw(k) }
func (e nodeOfferEnv[P]) OverLimits(p P) bool {
	return e.n.cfg.IHaveLimits && e.n.ihave.Over(p, e.n.cfg.MaxIHaveMessages, e.n.cfg.MaxIHaveLength)
}
func (e nodeOfferEnv[P]) Asked(p P)                         { e.n.ihave.Ask(p) }
func (e nodeOfferEnv[P]) Fault(p P, f Fault)                { e.n.fault(p, f) }
func (e nodeOfferEnv[P]) AddOffer(p P, g GroupID, i uint32) { e.n.addOffer(p, g, i) }
func (e nodeOfferEnv[P]) LastResort(g GroupID, i uint32)    { e.n.lastResort(g, i) }
func (e nodeOfferEnv[P]) HoldBack(_ P, g GroupID, i uint32) { e.n.holdBack(g, i) }

// nodeRetryEnv is retry_offer's retryEnv, and the last resort's LastResortEnv: the ties, the park and
// a chunk's announcers are the node's, among its links, ranked alike (the larger link first beyond
// the ordered list). The pull stops as the group machine stops it, and has not started while the
// group's start delay runs (Config.StartDelay, which arms its timer). An ask counts as made only if the
// writer queued it. parked is the last resort's ask_parked: its wait for a candidate is counted. why
// is the reason its asks give the trace; the last resort's are AskWhyLastResort. With
// OneAskPerPeer, a peer with an ask of the group open is outstanding for each of its chunks, and an
// index with no announcer free waits: on the waiting list (Node.oneWait), or, given wait, where it
// was, *wait set. Nothing is asked of a group whose gate is closed: the retries, the take-up and the
// last resort leave it to the gate's opening (Authenticable).
type nodeRetryEnv[P cmp.Ordered] struct {
	n      *Node[P]
	parked bool
	why    AskWhy
	wait   *bool
	// capFirst caps a first ask (firstAskCapper): the gate's opening's retries.
	capFirst bool
}

func (e nodeRetryEnv[P]) mayFirstAsk(g GroupID, i uint32) bool {
	return !e.capFirst || e.n.askCapAllows(g, i)
}

// Authenticable says whether g's gate is open (seacast.md §4.2). A closed gate is recorded as met
// (markMet), as an offer held back there is (nodeOfferEnv.Gated), so that its opening asks g's
// ledger: HeaderValidated asks the ledger of the groups offered under its root whether met or not,
// and GroupKnown only of a group met. Unlike the offer, a retry or the last resort is no word of g,
// and records no known_at(g): after the sweep dropped it (forgetIdleKnown), a retry armed before
// would start g's delay early for the next offer.
func (e nodeRetryEnv[P]) Authenticable(g GroupID) bool {
	if e.n.authenticable(g) {
		return true
	}
	e.n.markMet(g)
	return false
}

func (e nodeRetryEnv[P]) Held(g GroupID, i uint32) bool { return e.n.mine.Held(g, i) }
func (e nodeRetryEnv[P]) Expired(g GroupID) bool        { return e.n.isExpired(g) }
func (e nodeRetryEnv[P]) Announcers(g GroupID, i uint32) []P {
	rank := func(P) uint64 { return 0 }
	if r, ok := e.n.draws.(AnnouncerRanker[P]); ok {
		rank = func(p P) uint64 { return r.AnnouncerRank(g, i, p) }
	}
	return slices.DeleteFunc(e.n.offers.Announcers(g, i, e.n.links, rank), func(p P) bool {
		return e.n.offerLapsed(p, g) // its offers of g past OfferTTL, not swept yet
	})
}
func (e nodeRetryEnv[P]) Parked(p P, g GroupID) bool         { return e.n.promises.Parked(p, g, e.n.now) }
func (e nodeRetryEnv[P]) Tied(p P, g GroupID, i uint32) bool { return e.n.ties.Tied(p, g, i) }
func (e nodeRetryEnv[P]) Outstanding(p P, g GroupID, i uint32) bool {
	return e.n.outstanding(p, g, i) || e.n.cfg.OneAskPerPeer && e.n.askOpen(p, g)
}
func (e nodeRetryEnv[P]) StopPull(g GroupID) bool { return e.n.stopPull(g) || e.n.startWaits(g) }

// stopPull is stop_pull[g] (seacast-lite.md §6.2): the group machine stopped g's asks.
func (n *Node[P]) stopPull(g GroupID) bool {
	s := n.m.Lookup(g)
	return s != nil && s.StopPull
}
func (e nodeRetryEnv[P]) RetryLater(g GroupID, i uint32) {
	e.n.count(nrRetryDeferred)
	if e.n.cfg.OneAskPerPeer {
		if e.wait != nil {
			*e.wait = true
			return
		}
		e.n.count(nrOneAskHeld)
		e.n.holdIndex(&e.n.oneWait, g, i)
		e.n.armBeat()
		return
	}
	n, tok := e.n, e.n.takeToken(g)
	n.after(TimerRetry, n.cfg.Window+n.cfg.RetrySlack, func() { n.retryIn(tok, i) })
}
func (e nodeRetryEnv[P]) Ask(p P, g GroupID, i uint32) {
	e.n.count(nrOfferRetry)
	e.countBeyond(p, g, i)
	e.n.traceAsk(p, g, i, e.why)
	if e.n.want(p, g, i) {
		e.n.noteAsk(p, g, i)
	}
}
func (e nodeRetryEnv[P]) LastResort(g GroupID, i uint32) { e.n.lastResort(g, i) }
func (e nodeRetryEnv[P]) AskParkedAfter(g GroupID, i uint32, d time.Duration) {
	if e.parked {
		e.n.count(nrLastResortDeferred)
	}
	n, tok := e.n, e.n.lastResorts.Armed(g, i)
	n.after(TimerLastResort, d, func() {
		if n.lastResorts.Armed(g, i) == tok { // else its arm went with its group, and a later one has its own timer
			n.askParked(g, i)
		}
	})
}
func (e nodeRetryEnv[P]) Enqueue(p P, g GroupID, i uint32) bool {
	e.n.count(nrLastResortAsk)
	e.countBeyond(p, g, i)
	e.n.traceAsk(p, g, i, AskWhyLastResort)
	ok := e.n.want(p, g, i)
	if ok {
		e.n.noteAsk(p, g, i)
	}
	if ok && e.Parked(p, g) {
		e.n.count(nrParkedAsked)
	}
	return ok
}

// countBeyond counts an ask of chunk i of g to p, a peer past the chunk's ordered list.
func (e nodeRetryEnv[P]) countBeyond(p P, g GroupID, i uint32) {
	if !slices.Contains(e.n.offers.List(g, i), p) {
		e.n.count(nrBeyondList)
	}
}

// nodeGossipEnv is the heartbeat gossip's gossipEnv, and the paced gossip's paceEnv. Its eligible
// links are those eligible on one of the node's types (gossipEligibleType), and with more than one
// type, or a type with Custody, a link is offered only the groups it is eligible for
// (gossipEligible); on a host mesh, those the host's Eligible names. Every group is gossiped (the
// payload's ANNOUNCE_EXTRA is SAMPLE), a link's interest is interest(p, g) without a host mesh and
// ALL on one, and every offer is sent.
type nodeGossipEnv[P cmp.Ordered] struct{ n *Node[P] }

func (e nodeGossipEnv[P]) Eligible() []P {
	n := e.n
	if n.mesh != nil {
		return n.mesh.Eligible(TypePayload)
	}
	var out []P
	for _, p := range n.links {
		if slices.ContainsFunc(n.relTypes(), func(t TypeID) bool { return n.gossipEligibleType(p, t) }) {
			out = append(out, p)
		}
	}
	return out
}
func (e nodeGossipEnv[P]) Sample(ps []P, k int) []P { return e.n.draws.GossipSample(ps, k) }
func (e nodeGossipEnv[P]) Connected(p P) bool       { return slices.Contains(e.n.links, p) }
func (e nodeGossipEnv[P]) Gossiped(GroupID) bool    { return true }
func (e nodeGossipEnv[P]) Interest(p P, g GroupID) *Bits {
	if e.n.mesh != nil {
		return nil
	}
	return e.n.interest(p, g)
}
func (e nodeGossipEnv[P]) Announce(p P, g GroupID, b Bits) {
	e.n.count(nrGossip)
	e.n.send(p, Have{Group: g, Bits: b, Offer: true}, 0)
}
func (e nodeGossipEnv[P]) targeted() bool {
	return e.n.gossipTo != nil || e.n.mesh == nil && (len(e.n.relTypes()) > 1 || e.n.anyCustody())
}
func (e nodeGossipEnv[P]) GossipTo(p P, g GroupID) bool {
	if e.n.gossipTo != nil {
		return e.n.gossipTo.GossipTo(p, g)
	}
	return e.n.gossipEligible(p, g)
}
func (e nodeGossipEnv[P]) batched() bool { return e.n.cfg.GossipOneEntry }

// AnnounceAll sends p the offers as one entry, each owed if the queue refuses it (GossipOneEntry).
func (e nodeGossipEnv[P]) AnnounceAll(p P, offers []Have) {
	n := e.n
	items := make([]EntryItem, len(offers))
	for k, h := range offers {
		n.count(nrGossip)
		items[k] = EntryItem{ID: n.item(), Msg: h}
	}
	end, up := n.ends[p]
	if !up { // no link to p: nothing is sent
		return
	}
	n.w.Enqueue(end, Entry{ID: n.entry(), Lane: LaneNormal, Items: items})
	if n.hooks.sent != nil {
		n.hooks.sent(p, nil)
	}
}

// nodeRelEnv is the relations' RelationEnv: the types the registry names, the config's relation
// parameters, the node's JOIN (ALL, or DERIVED with its custody count), its families with duty, and a
// link's cover of a family from its JOIN (relationscustody.go). A relation's message the writer takes
// or owes counts as sent.
type nodeRelEnv[P cmp.Ordered] struct{ n *Node[P] }

func (e nodeRelEnv[P]) Now() time.Time                       { return e.n.now }
func (e nodeRelEnv[P]) RunsType(t TypeID) bool               { _, ok := e.n.reg.Type(t); return ok }
func (e nodeRelEnv[P]) RelationParams(TypeID) RelationParams { return e.n.cfg.RelationParams }
func (e nodeRelEnv[P]) OurJoin(t TypeID) Join {
	j := Join{ObjectType: t, ForkDigest: e.n.cfg.ForkDigest, Interest: InterestAll, Duty: e.n.dutyFor(t),
		Colours: e.n.cfg.RelationParams.M}
	if k, ok := e.n.derivedCount(t); ok {
		j.Interest, j.CustodyCount = InterestDerived, k
	}
	return j
}
func (e nodeRelEnv[P]) Send(p P, m Message, _ bool) bool {
	return e.n.send(p, m, 0).Fate != Discarded
}
func (e nodeRelEnv[P]) HasRoom(P) bool                          { return true }
func (e nodeRelEnv[P]) Wake(P)                                  {}
func (e nodeRelEnv[P]) FamiliesWithDuty(t TypeID) []FamilyID    { return e.n.dutyFamilies(t) }
func (e nodeRelEnv[P]) WantsFamily(t TypeID, fam FamilyID) bool { return e.n.ownCovers(t, fam) }
func (e nodeRelEnv[P]) Covers(q P, _ TypeID, j Join, fam FamilyID) bool {
	return e.n.joinCovers(q, j, fam)
}
func (e nodeRelEnv[P]) FastUplink() bool         { return false }
func (e nodeRelEnv[P]) Sample(ps []P, k int) []P { return e.n.draws.RelationSample(ps, k) }

// Announce is join_push's announcement (seacast-lite.md §5.4's on_mesh_join): for each group of
// family fam of t the node stores, in the groups' order, an offer to p of the chunks it stores,
// less what p holds, was pushed or doesn't want (announce). Nothing of a group that expired or was
// dropped goes, and no empty offer. A relation has one colour (M = 1).
func (e nodeRelEnv[P]) Announce(p P, t TypeID, fam FamilyID, _ Colour) {
	n := e.n
	var gs []GroupID
	for g := range n.mine {
		if g.Type() != t || n.isExpired(g) || n.family(g) != fam {
			continue
		}
		if grp := n.m.Lookup(g); grp != nil && grp.State == groupInvalid {
			continue
		}
		gs = append(gs, g)
	}
	slices.Sort(gs)
	for _, g := range gs {
		if b := offerBits(n.peers, n.pushed, p, g, n.mine[g].Bits, n.interest(p, g)); len(b) > 0 {
			n.count(nrJoinPush)
			n.send(p, Have{Group: g, Bits: b, Offer: true}, 0)
		}
	}
}

// nodeSourceEnv is the source's sourceEnv for the group it publishes: its pool is every link, or
// with the node's relations its out-pushees, or every link when it has none, or with Stripe every
// link, or on a host mesh the host's source pool; a peer's interest is the node's (interest), its
// choice the node's draws', and a push noted is recorded as pushed.
type nodeSourceEnv[P cmp.Ordered] struct {
	n *Node[P]
	g GroupID
}

func (e nodeSourceEnv[P]) Pool(i uint32) []P {
	if e.n.mesh != nil {
		return e.n.pool(e.g, i, true, nil)
	}
	if e.n.cfg.Stripe { // [c13] every link
		return e.n.links
	}
	if e.n.cfg.Relations { // g's family and, at M = 1, its one colour
		if out := e.n.rel.outPushees(e.g.Type(), e.n.family(e.g), 0); len(out) > 0 {
			return out
		}
	}
	return e.n.links
}
func (e nodeSourceEnv[P]) Interest(p P) *Bits            { return e.n.interest(p, e.g) }
func (e nodeSourceEnv[P]) Choice(i uint32) PushChoice[P] { return e.n.pushChoice(e.g, i) }
func (e nodeSourceEnv[P]) NotePush(p P, i uint32) {
	en := e.n.pushRecord(p, e.g)
	en.Bits.Set(i)
}
