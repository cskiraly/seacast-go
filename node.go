package seacast

import (
	"cmp"
	"errors"
	"iter"
	"slices"
	"time"
)

// Node is one SEACAST node: its state and the rules that change it (seacast.md §4). A binding gives
// it the node's events (LinkUp, AttachQueue, Frame, Publish, Written and the rest) and writes what
// its Writer hands out. P is the binding's peer identity, ordered because the rules break ties by
// the larger peer id and walk peers in a fixed order.
//
// A Node runs on one goroutine and is not safe for concurrent use. Its Host and the host's
// authorities answer on that goroutine and never call back into the node.
type Node[P cmp.Ordered] struct {
	// mine is what the node holds, by group; peers and pushed are what each peer holds and what
	// the node pushed it.
	mine   Holdings
	peers  peerHoldings[P]
	pushed pushes[P]
	// asks are the asks the node has open, served the indices each peer was answered.
	asks   Asks[P]
	served served[P]
	// serveTx is the answers of each chunk to each peer against the retransmission limit, whichever
	// of the host's cache and the store had the copy (§4.5's serve_count), by group. A group's
	// counts go at its expiry, and a peer's when its link ends (seacast-lite.md §8.1).
	serveTx map[GroupID]map[askKey[P]]int
	// origin is the groups the node publishes, with its paced source.
	origin map[GroupID]*origin[P]
	// offers is the offer table: each link's offers, and each chunk's offerers in the order they
	// offered it, until it arrives.
	offers Offers[P]
	// promises is the asks written and not answered, and the parks; lastResorts the last
	// resort's count and timers.
	promises    Promises[P]
	lastResorts LastResorts[P]
	// queued is the node's asks a writer admitted and whose report the node has not taken, by
	// chunk and peer: the occurrence's item. With the promises it is seacast-lite.md §6.1's
	// outstanding. It is made with room for more than 8: below that Go allocates its first group at
	// the first insert, in a frame. recs is the receipts of the node's last enqueue of asks.
	queued map[askKey[P]]ItemID
	// lastOffer is each peer's last offer of a group, with OfferTTL or OfferGroupsPerPeer.
	lastOffer map[P]map[GroupID]time.Time
	recs      []ItemReceipt
	// ihave and heldBack are this heartbeat's IHAVE counts per peer and the asks they held back;
	// beat says whether the next heartbeat is armed.
	ihave    IHaveLimits[P]
	heldBack HeldBack
	beat     bool
	// capped is each group's indices the ask cap held back (Config.AskCap), or that one ask per
	// peer held back on an offer (Config.OneAskPerPeer), groups and indices in the order first held.
	capped []cappedGroup
	// oneOpen is, with OneAskPerPeer, the ask of each group open at each peer, and oneWait each
	// group's retries that found no announcer free, in the order they waited.
	oneOpen map[peerGroup[P]]openAsk
	oneWait []cappedGroup
	// history is the chunks forwarded or published in the last heartbeats.
	history gossipHistory
	// pace is the jobs the heartbeats queued for the paced gossip, and ticking says whether the
	// next tick is armed.
	pace    paceQueue[P]
	ticking bool
	// ties is the copies tied to a group whose gate is closed, and pending the copies kept.
	ties    Ties[P]
	pending Pending[P]
	// m is the group machine; rel the node's relations.
	m   *machine[struct{}]
	rel *Relations[P]
	// w is the node's writer; ends is each peer's link, and endPeer the peer at each end. links
	// is the peers linked, in the order their links came up.
	w        *Writer
	ends     map[P]End
	endPeer  map[End]P
	links    []P
	nextEnd  uint64
	nextItem ItemID
	nextOne  EntryID

	cfg  Config
	host Host
	reg  Registry
	// types is the types reg runs, in their numbers' order (relTypes).
	types []TypeID
	// seen and store are the host's authorities, nil where the node keeps its own: ids is the
	// node's record by chunk id, kept beside a host's seen cache too, and chunks its store.
	seen   SeenCache
	store  ChunkStore
	ids    map[string]idRec
	chunks map[GroupID]map[uint32]Chunk
	// rebuilt is the indices of each group the node holds from its own decode, not from the network.
	rebuilt map[GroupID]*Bits
	draws   Draws[P]
	// timers is the node's own timers, due from Deadline and run by Tick.
	timers timerHeap
	// cache, wireTopics, servePolicy, unwanted and pullPolicy are the host's authorities on answers
	// and asks, nil where it has none (frame.go).
	cache       MessageCache
	wireTopics  WireTopics
	servePolicy ServePolicy
	unwanted    UnwantedIDs
	pullPolicy  RequestPolicy
	// mesh is the host's mesh, nil where the node keeps the relations or none (mesh.go); subs is
	// each peer's subscriptions the host committed, with their JOINs. gossipTo is the host's
	// targets of the heartbeat's gossip, nil where every group goes to each peer drawn; linkJoins
	// its answer to JoinedByLink per type, nil where every link counts as joined.
	mesh      Mesh[P]
	gossipTo  GossipTargets[P]
	linkJoins LinkJoins
	// nodeIDs is the host's peers' node ids, nil where it gives none (custody.go); custodySets each
	// custody the node computed, by type, node id and count.
	nodeIDs     NodeIDs[P]
	custodySets map[custodyKey]Bits
	// worker runs the decodes, nil where the host runs none.
	worker DecodeWorker
	// validator runs level 1, nil where the node runs it at once (validate.go); validating is the
	// jobs it waits for, by number, validatingIDs the job of each id being validated, and heldDues
	// the promises that fell due while a copy of their chunk was with it.
	validator     Validator
	validating    map[uint64]validation[P]
	validatingIDs map[string]uint64
	heldDues      map[chunkKey][]heldDue[P]
	subs          map[P]map[Topic]Join
	// probes is each group's deferral on a claim (nodeprobe.go), and askedOf the node's own asks of each
	// peer by group, kept while ServeLimit or KeepAsked is set: a claimant's allowance, and Asked.
	probes  map[GroupID]*nodeProbe[P]
	askedOf map[GroupID]map[P]*Bits
	// probeServed is, as the claimant, each group's peers whose probe of it we answered (the cap), and
	// keptProbes each group's peers whose probe of an index we had not stored we keep, with the index
	// (nodeclaimant.go).
	probeServed map[GroupID]map[P]bool
	keptProbes  map[GroupID]map[P]uint32
	// standing is each group's standing requests by index, the peers waiting for the chunk in the
	// order they asked, and wantGroups each peer's places for groups not yet open that its WANTs
	// named, kept while WantGroupsPerPeer is set (standing.go).
	standing   map[GroupID]map[uint32][]P
	wantGroups map[P]map[GroupID]struct{}
	// fr is the frame open between Begin and End.
	fr IncomingFrame[P]
	// released says whether on_holding, for the holding at hand, released an index (Release): it
	// accepted the holding, which then goes to the writer.
	released bool
	// open is the groups known: open from the start (Known).
	open map[GroupID]bool
	// expired is the groups past their active lifetime (their tombstones), and lives the number of
	// each group's current lifetime, from lifeSeq: an Attempt's GroupToken. A lifetime is numbered
	// when a token is first taken of it, and at an expiry; the number goes with the tombstone, and no
	// later lifetime has it. op numbers the host's arrivals (Admit).
	expired map[GroupID]bool
	lives   map[GroupID]uint64
	lifeSeq uint64
	op      uint64
	// slot is the node's current slot, once slotKnown (AdvanceSlot), and regSlot the slot the node
	// met each group at, for the live window (LiveWindow).
	slot      uint64
	slotKnown bool
	regSlot   map[GroupID]uint64
	// kept is the attempts of the copies Admit kept for their gate, by id; gates is the openings
	// whose kept copies the host resumes, until FinishGate, numbered by gateSeq. met is the groups
	// whose closed gate something met: a copy deferred, or an offer held back (GroupKnown).
	kept    map[string]Attempt[P]
	gates   map[uint64]gateOpening
	gateSeq uint64
	met     map[GroupID]bool
	// firstChunk is when the node stored its first chunk of each group, kept with Config.PushPhase;
	// knownAt is when it learned of each group (known_at), and startArmed the groups whose start
	// timer is armed, kept with Config.StartDelay (phase.go). Each goes with its group's expiry.
	firstChunk map[GroupID]time.Time
	knownAt    map[GroupID]time.Time
	startArmed map[GroupID]bool
	// now is the time of the event the node is in.
	now time.Time
	// hooks are a test's views into the node's work.
	hooks nodeHooks[P]
	// trace is NodeOptions.Trace, or Config.Trace typed.
	trace func(TraceEvent[P])
}

// nodeHooks are a test's views into the node's work: each rule applied, and each send to a peer,
// with its asks.
type nodeHooks[P cmp.Ordered] struct {
	rule func(r nodeRule)
	sent func(p P, asks []AskItem)
	// armed and fired see each timer the node arms, and each it runs, with its kind and due time.
	armed, fired func(kind TimerKind, due time.Time)
}

// nodeRule names a rule the node applies, for a test's count.
type nodeRule uint8

const (
	nrSourceHolding nodeRule = iota
	nrSourceLead
	nrOriginAcked
	nrSourceStripe
	nrSourcePlan
	nrDefer
	nrTieWait
	nrResume
	nrGate
	nrAccept
	nrHolding
	nrAck
	nrForward
	nrForwardRel
	nrOffer
	nrOffered
	nrPeerHas
	nrRetry
	nrPromise
	nrLastResort
	nrAskParked
	nrHoldBack
	nrHeartbeat
	nrGossip
	nrPace
	nrServe
	nrServeStore
	nrExpiredDropped
	nrDupAcked
	nrDupUnacked
	nrRejected
	nrIgnored
	nrThrottled
	nrDelivered
	nrSubscribed
	nrRelationOpened
	nrJoinPush
	nrDecoded
	nrKept
	nrTied
	nrReleased
	nrValidate
	nrVerified
	nrClaimNoted
	nrProbeAsked
	nrProbeNone
	nrProbeRefused
	nrProbeNoVerdict
	nrVerdictPassed
	nrClaimVerified
	nrProbeKept
	nrProbeServed
	nrSlotRegress
	nrWindowExpired
	nrRepairGroup
	nrRepairPush
	nrRepairNoInterest
	nrRepairNotShort
	nrForwardSender
	nrForwardBeyond
	nrSourceBeyond
	nrFuture
	nrHeldBackRetried
	nrStopPullDeclined
	nrPromiseOpened
	nrPromiseBroken
	nrParked
	nrLastResortArmed
	nrLastResortDeferred
	nrLastResortAsk
	nrParkedAsked
	nrBeyondList
	nrOfferRetry
	nrPromiseClosedWithConn
	nrUnpushed
	nrOfferOwed
	nrAnswerOwed
	nrOwedSent
	nrExpiredDiscard
	nrAskOutstanding
	nrRetryDeferred
	nrPromiseClosedWithOffer
	nrAskDroppedWithOffer
	nrStandingKept
	nrStandingServed
	nrWantGroupRefused
	nrCellRebuilt
	nrDecodeFailed
	nrCancelled
	nrAskCapHeld
	nrAskCapRefill
	nrOneAskHeld
	nrOneAskFreed
	nrOfferUnadmitted
	nrSentOnce
	nrPushPhaseOver
	nrStartDeferred
	nrStartEnded
	nrFutureProjection
	nrRules
)

// NewNode makes a node that knows nothing yet: it runs cfg, notifies host, sends through w and runs
// the types reg names. It panics on a cfg it can't run, naming the first of these faults: with
// Relations, a RelationParams.M above 1, since the node's relation pools (the forward's, the
// source's, the repair's) read colour 0 only; a negative PushPhase or StartDelay; a strategy
// outside its type's set (AskOrder, RetryPeer, PushOrder, PushTieBreak); a Trace that is not a
// func(TraceEvent[P]); a LoneType other than the payload with Relations or on a host mesh; and
// TieHash on a host without NodeIDs. Config.Validate reports the faults of these that cfg shows by
// itself, as an error, and NewNodeWith returns them all.
func NewNode[P cmp.Ordered](cfg Config, host Host, w *Writer, reg Registry) *Node[P] {
	n, errs := newNode(cfg, host, w, reg, NodeOptions[P]{})
	if len(errs) > 0 {
		panic(errs[0].Error())
	}
	return n
}

// NodeOptions is what a node may be given beside its Config that names its peer type P. The zero
// value gives nothing.
type NodeOptions[P cmp.Ordered] struct {
	// Trace, where set, is told of each ask the node makes, with its reason, and of each chunk a
	// peer's frame carries, on the node's goroutine, as Config.Trace is; Config.Trace must then be
	// nil. It must not block or call the node.
	Trace func(TraceEvent[P])
}

// NewNodeWith makes a node as NewNode does, with opts, or returns its faults, joined (errors.Join):
// every fault that NewNode would panic on, in NewNode's order, and a trace hook given both as
// Config.Trace and as opts.Trace, whatever Config.Trace's type. That fault comes in the trace's
// place, after the fault of a Config.Trace of the wrong type and before the LoneType and TieHash
// faults. Unless the hook is given both ways, the first fault is the one NewNode names.
func NewNodeWith[P cmp.Ordered](cfg Config, host Host, w *Writer, reg Registry, opts NodeOptions[P]) (*Node[P], error) {
	n, errs := newNode(cfg, host, w, reg, opts)
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	return n, nil
}

// newNode makes the node of NewNode and NewNodeWith, or returns nil and the faults it found, in
// NewNode's order of checks, without asking reg anything.
func newNode[P cmp.Ordered](cfg Config, host Host, w *Writer, reg Registry, opts NodeOptions[P]) (*Node[P], []error) {
	var errs []error
	for _, err := range []error{cfg.coloursErr(), cfg.delayErr()} {
		if err != nil {
			errs = append(errs, err)
		}
	}
	errs = append(errs, cfg.strategyErrs()...)
	n := &Node[P]{mine: Holdings{}, peers: peerHoldings[P]{}, pushed: pushes[P]{}, served: served[P]{},
		origin: map[GroupID]*origin[P]{}, m: newMachine[struct{}](), rel: NewRelations[P](), w: w,
		ends: map[P]End{}, endPeer: map[End]P{}, cfg: cfg, host: host, reg: reg, ids: map[string]idRec{},
		chunks: map[GroupID]map[uint32]Chunk{}, rebuilt: map[GroupID]*Bits{}, draws: randDraws[P]{}, open: map[GroupID]bool{},
		queued: make(map[askKey[P]]ItemID, 16), recs: make([]ItemReceipt, 0, 8), subs: map[P]map[Topic]Join{}}
	n.trace = opts.Trace
	if cfg.Trace != nil {
		f, ok := cfg.Trace.(func(TraceEvent[P]))
		if !ok {
			errs = append(errs, errTraceType)
		}
		if opts.Trace != nil {
			errs = append(errs, errTraceTwice)
		}
		if ok && opts.Trace == nil {
			n.trace = f
		}
	}
	if s, ok := host.(SeenCache); ok {
		n.seen = s
	}
	if s, ok := host.(ChunkStore); ok {
		n.store = s
	}
	if d, ok := host.(Draws[P]); ok {
		n.draws = d
	}
	n.cache, _ = host.(MessageCache)
	n.wireTopics, _ = host.(WireTopics)
	n.servePolicy, _ = host.(ServePolicy)
	n.unwanted, _ = host.(UnwantedIDs)
	n.pullPolicy, _ = host.(RequestPolicy)
	n.mesh, _ = host.(Mesh[P])
	if err := cfg.loneTypeErr(n.mesh != nil); err != nil {
		errs = append(errs, err)
	}
	n.gossipTo, _ = host.(GossipTargets[P])
	n.linkJoins, _ = host.(LinkJoins)
	n.nodeIDs, _ = host.(NodeIDs[P])
	if cfg.PushTieBreak == TieHash && n.nodeIDs == nil {
		errs = append(errs, errTieHash)
	}
	n.worker, _ = host.(DecodeWorker)
	n.validator, _ = host.(Validator)
	if len(errs) > 0 {
		return nil, errs // the Registry is the caller's: it is not asked for a node that won't run
	}
	if reg != nil {
		for t := range 256 {
			if _, ok := reg.Type(TypeID(t)); ok {
				n.types = append(n.types, TypeID(t)) // lint:ignore uintcast -- below 256.
			}
		}
	}
	return n, errs
}

// ConnDirection is which side opened a link's connection.
type ConnDirection uint8

const (
	ConnUnknown  ConnDirection = iota // not known
	ConnInbound                       // the peer opened it
	ConnOutbound                      // this node opened it
)

// OpenRequest names an open the node asked for. It is opaque, and empty while the node opens no
// link itself.
type OpenRequest struct{}

// LinkUp is a link to p coming up: its end, made known to the writer. With the node's relations it
// sends its JOIN (§4.1's send_join), owed until a queue is attached.
func (n *Node[P]) LinkUp(now time.Time, p P, _ ConnDirection, _ *OpenRequest) Link {
	n.now = now
	n.nextEnd++
	e := End{kind: ExchangeLink, number: n.nextEnd, generation: 1}
	n.ends[p], n.endPeer[e] = e, p
	n.links = append(n.links, p)
	n.w.open(e)
	if n.cfg.Relations {
		n.joinLink(p)
		n.armBeat() // the relations are kept at each heartbeat (§4.8)
	}
	if n.ages() {
		n.armBeat() // what the peer says and is sent ages at each heartbeat
	}
	return Link{end: e}
}

// AttachQueue gives end its storage: the writer takes entries for it from q, and what the node owes
// the peer is queued, the answers of its kept probes among it. q serves end alone, and while it is
// attached only the writer puts entries into it: the writer keeps, beside q, which groups' asks q
// may hold. The entries q holds at the attach are the writer's from then on, as Enqueue's are: the
// caller changes none of their items, nor what an item's Ask points to.
func (n *Node[P]) AttachQueue(now time.Time, end End, q Queue) QueueRef {
	n.now = now
	ref := n.w.attach(end, q)
	if p, ok := n.endPeer[end]; ok {
		n.rel.QueueOwedRelations(n.relEnv(), p)
		n.serveKeptOf(p)
		n.serveStandingOf(p)
	}
	return ref
}

// DetachQueue takes q's storage away; what the writer owes the end stays for the next queue.
func (n *Node[P]) DetachQueue(now time.Time, q QueueRef) {
	n.now = now
	n.w.detach(q)
}

// LinkDown is l's link closing (seacast-lite.md §8.1): the peer's state goes through peerGone, its
// relations through Relations.Close, its answer counts, and its end and what the writer keeps for it
// go.
func (n *Node[P]) LinkDown(now time.Time, l Link) {
	n.now = now
	p, ok := n.endPeer[l.end]
	if !ok {
		return
	}
	closed := peerGone(peerState[P]{Holdings: n.peers, Pushes: n.pushed, Offers: &n.offers, Asks: &n.asks,
		LastResorts: &n.lastResorts, Promises: &n.promises, IHave: &n.ihave, Ties: &n.ties}, p)
	for range closed {
		n.count(nrPromiseClosedWithConn)
	}
	n.forgetOneAskPeer(p)
	delete(n.lastOffer, p)
	n.forgetServed(p)
	n.probesClose(p)
	n.claimantClose(p)
	n.standingClose(p)
	n.rel.Close(p)
	delete(n.subs, p)
	for k := range n.queued {
		if k.p == p {
			delete(n.queued, k)
		}
	}
	n.links = slices.DeleteFunc(n.links, func(q P) bool { return q == p })
	delete(n.ends, p)
	delete(n.endPeer, l.end)
	n.w.close(l.end)
}

// Peer is the peer at end, if a link to it is up.
func (n *Node[P]) Peer(end End) (P, bool) {
	p, ok := n.endPeer[end]
	return p, ok
}

// Relation is the node's relation of type t for the colour c of family fam: the peers it pushes
// (push_out) and the peers that push it (push_in), each sorted. Without Config.Relations both are
// empty. A measurement reads it, on the node's goroutine. The lists are the caller's.
func (n *Node[P]) Relation(t TypeID, fam FamilyID, c Colour) (out, in []P) {
	return n.rel.OutPushees(t, fam, c), n.rel.InPushers(t, fam, c)
}

// Asked reports whether the node queued an ask of index i of g to p, on any link to p, whatever its
// write's fate. It is false once g has expired, and always false without Config.KeepAsked or
// Config.ServeLimit, which keep the record.
func (n *Node[P]) Asked(p P, g GroupID, i uint32) bool {
	b := n.askedOf[g][p]
	return b != nil && b.Has(i)
}

// Known makes g known: its group is open from now on (in T_of), so its first chunk opens nothing.
// With Config.StartDelay, it is known_at(g), as seacast-rs stamps it at the group's open.
func (n *Node[P]) Known(now time.Time, g GroupID) {
	n.now = now
	n.noteKnown(g)
	n.open[g] = true
	n.releaseWantGroup(g)
	n.dropWantsBeyond(g)
}

// Frame is one frame from the peer at end (§4's on_frame), through the frame's stages (Begin): its
// JOINs, then its chunks, then its offers, which make asks, then its asks, which make answers, then
// its GRAFTs and PRUNEs, then its holdings, and one response (End). The frame counts once against
// the offer-bearing frames if an offer's type is one the link has joined; each offer's candidates
// are drawn and selected in turn, so the next sees the limits the last left. Without AskOnOffer an
// offer is only checked (validHave). An index is answered once a frame, and counted once, however
// many of its WANTs name it (§4.5). The node keeps none of f, the slice, but may keep the chunks it
// carries, their slices uncopied, for as long as it holds them (wire.Chunk): the caller doesn't
// change their bytes after the call.
func (n *Node[P]) Frame(now time.Time, end End, f Frame) {
	fr := n.Begin(now, end)
	defer fr.End(HostParts{})
	if !fr.live {
		return
	}
	p := fr.p
	ms := []Message(f)
	for _, m := range ms {
		if j, ok := m.(Join); ok {
			fr.join(j)
		}
	}
	for _, m := range ms {
		if c, ok := m.(Chunk); ok {
			fr.chunk(c)
		}
	}
	if n.cfg.AskOnOffer {
		for _, m := range ms {
			if h, ok := m.(Have); ok && h.Offer && n.joined(p, h.Group.Type()) {
				fr.OfferLimits(true) // §4.3's limits count the offer-bearing frames
				break
			}
		}
	}
	for _, m := range ms {
		h, ok := m.(Have)
		if !ok || !h.Offer {
			continue
		}
		idx := fr.recordOffer(h)
		drawOrder(idx, nodeOfferEnv[P]{n})
		n.orderAsks(h.Group, idx)
		for _, i := range idx {
			fr.selectChunk(OfferCandidate{Cell: Projection{Group: h.Group, Index: i}})
		}
	}
	scanned, probed := false, false // the frame holds an ask marked a probe, looked for at its first WANT
	for _, m := range ms {
		w, ok := m.(Want)
		if !ok || !wantGroup(nodeWantEnv[P]{n}, p, w.Group) {
			continue
		}
		if !scanned {
			scanned, probed = true, anyProbe(ms)
		}
		for _, i := range w.Bits.Indices() {
			k := chunkKey{w.Group, i}
			if slices.Contains(fr.taken, k) {
				continue // §4.5: an index is answered once a frame, the index asked
			}
			probe := w.Probe || probed && probedIn(ms, w.Group, i)                    // (R5) the frame's probe of the index
			if c, _, _, ok := fr.serve(w.Group, i, "", probe, w.Standing, true); ok { // and an id once
				fr.answers = append(fr.answers, c)
				fr.taken = append(fr.taken, k)
			}
		}
	}
	for _, m := range ms { // §4's on_frame: every GRAFT, then every PRUNE
		if _, ok := m.(Graft); ok {
			fr.relation(RelationChange{Message: m})
		}
	}
	for _, m := range ms {
		if _, ok := m.(Prune); ok {
			fr.relation(RelationChange{Message: m})
		}
	}
	for _, m := range ms {
		if h, ok := m.(Have); ok && !h.Offer {
			fr.holding(h)
		}
	}
}

// respond is seacast-lite.md §4.1's respond: each answer an entry of its own, recorded as pushed and
// marked an answer, the asks riding on the first; without answers the asks are one entry. A refused
// answer is owed by the writer. With Retry each ask arms its retry; its promise opens when it is
// written (Written).
func (n *Node[P]) respond(p P, asks []AskItem, answers []Chunk) {
	if len(asks) == 0 && len(answers) == 0 {
		return
	}
	end := n.ends[p]
	if n.w.whole(end) {
		n.respondWhole(p, end, asks, answers, HostParts{})
		return
	}
	// ctl is the asks' items, with a place first for the answer they ride on; held is the asks
	// they point to. One ask takes one allocation for both.
	var ctl []EntryItem
	var held []AskItem
	switch len(asks) {
	case 0:
	case 1:
		b := &struct {
			items [2]EntryItem
			ask   [1]AskItem
		}{ask: [1]AskItem{asks[0]}}
		ctl, held = b.items[:], b.ask[:]
	default:
		ctl, held = make([]EntryItem, 1+len(asks)), append([]AskItem(nil), asks...)
	}
	for k := range held {
		ctl[1+k] = EntryItem{ID: held[k].Item, Ask: &held[k]}
	}
	if len(held) > 0 && len(answers) == 0 {
		rec := n.receipts(len(held))
		n.w.enqueueEntry(end, Entry{ID: n.entry(), Lane: LaneNormal, Items: ctl[1:]}, rec)
		n.noteQueued(p, ctl[1:], rec)
	}
	for k, c := range answers {
		e := n.pushRecord(p, c.Group)
		e.Bits.Set(c.Index)
		it := EntryItem{ID: n.item(), Msg: c, Marks: MarkSolicited}
		if k == 0 && len(held) > 0 {
			ctl[0] = it
			rec := n.receipts(len(ctl))
			n.w.enqueueEntry(end, Entry{ID: n.entry(), Lane: LaneNormal, Items: ctl}, rec)
			n.noteQueued(p, ctl, rec)
		} else {
			n.w.enqueueOne(end, n.entry(), LaneNormal, it)
		}
	}
	if n.hooks.sent != nil {
		n.hooks.sent(p, held)
	}
	n.armRetries(asks)
}

// respondWhole is respond as one logical entry, the answers first and the asks after them, for a
// queue that splits its own fragments (seacast.md §4's one reply), for no queue, or for a reply
// with the host's parts: its answers before the node's, its controls last.
func (n *Node[P]) respondWhole(p P, end End, asks []AskItem, answers []Chunk, extra HostParts) {
	held := append([]AskItem(nil), asks...)
	items := make([]EntryItem, 0, len(extra.Answers)+len(answers)+len(held)+len(extra.Controls))
	for _, w := range extra.Answers {
		items = append(items, EntryItem{ID: n.item(), Wire: w, Marks: MarkData})
	}
	for _, c := range answers {
		e := n.pushRecord(p, c.Group)
		e.Bits.Set(c.Index)
		items = append(items, EntryItem{ID: n.item(), Msg: c, Marks: MarkSolicited})
	}
	for k := range held {
		items = append(items, EntryItem{ID: held[k].Item, Ask: &held[k]})
	}
	for _, w := range extra.Controls {
		items = append(items, EntryItem{ID: n.item(), Wire: w})
	}
	a := n.w.Enqueue(end, Entry{ID: n.entry(), Lane: LaneNormal, Items: items})
	n.noteQueued(p, items, a.Items)
	n.simulated(p, a.Simulated)
	if n.hooks.sent != nil {
		n.hooks.sent(p, held)
	}
	n.armRetries(asks)
}

// simulated takes the asks a binding's loss took at their send as written to p at each instant, in
// order (Admitted.Simulated): each is one of the node's asks of p, and opens its promise as a written
// ask does. A probe among them starts nothing: its wait starts at a write of its bytes.
func (n *Node[P]) simulated(p P, lws []LocalWrite) {
	for _, lw := range lws {
		for _, a := range lw.Asks {
			if a.Ask.Stock {
				continue // the host's, whose promise is its own
			}
			n.noteAsked(p, a.Ask.Cell.Group, a.Ask.Cell.Index)
			n.askWritten(p, a, lw.At, n.cfg.Retry)
		}
	}
}

// want asks p for chunk i of g: the retry's ask, an entry of its own.
func (n *Node[P]) want(p P, g GroupID, i uint32) bool {
	asks := [1]AskItem{indexAsk(n.item(), g, i)}
	n.respond(p, asks[:], nil)
	id, ok := n.queued[askKeyOf(p, asks[0])]
	return ok && id == asks[0].Item
}

// armRetries arms, with Retry, each of the node's asks' retry for when its window has closed.
func (n *Node[P]) armRetries(asks []AskItem) {
	if !n.cfg.Retry {
		return
	}
	for _, a := range asks {
		if a.Ask.Stock {
			continue
		}
		tok, i := n.takeToken(a.Ask.Cell.Group), a.Ask.Cell.Index
		n.after(TimerRetry, n.cfg.Window+n.cfg.RetrySlack, func() { n.retryIn(tok, i) })
	}
}

// PublishInput is what the node publishes: every chunk of one group, by index. Scheduler, when set,
// orders the pushes: the node adds each to it and sends what it yields, in its order.
type PublishInput struct {
	Shards    []Chunk
	Scheduler BatchScheduler
}

// BatchScheduler orders a publication's pushes, as a binding's scheduler of its RPCs does. Add takes
// each push sourcePlan chooses, in its order: an entry of one chunk for end, with the chunk's
// id. All yields the entries to send, in the order to send them. It may merge a peer's entries into
// one, and leave out what the peer no longer wants.
type BatchScheduler interface {
	Add(end End, id string, entry Entry)
	All() iter.Seq2[End, Entry]
}

// PublishResult is a publish's outcome.
type PublishResult struct {
	// PeersAdmitted is the number of peers at least one of whose entries the writer admitted: by
	// Admitted.RPCOK with a Scheduler, and by each push's receipt without one.
	PeersAdmitted int
	// Refused says the node refused the input (Outcome is PublishRefused).
	Refused bool
	// Outcome says how the publish ended. A driver whose Publish returns an error returns the zero
	// result with it, whose Outcome is none of the values below.
	Outcome PublishOutcome
}

// PublishOutcome is how a publish ended. Its zero value is no outcome: a result the node didn't make.
type PublishOutcome uint8

// For the last three outcomes, the node stores, registers and sends nothing: the publish only
// takes its time as the node's clock.
const (
	// PublishDone is a group the node took up, with PeersAdmitted at least 1.
	PublishDone PublishOutcome = iota + 1
	// PublishNoPeer is a group the node took up with PeersAdmitted 0: the writer admitted no entry
	// of it, as for a node with no link. The node holds the chunks, and may still send their holding
	// or offers.
	PublishNoPeer
	// PublishEmpty is an input that held no chunk.
	PublishEmpty
	// PublishRefused is an input whose chunks are not all of one group, or whose chunk at place k
	// has an index other than k. A group's first n chunks in order are not refused: the node takes
	// them up as the group, of n chunks.
	PublishRefused
	// PublishExpired is a group that has expired, which the node doesn't take up again.
	PublishExpired
)

// Publish is the source (seacast-lite.md §5.1): it holds every chunk and pushes each to the links
// sourcePlan chooses, SourceR of them (R_NODE when zero). A group that expired is not published.
// Without Paced its whole holding goes to every link first, or on a host mesh to the group's scope;
// with it, each link's first chunk follows its lead. With a Scheduler the pushes go in its order,
// and with Paced a link's lead goes in the first entry the scheduler yields for it. With Paced and
// SourceOffersPublish the offers follow the pushes (offerAtPublish). An input that is not one
// group's chunks, chunk i at place i, is refused. For an input that is empty, refused or of an
// expired group, the node stores, registers and sends nothing (PublishOutcome). The node keeps the
// chunks it publishes as Frame keeps a frame's, their slices uncopied: the caller doesn't change
// their bytes after the call.
func (n *Node[P]) Publish(now time.Time, in PublishInput) PublishResult {
	n.now = now
	if len(in.Shards) == 0 {
		return PublishResult{Outcome: PublishEmpty}
	}
	if !byIndex(in.Shards) {
		return PublishResult{Refused: true, Outcome: PublishRefused}
	}
	if n.isExpired(in.Shards[0].Group) {
		return PublishResult{Outcome: PublishExpired} // publish: an expired group is not taken up again
	}
	n.register(in.Shards[0].Group)
	r := n.cfg.SourceR
	if r == 0 {
		r = n.cfg.RNode
	}
	rule := nrSourcePlan
	if n.cfg.Stripe && n.mesh == nil {
		rule = nrSourceStripe // the plan's pool is every link (nodeSourceEnv)
	}
	admitted := n.publish(in.Shards, func(g GroupID) ([][]P, []sourceSend[P]) {
		count := uint32(len(in.Shards)) // lint:ignore uintcast -- a group's chunk count.
		targets, sends := sourcePlan(nodeSourceEnv[P]{n, g}, n.peers, n.pushed, g, count, r)
		return n.withBeyond(g, targets, sends)
	}, rule, in.Scheduler)
	if admitted == 0 {
		return PublishResult{Outcome: PublishNoPeer}
	}
	return PublishResult{PeersAdmitted: admitted, Outcome: PublishDone}
}

// byIndex says whether chunks are one group's, chunk i at place i: the plan counts the group's chunks
// by the input's length, and takes chunk i from place i.
func byIndex(chunks []Chunk) bool {
	g := chunks[0].Group
	for i, c := range chunks {
		if c.Group != g || int(c.Index) != i {
			return false
		}
	}
	return true
}

// withBeyond adds to the source's plan for g the host's peers beyond the push budget (MeshBeyond),
// after each chunk's targets chosen, and orders the sends again (copyOrder).
func (n *Node[P]) withBeyond(g GroupID, targets [][]P, sends []sourceSend[P]) ([][]P, []sourceSend[P]) {
	if _, ok := n.mesh.(MeshBeyond[P]); !ok {
		return targets, sends
	}
	added := false
	for k := range targets {
		i := uint32(k) // lint:ignore uintcast -- a chunk index, below the group's count.
		for _, p := range n.beyond(PushQuery{Group: g, Index: i, Source: true}) {
			if !slices.Contains(targets[k], p) {
				n.count(nrSourceBeyond)
				targets[k] = append(targets[k], p)
				added = true
			}
		}
	}
	if !added {
		return targets, sends
	}
	return targets, copyOrder(targets)
}

// sourceMarks is the marks of the source's push of each send of g: a push, own with OwnFirst, and
// owed as an offer when the queue refuses it if the peer is in the chunk's source_pool (seacast.md
// §4.7's unpush), as it stands at the send.
func (n *Node[P]) sourceMarks(g GroupID) func(sourceSend[P]) ChunkMarks {
	base := MarkPush
	if n.cfg.OwnFirst {
		base |= MarkOwn
	}
	pools := map[uint32][]P{}
	return func(s sourceSend[P]) ChunkMarks {
		pool, ok := pools[s.Index]
		if !ok {
			pool = n.sourcePool(g, s.Index)
			pools[s.Index] = pool
		}
		if slices.Contains(pool, s.Peer) {
			return base | MarkOweOffer
		}
		return base
	}
}

// publish is Publish with the choice of whom each chunk goes to, the rule that counts its pushes and
// the scheduler, if any. It answers the peers that at least one entry was admitted to.
func (n *Node[P]) publish(chunks []Chunk, plan func(g GroupID) ([][]P, []sourceSend[P]), r nodeRule, sched BatchScheduler) int {
	for _, c := range chunks {
		n.hold(c)
		n.remember(c)
	}
	n.releaseWantGroup(chunks[0].Group)
	n.standBeyond(chunks[0].Group, uint32(len(chunks))) // lint:ignore uintcast -- a group's chunk count.
	for _, c := range chunks {
		n.serveStanding(c.Group, c.Index)   // §4.10: the WANTs that came before the chunks
		n.serveKeptProbes(c.Group, c.Index) // (R5) a probe kept while we decoded: its cell is stored (§4.6)
	}
	g := chunks[0].Group
	n.m.Published(n.env(), g)
	targets, sends := plan(g)
	var o *origin[P]
	if n.cfg.Paced {
		o = &origin[P]{}
		n.origin[g] = o
		for _, c := range chunks {
			o.Plan(c.Index, targets[c.Index])
		}
	} else {
		n.count(nrSourceHolding)
		to := n.links
		if n.mesh != nil {
			to = n.mesh.Scope(g)
		}
		n.sendHolding(g, to)
	}
	marks := n.sourceMarks(g)
	if sched != nil {
		for _, s := range sends {
			n.count(r)
			if end, up := n.ends[s.Peer]; up {
				c := chunks[s.Index]
				it := EntryItem{ID: n.item(), Msg: c, Marks: marks(s)}
				sched.Add(end, n.host.ChunkID(c), Entry{ID: n.entry(), Lane: LaneNormal, Items: []EntryItem{it}})
			}
		}
		admitted := n.drain(g, o, sched)
		if o != nil && n.cfg.SourceOffersPublish {
			n.offerAtPublish(g, targets)
		}
		return admitted
	}
	var admitted []P
	for _, s := range sends {
		if o != nil {
			if b, ok := o.Lead(s.Peer, s.Index); ok {
				n.count(nrSourceLead)
				all, done := originClaims(b, n.indexCount(g))
				n.send(s.Peer, Have{Group: g, Bits: b, ClaimAll: all, Complete: done}, 0)
			}
		}
		n.count(r)
		if n.pushMarked(s.Peer, chunks[s.Index], marks(s)) && !slices.Contains(admitted, s.Peer) {
			admitted = append(admitted, s.Peer)
		}
	}
	if o != nil && n.cfg.SourceOffersPublish {
		n.offerAtPublish(g, targets)
	}
	return len(admitted)
}

// offerAtPublish is publish's offers at SOURCE_OFFERS = PUBLISH (seacast-lite.md §5.1): each peer of
// the source pool is offered the chunks of g not planned to be pushed to it, in one offer, less what
// it holds or doesn't want (announce). targets is each chunk's planned peers, by index. A planned push
// the queue refused is owed as an offer already (§5.2), so it is not offered here.
func (n *Node[P]) offerAtPublish(g GroupID, targets [][]P) {
	var order []P
	bits := map[P]*Bits{}
	for k, t := range targets {
		i := uint32(k) // lint:ignore uintcast -- a chunk index, below the group's count.
		for _, p := range n.sourcePool(g, i) {
			if slices.Contains(t, p) {
				continue
			}
			b, ok := bits[p]
			if !ok {
				b = &Bits{}
				bits[p] = b
				order = append(order, p)
			}
			b.Set(i)
		}
	}
	for _, p := range order {
		if b := offerBits(n.peers, n.pushed, p, g, *bits[p], n.interest(p, g)); len(b) > 0 {
			n.send(p, Have{Group: g, Bits: b, Offer: true}, 0)
		}
	}
}

// originWritten is origin_written (seacast-lite.md §5.1, §7.2) for the chunks a written batch
// carried, at SOURCE_OFFERS = PUBLISH: a chunk of a group the node publishes with Paced, written for
// the first time, joins the source's holding, which then goes to the group's scope, once per group.
func (n *Node[P]) originWritten(items []EntryItem) {
	var grown []GroupID
	for _, it := range items {
		c, ok := it.chunk()
		if !ok {
			continue
		}
		if o := n.origin[c.Group]; o != nil && o.Written(c.Index) && !slices.Contains(grown, c.Group) {
			grown = append(grown, c.Group)
		}
	}
	for _, g := range grown {
		n.sendHolding(g, n.scope(g))
	}
}

// drain sends what sched yields, in its order (the binding's scheduler of the publication's RPCs):
// each entry's chunks are recorded as pushed when it goes to the writer, and unpushed where their
// receipts say so, as push does. With o, Paced's origin, a peer's lead holding goes first in the
// first entry yielded for it, naming the first chunk of it. It answers the peers that at least one
// entry was admitted to (RPCOK).
func (n *Node[P]) drain(g GroupID, o *origin[P], sched BatchScheduler) int {
	var admitted []P
	for end, e := range sched.All() {
		p, ok := n.endPeer[end]
		if !ok {
			continue // the link went meanwhile
		}
		first := e.chunkItem()
		if first < 0 {
			continue
		}
		if o != nil {
			c, _ := e.Items[first].chunk()
			if b, ok := o.Lead(p, c.Index); ok {
				n.count(nrSourceLead)
				all, done := originClaims(b, n.indexCount(g))
				lead := EntryItem{ID: n.item(), Msg: Have{Group: g, Bits: b, ClaimAll: all, Complete: done}}
				e.Items = append([]EntryItem{lead}, e.Items...)
			}
		}
		var xs [][]Projection
		for _, it := range e.Items {
			if c, ok := it.chunk(); ok {
				xs = append(xs, n.notePush(p, c))
			}
		}
		a := n.w.Enqueue(end, e)
		k := 0
		for j, it := range e.Items {
			if c, ok := it.chunk(); ok {
				n.unpushRefused(p, c, xs[k], a.Items[j])
				k++
			}
		}
		if n.hooks.sent != nil {
			n.hooks.sent(p, nil)
		}
		if a.RPCOK && !slices.Contains(admitted, p) {
			admitted = append(admitted, p)
		}
	}
	return len(admitted)
}

// BlockInstalled is the gate's opening for root (seacast-lite.md §4.2's on_block_installed):
// committed is the group the root commits, and every group under the root is released. The node
// files a copy that waits, and its sender's tie, under the group's key (nodeTieEnv), as the
// gossipsub binding does, where seacast-lite.md files them under the block's root: so root is the
// committed group's key. The copies Frame kept resume level 1 at once; those of the host's pipeline
// come back to the host (GateWork). A group whose header's opening is still in progress (it waits
// for the host's FinishGate or for verdicts) is that opening's: on_header_validated runs at once in
// the spec, so the installation finds its ties released already, and here leaves them to it.
func (n *Node[P]) BlockInstalled(now time.Time, root [32]byte, committed GroupID) GateWork[P] {
	n.now = now
	n.count(nrGate)
	commits := func(g GroupID) bool { return g == committed }
	delete(n.met, committed)
	gate := func(g GroupID) bool { return !n.headerOpening(root, g) }
	return n.openGate(root, commits, gate, []GroupID{committed}, true)
}

// headerOpening says whether a header's opening of root still in progress releases g: one of
// HeaderValidated or GroupKnown, not of an installation.
func (n *Node[P]) headerOpening(root [32]byte, g GroupID) bool {
	for _, o := range n.gates {
		if !o.block && o.root == root && o.gate(g) {
			return true
		}
	}
	return false
}

// Written is the writer's report for end, on the node's goroutine: a written ask opens its promise
// (with Retry), PROMISE after its write, and a written probe still unsettled starts its own
// (probeWritten). An evicted ask opens none; its retry is armed already. A queue that evicted a
// relation is reported to the host.
func (n *Node[P]) Written(now time.Time, end End, r Report) {
	n.now = now
	// seacast.md's window_timeout: origin_acked, also when the link closed since. The room's Close
	// times the closed queue's flights out at once, so a chunk whose copies all went with their
	// connections is acknowledged at the first close (seacast.md §4.7's open case of a chunk never
	// acknowledged, which an implementation may close this way). A flight of a group
	// that expired since finds no origin, and Publish starts none after the expiry: the tombstone
	// stands for the flight's group token.
	if r.Kind == ReportTimedOut {
		for _, f := range r.Chunks {
			nodeHoldEnv[P]{n}.OriginAcked(f.Group, f.Index)
		}
		return
	}
	if r.Kind == ReportWritten && n.cfg.SourceOffersPublish {
		n.originWritten(r.Written) // also when the link closed since: the chunks left
	}
	p, ok := n.endPeer[end]
	if !ok {
		return
	}
	switch r.Kind {
	case ReportWritten, ReportFailed:
		// Each ask of the batch is queued no longer. A written one opens its promise if the node
		// still kept it queued: not if its chunk came meanwhile (close_promises). A report from a
		// queue no longer the end's opens none: the stream it was written to was replaced, and the
		// ask may never have reached the peer.
		// An ask the queue's loss took at the pop was written, lost on the wire, as far as the node
		// can tell (AskLoss).
		open := r.Kind == ReportWritten && n.cfg.Retry && n.w.isCurrent(r.Queue)
		at := r.At
		written := func(a AskItem) {
			if a.Ask.Stock {
				return // the host's, whose promise is its own
			}
			if n.unqueue(p, a) {
				n.askWritten(p, a, at, open)
			}
		}
		r.WrittenAsks(written)
		r.lostAsks(written)
		r.LiveProbes(func(a AskItem) { n.probeWritten(p, a.Ask.Cell.Group, a.Ask.Cell.Index, at) })
	case ReportEvicted, ReportRetired:
		if r.RelationEvicted {
			n.host.Event(NodeEvent{Kind: EventRelationEvicted, End: end})
		}
		for _, a := range r.EvictedAsks {
			if !a.Ask.Stock {
				n.unqueue(p, a)
				n.w.forgetDropped(end, a.Item)
			}
		}
		n.unpushedLate(p, end, r.Unpushed)
	case ReportUnpushed:
		n.unpushedLate(p, end, r.Unpushed)
	}
}

// askWritten is our ask a of p written at at. With open, it opens its promise, PROMISE after the
// write; a probe's promise is its own (probeWritten).
func (n *Node[P]) askWritten(p P, a AskItem, at time.Time, open bool) {
	if !open || a.Ask.Flags.Probe {
		return
	}
	g, i := a.Ask.Cell.Group, a.Ask.Cell.Index
	if n.promises.Open(g, i, p, at) {
		n.count(nrPromiseOpened)
		n.after(TimerPromise, max(0, n.cfg.Promise-n.now.Sub(at)), func() { n.promiseDue(g, i, p, at) })
	}
}

// askKey is an ask of chunk k from p.
type askKey[P cmp.Ordered] struct {
	k chunkKey
	p P
}

func askKeyOf[P cmp.Ordered](p P, a AskItem) askKey[P] {
	return askKey[P]{chunkKey{a.Ask.Cell.Group, a.Ask.Cell.Index}, p}
}

// noteQueued keeps the asks among items that the writer queued, by their receipts rec.
func (n *Node[P]) noteQueued(p P, items []EntryItem, rec []ItemReceipt) {
	for k, it := range items {
		if a := it.Ask; a != nil && !a.Ask.Stock && rec[k].Fate == Queued {
			n.queued[askKeyOf(p, *a)] = it.ID
			n.noteAsked(p, a.Ask.Cell.Group, a.Ask.Cell.Index)
		}
	}
}

// forgetQueued takes the node's records of its queued asks of g: their writes open no promise.
func (n *Node[P]) forgetQueued(g GroupID) {
	for k := range n.queued {
		if k.k.g == g {
			delete(n.queued, k)
		}
	}
}

// unqueue takes the node's record of ask a to p, if it is a's occurrence, and says so.
func (n *Node[P]) unqueue(p P, a AskItem) bool {
	k := askKeyOf(p, a)
	if id, ok := n.queued[k]; ok && id == a.Item {
		delete(n.queued, k)
		return true
	}
	return false
}

// outstanding is seacast-lite.md §6.1's outstanding: an ask of chunk i of g to p is promised, or
// queued: admitted, its report not taken, and not evicted or retired since (a removal the node
// sees at once, before its report).
func (n *Node[P]) outstanding(p P, g GroupID, i uint32) bool {
	if n.promises.Promised(p, g, i) {
		return true
	}
	id, ok := n.queued[askKey[P]{chunkKey{g, i}, p}]
	return ok && !n.w.askDropped(n.ends[p], id)
}

// unpushedLate applies the writer's unpushes after admission to the node's record: chunk by chunk,
// no longer pushed to p, unless a later push of it counts now, under every group the push was noted
// in (unpush: every group note_push marked, R4). The writer names the chunk by its own group.
func (n *Node[P]) unpushedLate(p P, end End, us []Projection) {
	for _, u := range us {
		if n.w.pushedTo(end, u.Group, u.Index) {
			continue
		}
		xs := []Projection{u}
		if c, ok := n.chunk(u.Group, u.Index); ok {
			if pr, cells := n.projector(c); cells {
				xs = pr.Project(c)
			}
		}
		for _, x := range xs {
			if e := n.pushed.Of(p, x.Group); e != nil {
				e.Bits.Clear(x.Index)
			}
		}
	}
}

// receipts is n.recs at length k, cleared.
func (n *Node[P]) receipts(k int) []ItemReceipt {
	if cap(n.recs) < k {
		n.recs = make([]ItemReceipt, k)
	}
	n.recs = n.recs[:k]
	clear(n.recs)
	return n.recs
}

// --- The node's sends ---

// item is a fresh item id.
func (n *Node[P]) item() ItemID {
	n.nextItem++
	return n.nextItem
}

// entry is a fresh entry id.
func (n *Node[P]) entry() EntryID {
	n.nextOne++
	return n.nextOne
}

// send hands m to p's writer as one entry on its lane (seacast.md §4.11: holdings and JOINs urgent),
// with marks for a chunk, and returns the receipt.
func (n *Node[P]) send(p P, m Message, marks ChunkMarks) ItemReceipt {
	lane := LaneNormal
	switch m := m.(type) {
	case Have:
		if !m.Offer {
			lane = LaneUrgent
		}
	case Join:
		lane = LaneUrgent
	}
	end, up := n.ends[p]
	if !up { // no link to p, as after a verdict that came once it left: nothing is sent
		return ItemReceipt{QueueResult: QueueResult{Fate: Discarded, Cause: CauseMissingQueue}}
	}
	it := EntryItem{ID: n.item(), Msg: m, Marks: marks}
	rec := n.w.enqueueOne(end, n.entry(), lane, it)
	if n.hooks.sent != nil {
		n.hooks.sent(p, nil)
	}
	return rec
}

// holding is the node's holding of g (holding_of, seacast.md §4.2), with its claims as the gossipsub
// binding sets them: claim_all while the group is decoded or once the node holds every index, and
// complete once its pull stopped. Its bitmap names what the node holds, where seacast.md sets every
// bit at the decode claim: a peer takes claim_all for the whole group either way. For a group the
// node publishes with Paced, it names what is acknowledged, and claims both once that is every
// chunk (originClaims).
func (n *Node[P]) holding(g GroupID) Have {
	if o := n.origin[g]; o != nil {
		b := o.Acked()
		all, done := originClaims(b, n.indexCount(g))
		return Have{Group: g, Bits: b, ClaimAll: all, Complete: done}
	}
	h := Have{Group: g}
	if e := n.mine[g]; e != nil {
		h.Bits = append(Bits(nil), e.Bits...)
	}
	s := n.m.Lookup(g)
	c := n.indexCount(g)
	h.ClaimAll = s != nil && s.State == groupDecoding || c > 0 && h.Bits.Count() >= c
	h.Complete = s != nil && s.StopPull
	return h
}

// sendHolding is send_have (§4.2): the node's holding of g to each of to. A holding that names no
// chunk and claims nothing goes to no one: a peer's record of it only grows, so it would change
// nothing. Only a group the node publishes has one, before any chunk of it is acknowledged.
func (n *Node[P]) sendHolding(g GroupID, to []P) {
	h := n.holding(g)
	if h.Bits.Count() == 0 && !h.Complete && !h.ClaimAll {
		return
	}
	for _, p := range to {
		n.send(p, h, 0)
	}
}

// push sends c to p as a push, recorded as pushed. A push the queue refuses or evicts is owed to p as an offer
// (seacast.md §5.2's unpush): every push goes to a peer drawn from the relations or the source's
// pool, the peers unpush owes, as they stand at the send. It says whether the queue took it.
func (n *Node[P]) push(p P, c Chunk) bool { return n.pushMarked(p, c, MarkPush|MarkOweOffer) }

// pushMarked is push with marks: a rebuilt chunk's push carries MarkRepair as well.
func (n *Node[P]) pushMarked(p P, c Chunk, marks ChunkMarks) bool {
	pr, cells := n.projector(c)
	if !cells {
		e := n.pushRecord(p, c.Group)
		e.Bits.Set(c.Index)
		rec := n.send(p, c, marks)
		if rec.Fate == Discarded || rec.Recovery == RecoverUnpushed || rec.Recovery == RecoverOwedOffer {
			e.Bits.Clear(c.Index) // not queued, and no copy queued: not pushed (§5.2's unpush)
		}
		return rec.Fate == Queued
	}
	xs := pr.Project(c) // note_push under every group c fills (R4)
	for _, x := range xs {
		e := n.pushRecord(p, x.Group)
		e.Bits.Set(x.Index)
	}
	rec := n.send(p, c, marks)
	n.unpushRefused(p, c, xs, rec)
	return rec.Fate == Queued
}

// notePush records c as pushed to p, under every group c fills with a projector (R4), and answers
// the projections; nil without one.
func (n *Node[P]) notePush(p P, c Chunk) []Projection {
	pr, cells := n.projector(c)
	if !cells {
		e := n.pushRecord(p, c.Group)
		e.Bits.Set(c.Index)
		return nil
	}
	xs := pr.Project(c)
	for _, x := range xs {
		e := n.pushRecord(p, x.Group)
		e.Bits.Set(x.Index)
	}
	return xs
}

// unpushRefused takes back notePush's record of c to p, under xs or c's own group without them,
// when rec says no copy was queued (§5.2's unpush).
func (n *Node[P]) unpushRefused(p P, c Chunk, xs []Projection, rec ItemReceipt) {
	if rec.Fate != Discarded && rec.Recovery != RecoverUnpushed && rec.Recovery != RecoverOwedOffer {
		return
	}
	if xs == nil {
		if e := n.pushed.Of(p, c.Group); e != nil {
			e.Bits.Clear(c.Index)
		}
		return
	}
	for _, x := range xs {
		if e := n.pushed.Of(p, x.Group); e != nil {
			e.Bits.Clear(x.Index)
		}
	}
}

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

// --- The node's timers ---

// after arms f, of kind, d from now: it runs at the first Tick at or after then.
func (n *Node[P]) after(kind TimerKind, d time.Duration, f func()) {
	due := n.now.Add(d)
	n.timers.push(nodeTimer{due: due, kind: kind, f: f})
	if n.hooks.armed != nil {
		n.hooks.armed(kind, due)
	}
}

// Deadline is when the node's earliest timer is due: the driver calls Tick then, or at once when it
// has passed. False: the node has no timer armed. It changes only during the node's own calls, so a
// driver reads it again after each.
func (n *Node[P]) Deadline() (time.Time, bool) {
	if len(n.timers.ts) == 0 {
		return time.Time{}, false
	}
	return n.timers.ts[0].due, true
}

// Tick runs the node's timers due by now, in the order due and, at one instant, in the order armed.
// A timer one of them arms that is due by now runs in the same Tick.
func (n *Node[P]) Tick(now time.Time) {
	for len(n.timers.ts) > 0 && !n.timers.ts[0].due.After(now) {
		t := n.timers.pop()
		n.now = now
		if n.hooks.fired != nil {
			n.hooks.fired(t.kind, t.due)
		}
		t.f()
	}
	n.now = now
}

// promiseDue is a promise's timer: Due parks p for g if the promise opened at at is still open.
// While a copy of the chunk is with the Validator, the due waits for its verdict (holdDue).
func (n *Node[P]) promiseDue(g GroupID, i uint32, p P, at time.Time) {
	n.count(nrPromise)
	if n.holdDue(g, i, p, at) {
		return
	}
	n.due(g, i, p, at, n.now)
}

// due is Promises.Due of p's promise of chunk i of g, opened at at, at now: a broken promise is
// counted, and so is the park when p was not parked for g already.
func (n *Node[P]) due(g GroupID, i uint32, p P, at, now time.Time) {
	was := n.promises.Parked(p, g, now)
	if n.promises.Due(g, i, p, at, now, n.cfg.ParkTTL) {
		n.count(nrPromiseBroken)
		if !was {
			n.count(nrParked)
		}
	}
}

// retry is the retry's timer: retryOffer for chunk i of g.
func (n *Node[P]) retry(g GroupID, i uint32) { n.retryFor(g, i, AskWhyRetry) }

// retryFor is retryOffer for chunk i of g, whose ask is for why.
func (n *Node[P]) retryFor(g GroupID, i uint32, why AskWhy) {
	n.count(nrRetry)
	retryOffer(nodeRetryEnv[P]{n: n, why: why}, &n.asks, g, i, n.now, n.cfg.Window)
}

// retryIn is a retry timer of chunk i of tok's group: the retry runs only in the group's lifetime
// the timer was armed in. A group that expired since, and came back or not, keeps none of an
// earlier lifetime's retries. With OneAskPerPeer the ask's window has run, so its peer came free for
// the group (it may have taken another ask of it since), and the retry goes with the group's waiting
// retries and held-back indices (oneAskFree).
func (n *Node[P]) retryIn(tok GroupToken, i uint32) {
	if tok != n.groupToken(tok.Group) {
		return
	}
	if !n.cfg.OneAskPerPeer {
		n.retry(tok.Group, i)
		return
	}
	n.oneAskFree(tok.Group, i)
}

// retryHeld is the retry of chunk i of g, held back by the IHAVE limits, at the heartbeat.
func (n *Node[P]) retryHeld(g GroupID, i uint32) {
	n.count(nrHeldBackRetried)
	if !n.askCapAllows(g, i) {
		return
	}
	n.retryFor(g, i, AskWhyHeldBack)
}

// lastResort is last_resort for chunk i of g, from the retry or an offer: with LastResort, Arm,
// whose timer runs askParked; otherwise nothing.
func (n *Node[P]) lastResort(g GroupID, i uint32) {
	n.count(nrLastResort)
	if n.cfg.LastResort && n.lastResorts.Arm(nodeRetryEnv[P]{n: n}, g, i, n.cfg.Promise) {
		n.count(nrLastResortArmed)
	}
}

// askParked is the last resort's timer: AskParked for chunk i of g.
func (n *Node[P]) askParked(g GroupID, i uint32) {
	n.count(nrAskParked)
	n.lastResorts.AskParked(nodeRetryEnv[P]{n: n, parked: true}, &n.asks, g, i, n.now, n.cfg.Window, n.cfg.RetrySlack)
}

// holdBack keeps the ask of chunk i of g for the node's next heartbeat, armed now if it isn't.
func (n *Node[P]) holdBack(g GroupID, i uint32) {
	n.count(nrHoldBack)
	n.heldBack.Hold(g, i)
	n.armBeat()
}

// remember is gossip_history.put, with Gossip: c joins the history, and the node's next heartbeat
// is armed if it isn't.
func (n *Node[P]) remember(c Chunk) {
	if !n.cfg.Gossip {
		return
	}
	n.history.Put(c.Group, c.Index)
	n.armBeat()
}

// ages says whether the node's heartbeat ages anything: a lifetime in heartbeats (HoldTTL, PushTTL,
// HaveTTL) or the offers' (OfferTTL) is set.
func (n *Node[P]) ages() bool {
	return n.cfg.HoldTTL > 0 || n.cfg.PushTTL > 0 || n.cfg.HaveTTL > 0 || n.cfg.OfferTTL > 0
}

// armBeat arms the node's next heartbeat if it isn't armed, at the next whole multiple of Heartbeat.
// Without a Heartbeat the node has none.
func (n *Node[P]) armBeat() {
	if !n.beat && !n.cfg.HostHeartbeat && n.cfg.Heartbeat > 0 {
		n.beat = true
		hb := n.cfg.Heartbeat
		n.after(TimerHeartbeat, hb-time.Duration(n.now.UnixNano())%hb, n.heartbeat)
	}
}

// heartbeat is the node's own heartbeat (§4.8's on_heartbeat), without HostHeartbeat: the parts a
// host's heartbeat runs, in its order. First heartbeatLimits, whose retry is the node's, and
// drop_stale_waits (BeatLimits); the ageing (BeatAge) and the sweep (BeatSweep); with Relations the
// relations' upkeep; and, with Gossip, heartbeatGossip, or with PacedGossip paceHeartbeat. The next
// heartbeat is armed while the history holds a chunk, with Relations while the node has a link,
// and with a lifetime set (ages) while the node has a link or holds a group.
func (n *Node[P]) heartbeat() {
	n.beat = false
	n.Heartbeat(n.now, BeatLimits)
	n.age()
	n.sweep()
	if n.ages() && (len(n.links) > 0 || len(n.mine) > 0) {
		n.armBeat()
	}
	if n.cfg.Relations {
		n.upkeep(n.now)
		if len(n.links) > 0 {
			n.armBeat()
		}
	}
	if n.cfg.Gossip {
		if n.cfg.PacedGossip {
			paceHeartbeat(nodeGossipEnv[P]{n}, &n.history, &n.pace, n.now, n.cfg.DLazy, n.cfg.GossipFactor,
				n.cfg.GossipWindows)
			n.armPace()
		} else {
			heartbeatGossip(nodeGossipEnv[P]{n}, &n.history, n.peers, n.pushed, n.cfg.DLazy, n.cfg.GossipFactor,
				n.cfg.GossipWindows)
		}
		if !n.history.Empty() {
			n.armBeat()
		}
	}
}

// armPace arms the next pace tick, Heartbeat / 16 from now, if it isn't armed and a job waits.
func (n *Node[P]) armPace() {
	if !n.ticking && n.pace.Len() > 0 {
		n.ticking = true
		n.after(TimerPace, n.cfg.Heartbeat/16, n.paceTick)
	}
}

// paceTick is the paced gossip's tick: onPaceTick, the next tick armed while a job waits.
func (n *Node[P]) paceTick() {
	n.count(nrPace)
	n.ticking = false
	n.paceOne()
	n.armPace()
}
