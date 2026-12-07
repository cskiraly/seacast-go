package seacast

import (
	"cmp"
	"errors"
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
	// and asks, nil where it has none (onframe.go).
	cache       MessageCache
	wireTopics  WireTopics
	servePolicy ServePolicy
	unwanted    UnwantedIDs
	pullPolicy  RequestPolicy
	// mesh is the host's mesh, nil where the node keeps the relations or none (relationsmesh.go); subs
	// is each peer's subscriptions the host committed, with their JOINs. gossipTo is the host's
	// targets of the heartbeat's gossip, nil where every group goes to each peer drawn; linkJoins
	// its answer to JoinedByLink per type, nil where every link counts as joined.
	mesh      Mesh[P]
	gossipTo  GossipTargets[P]
	linkJoins LinkJoins
	// nodeIDs is the host's peers' node ids, nil where it gives none (relationscustody.go); custodySets
	// each custody the node computed, by type, node id and count.
	nodeIDs     NodeIDs[P]
	custodySets map[custodyKey]Bits
	// worker runs the decodes, nil where the host runs none.
	worker DecodeWorker
	// validator runs level 1, nil where the node runs it at once (chunkvalidate.go); validating is the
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
	// named, kept while WantGroupsPerPeer is set (onwantstanding.go).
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
	// timer is armed, kept with Config.StartDelay (pushphase.go). Each goes with its group's expiry.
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
