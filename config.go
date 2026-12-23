package seacast

import (
	"cmp"
	"errors"
	"math/rand/v2"
	"reflect"
	"strings"
	"time"
)

// Config is a node's settings (NewNode): its duty, the protocol's constants, and the switches of
// the rules a binding may leave off. Every field is read on the node's goroutine, at each event.
// The node keeps the Config it is given, a copy that shares its maps (Duties, RNodes,
// CustodyCounts, ZeroCustody) and its funcs with the caller's: the caller changes no map after
// NewNode or NewNodeWith.
type Config struct {
	// Duty is the node's duty on every type it runs (duty_for): FORWARD forwards what it accepts.
	// Duties is its duty on a type where it differs from Duty.
	Duty   Duty
	Duties map[TypeID]Duty
	// RNode is R_NODE, a forwarding node's push budget per chunk. SourceR is the source's (R),
	// through sourcePlan. ServeLimit is SERVE_LIMIT; 0 bounds nothing.
	RNode, SourceR, ServeLimit int
	// RNodes is a type's R_NODE where it differs from RNode: zero for a type that is not EAGER, whose
	// chunks a forwarding node only offers (seacast.md §4.4: rows, offers only).
	RNodes map[TypeID]int
	// Relations: the node keeps its own relations (seacast.md §4.1). It sends its JOIN on each link
	// it opens, grafts and prunes at each upkeep, and pushes to its out-pushees. Without them, every
	// link counts as joined to LoneType (the payload unless set) and as a relation both ways, as on a
	// host's mesh.
	Relations bool
	// JoinPush: on a host mesh, each relation the host's mesh opens (a GRAFT a frame carries that the
	// mesh committed, or RelationOpened) runs join_push, as the node's own relations always do.
	JoinPush bool
	// LoneType is the type of a node that runs one type other than the payload, without relations and
	// without a host mesh: every link counts as joined to it (§4.1's joined), as it would to the
	// payload, so with AskOnOffer its offers are asked for, and the heartbeat's gossip may take every
	// link (duty and sample permitting). Zero: the payload, as before. NewNode panics on another type
	// with Relations or on a host mesh.
	LoneType TypeID
	// RelationParams are the payload's relation parameters, and ForkDigest the JOIN's digest.
	RelationParams RelationParams
	ForkDigest     [4]byte
	// Paced is [P4]: the source paces its holding (pushorigin.go), a lead before each link's first
	// chunk and its acknowledgements after, in place of its whole holding before any chunk.
	Paced bool
	// SourceOffersPublish is seacast-lite.md §5.1's SOURCE_OFFERS = PUBLISH, with Paced: the source
	// offers each peer of its pool, at publish, the chunks it did not plan to push that peer, and its
	// holding names the chunks written so far (origin_written); an acknowledgement does nothing.
	// Without it the source runs SOURCE_OFFERS = ACK: a chunk is offered, and joins the holding, at
	// its acknowledgement. A source whose push budget is 0 offers nothing at ACK, since no copy of it
	// is acknowledged.
	SourceOffersPublish bool
	// SourcePoolLinks: with the node's own relations, a source offers its chunks to every link, where
	// seacast.md §4.7's source_pool, the default, offers them to the relation for the chunk's colour
	// and to every link only when that relation is empty. It is the source's choice: offers on links
	// outside the relation tell more peers who published (seacast-lite-rationale.md §5.4) and reach
	// more askers of the source. It sets the pool of the offers at the acknowledgement and at publish
	// (SourceOffersPublish) and of the owed offers of refused pushes. On a host mesh the host's pool
	// decides.
	SourcePoolLinks bool
	// SourceOwesRefused has a source without a host mesh owe every chosen push its queue refuses, or
	// that is dropped before it is written, as an offer to the peer it was chosen for. Without it
	// the push is owed only to a peer of the chunk's source_pool, so a striping source (Stripe)
	// forgets one to any other link, and a chunk whose every push goes so is named to no peer
	// (seacast.md §4.7's open item, a chunk that is never acknowledged). It adds no other offer: the
	// offers at the acknowledgement and at publish keep to the source_pool. On a host mesh the host's
	// pool decides.
	SourceOwesRefused bool
	// Stripe makes the node a striping source (seacast.md §4.7's candidates_for_source, card 13): it
	// pushes each chunk it publishes to peers chosen among every link, where without it the source
	// chooses them among its source_pool, the relation for the chunk's colour when it keeps its own
	// relations. Its offers stay with the source_pool. The chunks it relays or rebuilt go where
	// they would go without it. The application sets it where the node's configured uplink is at
	// least StripeUplink. On a host mesh the host's pool decides.
	Stripe bool
	// NodeID is the node's own id (node_id), from which its DERIVED interest is computed.
	NodeID NodeID
	// CustodyCounts is the node's custody count per type (custody_count): a type with Custody where the
	// count is above 0 and below the type's family count is JOINed as DERIVED with it, and the node
	// keeps relations, asks and takes offers in the families it custodies only. A type it doesn't name,
	// or names at 0 or at every family, is JOINed with interest ALL, but for a count of 0 of a type in
	// ZeroCustody.
	CustodyCounts map[TypeID]uint64
	// ZeroCustody is the types with Custody that the node JOINs as DERIVED with count 0 when its custody
	// count is 0 (or CustodyCounts doesn't name them), where without it such a type is JOINed with
	// interest ALL. At count 0 the node custodies no family of the type: its own interest in each of
	// its groups is none, it keeps no relations in it (FamiliesWithDuty is empty), and its peers, which
	// compute the same, push it nothing and offer it nothing. It still publishes groups of the type, to
	// the peers whose interest covers them. The application sets it for a type some of whose nodes take
	// part in none of its families but still publish into them, as the post-quantum votes' subnets
	// have nodes in neither. A type without Custody is JOINed with interest ALL whatever it says.
	ZeroCustody map[TypeID]bool
	// CancelClaimed has the writer's cancel take every index of a group as held by a peer whose
	// holding claims the whole group (claim_all on a joined link, or complete), as seacast.md's
	// holding sets every bit at the decode claim. Without it the writer knows only the bits the
	// peer's holding names, so an answer still queued to a peer that has decoded is written. The
	// room is not released by the claim: a copy in flight to the peer keeps its room until a holding
	// names it or its timer runs.
	CancelClaimed bool
	// AskOnOffer: an offer goes through on_offer and its asks are sent. Without it, an offer is only
	// checked (validHave).
	AskOnOffer bool
	// Retry: an ask on an offer arms retry_offer, and a written ask opens a promise
	// (seacast-lite.md §6.1).
	Retry bool
	// LastResort: with Retry, a chunk whose announcers are all parked is asked of them once more
	// each (LastResorts).
	LastResort bool
	// AskCap caps a group's new asks: an index is not asked while the chunks the node holds of the
	// group and its indices asked less than Window ago number K + AskCapH or more. The asks capped
	// are those on an offer, those the IHAVE limits held back, those at StartDelay's end, and a gate's
	// opening's first asks, of its ledger and of the ties it drops, before the retry looks for an
	// announcer. A retry is not capped: one window after an ask, or a gate's ask of an index asked
	// before. Nor are the last resort and the probes. An index the cap held back stays offered, and
	// is asked of an announcer the retry picks (retry_offer) once there is room: when a chunk of its
	// group arrives, and at each heartbeat. The asks the cap counts as new differ from seacast-rs's,
	// whose cap (may_ask) passes any index an ask of which is recorded; the spec defines no ask cap.
	// On an offer, at the IHAVE limits and at StartDelay's end, an index asked Window ago or more
	// counts as new. A gate's opening counts as new only an index no ask of which is recorded. The
	// record goes when the chunk arrives, when drop_beyond drops the index and when the group
	// expires; otherwise only at OfferTTL's sweep, once Window has run since the ask and no try of
	// it is left (a try goes at the first sweep OfferTTL after it, or with its peer's connection).
	// So an index asked long before may be held there as new too.
	AskCap  bool
	AskCapH int
	// OneAskPerPeer keeps at most one ask of a group open at each peer: an ask is open from when it
	// is made until its chunk arrives from that peer or Window has run since. Every ask is subject
	// to it but a claim's probe. On an offer the peer is asked for one index, the first drawn (with
	// AskRarest, the first in its order) that may be asked; the others are held back on the ask
	// cap's list. A retry goes to an announcer with no ask of the group open, and with none waits for
	// one to come free. When a peer comes free for a group (its chunk arrived, or its ask's window
	// ran, taken up at the ask's retry), the group's waiting retries are asked, then its held-back
	// indices while the ask cap has room (with AskRarest, together, and with the retry); the
	// heartbeat asks them too.
	OneAskPerPeer bool
	// AskOrder is the order of the indices of a group the node asks for together (AskOrder):
	// AskAsListed, the zero value, or AskRarest.
	AskOrder AskOrder
	// RetryPeer is the choice of the announcer an ask goes to in retry_offer, OneAskPerPeer's
	// take-up and the last resort (RetryPeer): RetryUntried, the zero value, is the only one.
	RetryPeer RetryPeer
	// PushOrder is choose_push's order of a chunk's push candidates, in which they take the push
	// budget's places (PushOrder): PushFewestHeld, the zero value, is the only one.
	PushOrder PushOrder
	// PushTieBreak is choose_push's tie-break among the peers tied on what they hold (PushTieBreak):
	// TieDraws, the zero value, or TieHash.
	PushTieBreak PushTieBreak
	// PushPhase bounds a relay's pushes of a group in time (seacast-rs's push_phase, EIP-8529's
	// PUSH_PHASE): a chunk of g is pushed as the node forwards it or rebuilt it only until PushPhase
	// has run since the first chunk of g the node stored. From then on a chunk the node forwards is
	// offered, as with a push budget of 0, and pushed to none of the host's peers beyond the budget
	// (MeshBeyond) either (PushPhaseOver), and a chunk it rebuilt is pushed to none and named in its
	// holding. The group's source is not bound by it. Zero: no bound. seacast-rs's phase of zero,
	// where only the source pushes, is a push budget of 0 for the type (RNodes) with no peers beyond
	// it (MeshBeyond) and no PushRebuilt, not this.
	PushPhase time.Duration
	// StartDelay is seacast-rs's start_delay (EIP-8529's REQUEST_DELAY): the node asks for no chunk
	// of a group before StartDelay has run since it learned of the group (known_at: the first chunk
	// of it the node stored, the host's Known, a chunk or an offer that met its gate shut, or the
	// first offer of it that named an index the node wants and doesn't hold). seacast-rs also stamps
	// known_at when a DECLARED peer asks for an index of the group (on_want) and when the node
	// declares a sample of it (sample, §4.10's first phase, not built here); seacast-go doesn't, so
	// with DECLARED peers its delay can start later. An offer that comes
	// earlier goes into the offer table and is not asked (StartDeferred), whether or not the group's
	// pull stopped; nor is anything the retry would ask meanwhile (a gate's ledger, a dropped tie's
	// chunk). When the delay has run, one timer per group asks what is offered of it and not held
	// (its ledger: with AskRarest in a random order, the rarest first; else in index order), each
	// index within the ask cap (AskCap) and as the retry asks it (retry_offer, StartEnded): by its
	// index, without the IHAVE limits or the host's RequestPolicy. It asks nothing for a group that
	// expired or whose pull stopped, nor for one whose gate is shut or whose gate's opening is still
	// in progress: that opening asks its ledger. A claim's probe is not delayed. known_at goes with
	// the group's expiry, or when the live window passes the group's slot, or, for a group the node
	// holds none of, at the OfferTTL sweep once no start timer waits for the group and no peer offers
	// it any more. A limit, with LiveWindow 0: a group whose last offer the sweep takes while its start
	// timer waits keeps known_at, as the sweep doesn't visit it again. Zero: none.
	StartDelay time.Duration
	// IHaveLimits: §8.2's limits per peer and heartbeat, MaxIHaveMessages offer frames and
	// MaxIHaveLength asks (MAX_IHAVE_MESSAGES, MAX_IHAVE_LENGTH).
	IHaveLimits                      bool
	MaxIHaveMessages, MaxIHaveLength int
	// Gossip: the heartbeat's gossip (seacast-lite.md §6.4) to DLazy links or GossipFactor of the
	// eligible (D_LAZY, GOSSIP_FACTOR), over the chunks of the last GossipWindows heartbeats.
	// PacedGossip [c15] queues its offers and sends one a tick of Heartbeat / 16. GossipOneEntry: the
	// offers of one peer's gossip go to its queue as one entry, as gossipsub sends a peer's IHAVEs in
	// one RPC; without it each group's offer is an entry of its own.
	Gossip         bool
	DLazy          int
	GossipFactor   float64
	GossipWindows  int
	PacedGossip    bool
	GossipOneEntry bool
	// PendingPerPeer is the copies the deferred store keeps per peer while their gate is closed.
	PendingPerPeer int
	// HaveTTL is a holding's lifetime in heartbeats (HAVE_TTL).
	HaveTTL int
	// PushRebuilt: the chunks a decode rebuilt are pushed to the repair targets (push_rebuilt,
	// seacast.md §4.6). DropTombstones: a failed decode expires its group as well as dropping it.
	PushRebuilt, DropTombstones bool
	// ForwardPerID: a copy accepted is forwarded under each id it comes with, also where its chunk was
	// held before, as gossipsub forwards every message it delivers. SenderInForward: a relay's sender
	// stays a candidate of its forward, where it may take a place of the push budget, and is then
	// neither pushed nor offered the chunk. OwnFirst: the source's pushes carry MarkOwn, which the
	// writer sends first (seacast.md §4.12, own_chunk).
	ForwardPerID, SenderInForward, OwnFirst bool
	// AckByHolding: a later copy of an id is acknowledged where the node holds its index and the id
	// neither waits nor was rejected, also where another id brought the index (an id ignored, or
	// accepted once its index was held). OutstandingBeforeParked: an offered index with an ask of it
	// open to the peer is passed over before the peer's park is read, so that it arms no last resort.
	// JoinedByLink: on a host mesh every link counts as joined, its asks served and its offers and
	// claims taken, as gossipsub takes them from any peer; a host with LinkJoins says for which
	// types a link with no JOIN counts. PaceSkipHeld: a paced job whose every chunk
	// the peer holds by its tick is passed over within the tick, and the next job goes.
	// DiscardHoldings: when a group expires or its decode fails, its holdings still queued leave every
	// queue with its chunks, offers and asks, so that no peer is told of a holding the node no longer
	// serves. Without it they stay (seacast-lite.md §4.6, discard_queued).
	AckByHolding, OutstandingBeforeParked, JoinedByLink, PaceSkipHeld, DiscardHoldings bool
	// KeepAsked: the node keeps each group's indices it queued an ask of to each peer, until the group
	// expires, for Asked: a binding that takes a chunk only as the answer to an ask reads it (seacast.md
	// §6's sampler). ServeLimit keeps them too.
	KeepAsked bool
	// OfferGroupsPerPeer is the most groups not yet bound to an installed block (their gate shut,
	// ObjectType.Authenticable false) whose offers are kept per peer (seacast.md §4.3's admitted, with
	// seacast-lite.md §8.2's MAX_PENDING_GROUPS): a further such group's offers are not kept until
	// one of the peer's ages out (OfferTTL), expires or binds. Offers of a group whose gate is open
	// are always kept. Zero: no bound.
	OfferGroupsPerPeer int
	// WantGroupsPerPeer is the most groups not yet open that one peer's WANTs may name at a time
	// (seacast.md §4.5's admitted_group, MAX_PENDING_GROUPS): a WANT of a further group is ignored. A
	// group's place frees when it opens, when the peer's link closes, or when it expires. Zero: no
	// bound.
	WantGroupsPerPeer int
	// OfferTTL is an offer's lifetime from the peer's last offer of its group (seacast-lite.md §8.1):
	// at the heartbeat's BeatSweep the offers past it go, as drop_offer, and the retry runs for each
	// chunk whose ask or promise went with them; the tries and the last resorts' counts go OfferTTL
	// after they were made, a chunk's time asked once its window has run and no try of it is left,
	// and the parks that ended.
	// The announcers leave out a peer whose offers of the group are past it. Zero: none of this.
	OfferTTL time.Duration
	// Counted, where set, is told of each rule the node applies, on the node's goroutine, for a
	// binding's metrics (Counter, CounterName).
	Counted func(Counter)
	// LiveWindow is the live window's width in slots (seacast.md §4.2), with the slots the types give
	// (Slotted) and the node's current slot (AdvanceSlot); zero: no window.
	LiveWindow uint64
	// HostHeartbeat: the host runs the node's heartbeat a phase at a time, within its own heartbeat
	// and at its own pace ticks (Heartbeat), and the node arms none of its own.
	HostHeartbeat bool
	// Trace, where set, is a func(TraceEvent[P]) for the node's peer type P (NewNode panics on
	// another): it is told of each ask the node makes, with its reason, and of each chunk a peer's
	// frame carries, on the node's goroutine. It must not block or call the node. It changes nothing
	// the node does, and the node allocates nothing for it.
	//
	// Deprecated: give the hook as NodeOptions.Trace to NewNodeWith, whose type the compiler checks.
	Trace any
	// HoldTTL is the node's holding's lifetime in heartbeats, renewed by each copy of the group the
	// node sees; at its end the group expires. PushTTL is a push record's lifetime in heartbeats,
	// renewed by each push. Zero leaves them unaged. The heartbeat ages them, and the peers' holdings
	// by HaveTTL, at BeatAge: the node's own, or the host's with HostHeartbeat.
	HoldTTL, PushTTL int
	// Retransmissions is GOSSIP_RETRANSMISSION: a chunk is answered to a peer that many times at
	// most, counted per ask that finds a copy, in the host's message cache or the store; 0 bounds
	// nothing.
	Retransmissions int
	// Window is IWANT_WINDOW, RetrySlack RETRY_SLACK, Promise PROMISE, ParkTTL PARK_TTL and
	// Heartbeat HEARTBEAT. Heartbeats fall at whole multiples of Heartbeat on the host's clock.
	Window, RetrySlack, Promise, ParkTTL, Heartbeat time.Duration
	// DeferWindow is DEFER_WINDOW (seacast.md §6.3): how long a claim's probe waits for its answer
	// (§4.6). Zero: 1 s.
	DeferWindow time.Duration
}

// The faults of a Config that NewNode refuses, and NewNodeWith returns. Their texts are NewNode's
// panic values.
var (
	errColours       = errors.New("seacast: Config.RelationParams.M is above 1 with Relations; the node's relation pools run one colour")
	errNegativeDelay = errors.New("seacast: Config.PushPhase or Config.StartDelay is negative")
	errTraceType     = errors.New("seacast: Config.Trace is not a func(TraceEvent[P]) for the node's peer type")
	errLoneType      = errors.New("seacast: Config.LoneType is set with Relations or on a host mesh; it is for a node without either")
	errTieHash       = errors.New("seacast: Config.PushTieBreak is TieHash on a host without NodeIDs")
)

// errTraceTwice is a trace hook given both ways, which NewNodeWith refuses: NewNode takes no
// NodeOptions.
var errTraceTwice = errors.New("seacast: Config.Trace and NodeOptions.Trace are both set")

// errTrace is a Trace that is no func(TraceEvent[P]) for any peer type: Validate's, since NewNode
// names the node's peer type. A peer type is one NewNode takes, an ordered type (cmp.Ordered).
var errTrace = errors.New("seacast: Config.Trace is not a func(TraceEvent[P]) for any peer type P")

// Validate reports, joined, the faults NewNode panics on that c shows by itself: with Relations, a
// RelationParams.M above 1; a negative PushPhase or StartDelay; a strategy outside its type's set
// (AskOrder, RetryPeer, PushOrder, PushTieBreak); a Trace that is no func(TraceEvent[P]) for any
// peer type P; and with Relations, a LoneType other than the payload. It can't see the faults that
// need the host or the node's peer type, on which NewNode panics too: a Trace for another peer type
// than the node's, a LoneType on a host mesh, and TieHash on a host without NodeIDs. A nil error
// doesn't promise that NewNode takes c for every host and peer type; NewNodeWith returns every
// fault, these among them.
func (c Config) Validate() error {
	errs := append([]error{c.coloursErr(), c.delayErr()}, c.strategyErrs()...)
	return errors.Join(append(errs, c.traceErr(), c.loneTypeErr(false))...)
}

// traceErr is the Trace fault Validate can see: a Trace that is not nil and not a func(TraceEvent[P])
// for some ordered P, the func type unnamed, as NewNode's type assertion and its type parameter need.
func (c Config) traceErr() error {
	if c.Trace == nil {
		return nil
	}
	t := reflect.TypeOf(c.Trace)
	if t.Kind() == reflect.Func && t.Name() == "" && t.NumIn() == 1 && t.NumOut() == 0 && !t.IsVariadic() {
		in := t.In(0)
		if in.PkgPath() == traceEventPkg && strings.HasPrefix(in.Name(), "TraceEvent[") {
			if p, ok := in.FieldByName("Peer"); ok && ordered(p.Type.Kind()) {
				return nil
			}
		}
	}
	return errTrace
}

// ordered reports whether a type of kind k is ordered (cmp.Ordered): one NewNode takes as its peer
// type.
func ordered(k reflect.Kind) bool {
	switch k {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64, reflect.String:
		return true
	}
	return false
}

// traceEventPkg is TraceEvent's package path, as reflect gives it.
var traceEventPkg = reflect.TypeFor[TraceEvent[int]]().PkgPath()

func (c Config) coloursErr() error {
	if c.Relations && c.RelationParams.M > 1 {
		return errColours
	}
	return nil
}

func (c Config) delayErr() error {
	if c.PushPhase < 0 || c.StartDelay < 0 {
		return errNegativeDelay
	}
	return nil
}

// loneTypeErr is the LoneType fault, mesh saying whether the host has a mesh.
func (c Config) loneTypeErr(mesh bool) error {
	if c.LoneType != TypePayload && (c.Relations || mesh) {
		return errLoneType
	}
	return nil
}

// Host is the binding's side of a node: where its notifications go, and a chunk's id. Its methods
// run on the node's goroutine, answer at once and never call back into the node. A host may also
// implement the optional authorities below (SeenCache, ChunkStore, Draws); NewNode selects them
// once. The node keeps its timers itself: the host's driver calls Tick at Deadline.
type Host interface {
	// Event is one notification from the node (NodeEvent).
	Event(e NodeEvent)
	// ChunkID is c's id: the seen cache's key, and the deferred store's.
	ChunkID(c Chunk) string
}

// NodeEventKind is what a NodeEvent reports.
type NodeEventKind uint8

const (
	// EventGroup is the group machine's Event for Group.
	EventGroup NodeEventKind = iota + 1
	// EventFault is a Fault against the peer at End, for its score.
	EventFault
	// EventRelationEvicted is a queue at End that evicted a JOIN, GRAFT or PRUNE, which a queue
	// must never do: the relations with that peer no longer match what it was sent.
	EventRelationEvicted
	// EventDecoded is Group decoded (deliver): Payload is the object its chunks make.
	EventDecoded
	// EventKeptDropped is a copy of the host's pipeline that Admit kept (AdmitKept), under ID, gone
	// without its gate's opening: its group expired, or its slot left the live window. The host
	// forgets what it kept with it.
	EventKeptDropped
	// EventExpired is Group expired (Expire), by the host's word, its holding's age or the live
	// window: what the host keeps of the group's asks goes with it.
	EventExpired
)

// NodeEvent is one notification from the node.
type NodeEvent struct {
	// Kind is what the event reports, which says which other fields it sets.
	Kind NodeEventKind
	// Group is the group of EventGroup, EventDecoded, EventKeptDropped and EventExpired.
	Group GroupID
	// Event is EventGroup's: what the group machine reports.
	Event Event
	// End is the peer's end of EventFault and EventRelationEvicted.
	End End
	// Fault is EventFault's fault.
	Fault Fault
	// Payload is EventDecoded's object.
	Payload any
	// ID is EventKeptDropped's copy's id.
	ID string
}

// Registry is the object types the node runs.
type Registry interface {
	// Type is t's object type; false for a type the node doesn't run.
	Type(t TypeID) (ObjectType, bool)
}

// ObjectType is one type's functions that the node reads (seacast.md §6): its groups' shape and
// level 1.
type ObjectType interface {
	// IndexCount is g's number of indices, and Threshold K, the count a decode needs.
	IndexCount(g GroupID) int
	Threshold(g GroupID) int
	// Verify is level 1, T.verify(c, T.header_of(c)): VerdictDefer while c's gate is closed. A host
	// whose own checks drop a chunk without a fault for its sender answers VerdictIgnore.
	Verify(c Chunk) Verdict
	// Authenticable says whether g's chunks can be checked now: its gate is open. The node asks for
	// none of g's chunks while the gate is closed (seacast.md §4.2), and leaves what was offered
	// meanwhile to the gate's opening. So a type whose gate closes tells the node when it opens
	// again, by a call that covers g: Node.HeaderValidated for the groups, other than the payload's,
	// whose key is the header's root; Node.BlockInstalled for the group the block commits; or
	// Node.GroupKnown for g alone, which opens only a gate something met closed.
	//
	// The node reads the gate when it chooses an ask: on an offer, as it collects the candidates, and
	// at a retry or a last resort. It doesn't read it again when the host's SelectOffers chooses
	// among the candidates, nor when the writer sends the ask. A gate that closes in between gets
	// the ask, and the answer is kept as any copy that meets a closed gate: in the deferred store
	// within Config.PendingPerPeer, and beyond it dropped, its sender tied. A claim's probe, for a
	// group that completed and whose later decode duty runs, reads no gate.
	//
	// GroupKnown's mark has two limits, on a path no binding in this module calls. GroupKnown reads
	// the gate, then the groups whose ledger it asks; a gate that closes in between opens nothing,
	// and the mark is gone, so the offers wait for a retry that meets the gate again, or for an
	// opening by HeaderValidated or BlockInstalled. HeaderValidated clears the mark only of the groups
	// whose ledger it asks: a group whose offers lapsed keeps it, and a later GroupKnown counts an
	// opening (the Gate counter) that asks nothing.
	Authenticable(g GroupID) bool
}

// Families is an optional part of an ObjectType: family(g), the family of g's relations (§4.1),
// such as a column's index. A type without it has one family, 0.
type Families interface {
	Family(g GroupID) FamilyID
}

// SeenCache is an optional authority: the ids seen before, accepted or rejected. Without one, the
// node keeps its own.
type SeenCache interface {
	// Seen says whether id was seen before, and MarkSeen records it as seen.
	Seen(id string) bool
	MarkSeen(id string)
}

// ChunkStore is an optional authority: the chunks the node holds, to serve asks for them. Without
// one, the node keeps its own.
type ChunkStore interface {
	// Put keeps c as chunk i of g, Get returns the chunk kept there, and Drop forgets every chunk
	// of g, which expired.
	Put(g GroupID, i uint32, c Chunk)
	Get(g GroupID, i uint32) (Chunk, bool)
	Drop(g GroupID)
}

// Draws is an optional authority: the node's random choices. Without one, the node draws from
// math/rand/v2, with no rank of its own (choose_push's ties go to the larger peer).
type Draws[P cmp.Ordered] interface {
	// PushChoice is choose_push's tie-break and draw for chunk i of g.
	PushChoice(g GroupID, i uint32) PushChoice[P]
	// OfferDraw is on_offer's draw: an int in [0, n).
	OfferDraw(n int) int
	// GossipSample and RelationSample draw k of ps without replacement, for the heartbeat's gossip
	// and for the relations.
	GossipSample(ps []P, k int) []P
	RelationSample(ps []P, k int) []P
}

// AnnouncerRanker is an optional part of Draws: the rank of p as an announcer of chunk i of g, which
// orders the announcers past the chunk's ordered list (announcers); larger is tried first. Without it
// every peer ranks alike, and the order is the peers'.
type AnnouncerRanker[P cmp.Ordered] interface {
	AnnouncerRank(g GroupID, i uint32, p P) uint64
}

// StripeUplink is STRIPE_UPLINK (seacast-lite.md's constants, card 13), in bits per second: a source
// whose configured uplink is at least this stripes its pushes over every link (Config.Stripe).
const StripeUplink = 1_000_000_000

// TimerKind names what a node's timer is for.
type TimerKind string

const (
	// TimerRetry is an ask's retry (retry_offer), Window + RetrySlack after the ask, or, without
	// OneAskPerPeer, after a retry that found an ask outstanding at each announcer neither parked
	// nor tied.
	TimerRetry      TimerKind = "retry"
	TimerPromise    TimerKind = "promise"     // a promise's end, Promise after its ask's write
	TimerLastResort TimerKind = "last resort" // the last resort's ask of a parked announcer
	TimerHeartbeat  TimerKind = "heartbeat"   // the heartbeat
	TimerPace       TimerKind = "pace"        // the pace's tick, Heartbeat / 16 (PacedGossip)
	TimerGroup      TimerKind = "group"       // the group machine's timer: a later duty
	TimerProbe      TimerKind = "probe"       // a probe's wait
	TimerStart      TimerKind = "start"       // the end of a group's StartDelay
)

// randDraws is the node's draws without a Draws authority.
type randDraws[P cmp.Ordered] struct{}

func (randDraws[P]) PushChoice(GroupID, uint32) PushChoice[P] {
	return PushChoice[P]{Rank: func(P) uint64 { return 0 }, Intn: rand.IntN}
}
func (randDraws[P]) OfferDraw(n int) int            { return rand.IntN(n) }
func (randDraws[P]) GossipSample(ps []P, k int) []P { return sampleOf(ps, k) }
func (randDraws[P]) RelationSample(ps []P, k int) []P {
	return sampleOf(ps, k)
}

// sampleOf is k of ps drawn without replacement, in the order drawn.
func sampleOf[P any](ps []P, k int) []P {
	c := append([]P(nil), ps...)
	for j := range k {
		r := j + rand.IntN(len(c)-j)
		c[j], c[r] = c[r], c[j]
	}
	return c[:k]
}
