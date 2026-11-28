package seacast

import (
	"cmp"
	"math/bits"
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
	peers  PeerHoldings[P]
	pushed Pushes[P]
	// asks are the asks the node has open, served the indices each peer was answered.
	asks   Asks[P]
	served Served[P]
	// origin is the groups the node publishes, with its paced source.
	origin map[GroupID]*Origin[P]
	// offers is the offer table: each link's offers, and each chunk's offerers in the order they
	// offered it, until it arrives.
	offers Offers[P]
	// promises is the asks written and not answered, and the parks; lastResorts the last
	// resort's count and timers.
	promises    Promises[P]
	lastResorts LastResorts[P]
	// ihave and heldBack are this heartbeat's IHAVE counts per peer and the asks they held back;
	// beat says whether the next heartbeat is armed.
	ihave    IHaveLimits[P]
	heldBack HeldBack
	beat     bool
	// history is the chunks forwarded or published in the last heartbeats.
	history GossipHistory
	// pace is the jobs the heartbeats queued for the paced gossip, and ticking says whether the
	// next tick is armed.
	pace    PaceQueue[P]
	ticking bool
	// ties is the copies tied to a group whose gate is closed, and pending the copies kept.
	ties    Ties[P]
	pending Pending[P]
	// m is the group machine; rel the node's relations.
	m   *Machine[struct{}]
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
	// seen and store are the host's authorities, nil where the node keeps its own: ids is the
	// node's record by chunk id (true where a chunk was stored under it, false where it was seen
	// and not stored), and chunks its store.
	seen   SeenCache
	store  ChunkStore
	ids    map[string]bool
	chunks map[GroupID]map[uint32]Chunk
	draws  Draws[P]
	timers Timers
	// open is the groups known: open from the start (Known).
	open map[GroupID]bool
	// now is the time of the event the node is in.
	now time.Time
	// hooks are a test's views into the node's work.
	hooks nodeHooks[P]
}

// nodeHooks are a test's views into the node's work: each rule applied, and each send to a peer,
// with its asks.
type nodeHooks[P cmp.Ordered] struct {
	rule func(r nodeRule)
	sent func(p P, asks []AskItem)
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
	nrRules
)

// NewNode is a node that knows nothing yet: it runs cfg, notifies host, sends through w and runs
// the types reg names.
func NewNode[P cmp.Ordered](cfg Config, host Host, w *Writer, reg Registry) *Node[P] {
	n := &Node[P]{mine: Holdings{}, peers: PeerHoldings[P]{}, pushed: Pushes[P]{}, served: Served[P]{},
		origin: map[GroupID]*Origin[P]{}, m: NewMachine[struct{}](), rel: NewRelations[P](), w: w,
		ends: map[P]End{}, endPeer: map[End]P{}, cfg: cfg, host: host, reg: reg, ids: map[string]bool{},
		chunks: map[GroupID]map[uint32]Chunk{}, draws: randDraws[P]{}, open: map[GroupID]bool{}}
	if s, ok := host.(SeenCache); ok {
		n.seen = s
	}
	if s, ok := host.(ChunkStore); ok {
		n.store = s
	}
	if d, ok := host.(Draws[P]); ok {
		n.draws = d
	}
	if t, ok := host.(Timers); ok {
		n.timers = t
	}
	return n
}

// ConnDirection is which side opened a link's connection.
type ConnDirection uint8

const (
	ConnUnknown ConnDirection = iota
	ConnInbound
	ConnOutbound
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
	}
	return Link{end: e}
}

// joinLink sends the node's JOIN for the payload to p.
func (n *Node[P]) joinLink(p P) {
	n.rel.SendJoin(n.relEnv(), p, n.relEnv().OurJoin(TypePayload))
}

// AttachQueue gives end its storage: the writer takes entries for it from q, and what the node owes
// the peer is queued.
func (n *Node[P]) AttachQueue(now time.Time, end End, q Queue) QueueRef {
	n.now = now
	ref := n.w.attach(end, q)
	if p, ok := n.endPeer[end]; ok {
		n.rel.QueueOwedRelations(n.relEnv(), p)
	}
	return ref
}

// DetachQueue takes q's storage away; what the writer owes the end stays for the next queue.
func (n *Node[P]) DetachQueue(now time.Time, q QueueRef) {
	n.now = now
	n.w.detach(q)
}

// LinkDown is l's link closing (seacast-lite.md §8.1): the peer's state goes through PeerGone, its
// relations through Relations.Close, and its end and what the writer keeps for it go.
func (n *Node[P]) LinkDown(now time.Time, l Link) {
	n.now = now
	p, ok := n.endPeer[l.end]
	if !ok {
		return
	}
	PeerGone(PeerState[P]{Holdings: n.peers, Pushes: n.pushed, Offers: &n.offers, Asks: &n.asks,
		LastResorts: &n.lastResorts, Promises: &n.promises, IHave: &n.ihave, Ties: &n.ties}, p)
	n.rel.Close(p)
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

// Known makes g known: its group is open from now on (in T_of), so its first chunk opens nothing.
func (n *Node[P]) Known(now time.Time, g GroupID) {
	n.now = now
	n.open[g] = true
}

// Frame is one message from the peer at end (§4's on_frame, one message a frame): a chunk, a
// relation's message, a holding or an offer, or an ask.
func (n *Node[P]) Frame(now time.Time, end End, m Message) {
	n.now = now
	from, ok := n.endPeer[end]
	if !ok {
		return
	}
	switch m := m.(type) {
	case Chunk:
		n.count(nrAccept)
		OnChunk(nodeChunkEnv[P]{n}, &n.asks, from, m, n.host.ChunkID(m))
	case Join:
		n.rel.OnJoin(n.relEnv(), from, m)
	case Graft:
		n.rel.OnGraft(n.relEnv(), from, m)
	case Prune:
		n.rel.OnPrune(n.relEnv(), from, m)
	case Have:
		if m.Offer {
			n.onOffer(from, m)
			return
		}
		n.count(nrPeerHas)
		n.peers.OnHolding(nodeHoldEnv[P]{n}, from, m)
		n.w.notePeerHas(end, m.Group, m.Bits)
	case Want:
		answer, _ := OnWant(nodeWantEnv[P]{n}, n.peers, n.served, from, m)
		for _, i := range answer {
			n.count(nrServe)
			c, _ := n.chunk(m.Group, i)
			n.answer(from, c)
		}
	}
}

// onOffer is an offer from p: asked for through on_offer, its asks one WANT, or with AskOnOffer off
// only checked.
func (n *Node[P]) onOffer(p P, m Have) {
	n.count(nrOffered)
	if !n.cfg.AskOnOffer {
		if !ValidHave(m, n.indexCount(m.Group)) {
			n.fault(p, FaultInvalidOffer)
		}
		return
	}
	n.ihave.Frame(p)
	var w Bits
	for _, i := range OnOffer(nodeOfferEnv[P]{n}, &n.asks, p, m, n.now, n.cfg.Window) {
		w.Set(i)
	}
	if len(w) > 0 {
		n.want(p, m.Group, w)
	}
}

// PublishInput is what the node publishes: every chunk of one group, by index.
type PublishInput struct {
	Shards []Chunk
}

// PublishResult is a publish's outcome.
type PublishResult struct{}

// Publish is the source (seacast-lite.md §5.1): it holds every chunk and pushes each to the links
// SourcePlan chooses, SourceR of them (R_NODE when zero). Without Paced its whole holding goes to
// every link first; with it, each link's first chunk follows its lead.
func (n *Node[P]) Publish(now time.Time, in PublishInput) PublishResult {
	n.now = now
	r := n.cfg.SourceR
	if r == 0 {
		r = n.cfg.RNode
	}
	n.publish(in.Shards, func(g GroupID) ([][]P, []SourceSend[P]) {
		count := uint32(len(in.Shards)) // lint:ignore uintcast -- a group's chunk count.
		return SourcePlan(nodeSourceEnv[P]{n, g}, n.peers, n.pushed, g, count, r)
	}, nrSourcePlan)
	return PublishResult{}
}

// publish is Publish with the choice of whom each chunk goes to, and the rule that counts its pushes.
func (n *Node[P]) publish(chunks []Chunk, plan func(g GroupID) ([][]P, []SourceSend[P]), r nodeRule) {
	for _, c := range chunks {
		n.hold(c)
		n.remember(c)
	}
	g := chunks[0].Group
	n.m.CheckCompletion(n.env(), g)
	targets, sends := plan(g)
	if n.cfg.Paced {
		o := &Origin[P]{}
		n.origin[g] = o
		for _, c := range chunks {
			o.Plan(c.Index, targets[c.Index])
		}
		for _, s := range sends {
			if b, ok := o.Lead(s.Peer, s.Index); ok {
				n.count(nrSourceLead)
				_, done := OriginClaims(b, n.indexCount(g))
				n.send(s.Peer, Have{Group: g, Bits: b, Complete: done}, 0)
			}
			n.count(r)
			n.push(s.Peer, chunks[s.Index])
		}
		return
	}
	n.count(nrSourceHolding)
	n.sendHolding(g, n.links)
	for _, s := range sends {
		n.count(r)
		n.push(s.Peer, chunks[s.Index])
	}
}

// BlockInstalled is the gate's opening for root (seacast-lite.md §4.2's on_block_installed),
// through OpenGate: committed is the group the root commits, and every group under the root is
// released. The copies kept resume level 1 at once, so nothing is left to finish.
func (n *Node[P]) BlockInstalled(now time.Time, root [32]byte, committed GroupID) {
	n.now = now
	n.count(nrGate)
	OpenGate(nodeGateEnv[P]{nodeReleaseEnv[P]{n, committed}}, &n.pending, &n.ties, root,
		func(GroupID) bool { return true }, []GroupID{committed})
}

// upkeep is the relations' upkeep for the payload at a heartbeat (§4.1's maintain_relations).
func (n *Node[P]) upkeep(now time.Time) {
	n.now = now
	n.rel.MaintainRelations(n.relEnv(), TypePayload)
}

// Written is the writer's report for end, on the node's goroutine: a written ask opens its promise
// (with Retry), PROMISE after its write. An evicted ask opens none; its retry is armed already. A
// queue that evicted a relation is reported to the host.
func (n *Node[P]) Written(now time.Time, end End, r Report) {
	n.now = now
	p, ok := n.endPeer[end]
	if !ok {
		return
	}
	switch r.Kind {
	case ReportWritten:
		if !n.cfg.Retry {
			return
		}
		at := r.At
		for _, a := range r.WrittenAsks {
			g, i := a.Group, a.Index
			if n.promises.Open(g, i, p, at) {
				n.after(TimerPromise, max(0, n.cfg.Promise-now.Sub(at)), func() { n.promiseDue(g, i, p, at) })
			}
		}
	case ReportEvicted:
		if r.RelationEvicted {
			n.host.Event(NodeEvent{Kind: EventRelationEvicted, End: end})
		}
	}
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
	it := EntryItem{ID: n.item(), Msg: m, Marks: marks}
	rec := n.w.enqueueOne(n.ends[p], n.entry(), lane, it)
	if n.hooks.sent != nil {
		n.hooks.sent(p, nil)
	}
	return rec
}

// want asks p for w's indices of g, one ask item each in one entry, which the binding writes as one
// WANT. With Retry each arms the retry for when the window has closed; its promise opens when the
// ask is written (Written).
func (n *Node[P]) want(p P, g GroupID, w Bits) {
	items := make([]EntryItem, 0, w.Count())
	asks := make([]AskItem, 0, cap(items))
	for k, x := range w {
		for x != 0 {
			b := bits.TrailingZeros8(x)
			x &^= 1 << b
			id := n.item()
			i := uint32(k)*8 + uint32(b) // lint:ignore uintcast -- a byte offset within MaxHaveBytes.
			asks = append(asks, AskItem{Item: id, Group: g, Index: i, Purpose: AskOnOffer})
			items = append(items, EntryItem{ID: id, Ask: &asks[len(asks)-1]})
		}
	}
	n.w.enqueueEntry(n.ends[p], Entry{ID: n.entry(), Lane: LaneNormal, Items: items})
	if n.hooks.sent != nil {
		n.hooks.sent(p, asks)
	}
	if !n.cfg.Retry {
		return
	}
	for _, a := range asks {
		i := a.Index
		n.after(TimerRetry, n.cfg.Window+n.cfg.RetrySlack, func() { n.retry(g, i) })
	}
}

// holding is the node's holding of g. It claims complete alone, never claim_all, which no rule here
// sends. For a group the node publishes with Paced, it names what is acknowledged and is complete
// once that is every chunk (OriginClaims).
func (n *Node[P]) holding(g GroupID) Have {
	if o := n.origin[g]; o != nil {
		b := o.Acked()
		_, done := OriginClaims(b, n.indexCount(g))
		return Have{Group: g, Bits: b, Complete: done}
	}
	h := Have{Group: g, Complete: n.m.Lookup(g) != nil && n.m.Lookup(g).State == Complete}
	if e := n.mine[g]; e != nil {
		h.Bits = append(Bits(nil), e.Bits...)
	}
	return h
}

// sendHolding is send_have (§4.2): the node's holding of g to each of to.
func (n *Node[P]) sendHolding(g GroupID, to []P) {
	h := n.holding(g)
	for _, p := range to {
		n.send(p, h, 0)
	}
}

// answer is an answer to p's ask: recorded as pushed, as every chunk sent to p is, and marked an
// answer for the writer.
func (n *Node[P]) answer(p P, c Chunk) {
	e, _ := n.pushed.Entry(p, c.Group)
	e.Bits.Set(c.Index)
	n.send(p, c, MarkSolicited)
}

// push is a push of c to p, recorded as pushed.
func (n *Node[P]) push(p P, c Chunk) {
	e, _ := n.pushed.Entry(p, c.Group)
	e.Bits.Set(c.Index)
	n.send(p, c, MarkPush)
}

// --- The node's state ---

// scope is suppression_scope (§4.2): the links that may push g's family to the node. Without the
// node's relations, every link may.
func (n *Node[P]) scope(g GroupID) []P {
	if n.cfg.Relations { // the payload's one family and, at M = 1, its one colour
		return n.rel.InPushers(g.Type(), 0, 0)
	}
	return n.links
}

// joined says whether the link to p has joined type t. Without the node's relations no link sends
// a JOIN, and every link counts as joined to the payload, as a gossipsub link to a topic both ends
// subscribe to.
func (n *Node[P]) joined(p P, t TypeID) bool {
	if n.cfg.Relations {
		return n.rel.Joined(p, t)
	}
	return t == TypePayload
}

// hold stores c and claims it: the source's own chunks.
func (n *Node[P]) hold(c Chunk) {
	n.keep(c)
	n.claim(c.Group, c.Index)
}

// keep stores c under its index and records its id as stored: seen, and a copy of it acknowledged.
func (n *Node[P]) keep(c Chunk) {
	if n.store != nil {
		n.store.Put(c.Group, c.Index, c)
	} else {
		if n.chunks[c.Group] == nil {
			n.chunks[c.Group] = map[uint32]Chunk{}
		}
		n.chunks[c.Group][c.Index] = c
	}
	mid := n.host.ChunkID(c)
	n.ids[mid] = true
	if n.seen != nil {
		n.seen.MarkSeen(mid)
	}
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
	}
	if e.Bits.Has(i) {
		return false
	}
	e.Bits.Set(i)
	n.w.noteHeld(g, i)
	return true
}

// isSeen and markSeen are the seen cache: the host's where it keeps one, and the node's own record
// always.
func (n *Node[P]) isSeen(mid string) bool {
	if _, ok := n.ids[mid]; ok {
		return true
	}
	return n.seen != nil && n.seen.Seen(mid)
}

func (n *Node[P]) markSeen(mid string) {
	if _, ok := n.ids[mid]; !ok {
		n.ids[mid] = false
	}
	if n.seen != nil {
		n.seen.MarkSeen(mid)
	}
}

// objectType is g's type; ok is false for a type the node doesn't run.
func (n *Node[P]) objectType(g GroupID) (ObjectType, bool) {
	return n.reg.Type(g.Type())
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
}

// --- The node's timers ---

// after arms f, of kind, d from now, on the host's Timers.
func (n *Node[P]) after(kind TimerKind, d time.Duration, f func()) {
	if n.timers == nil {
		panic("seacast: a node armed a timer, and its host has no Timers")
	}
	n.timers.After(kind, d, func(now time.Time) {
		n.now = now
		f()
	})
}

// promiseDue is a promise's timer: Due parks p for g if the promise opened at at is still open.
func (n *Node[P]) promiseDue(g GroupID, i uint32, p P, at time.Time) {
	n.count(nrPromise)
	n.promises.Due(g, i, p, at, n.now, n.cfg.ParkTTL)
}

// retry is the retry's timer: RetryOffer for chunk i of g.
func (n *Node[P]) retry(g GroupID, i uint32) {
	n.count(nrRetry)
	RetryOffer(nodeRetryEnv[P]{n}, &n.asks, g, i, n.now, n.cfg.Window)
}

// lastResort is last_resort for chunk i of g, from the retry or an offer: with LastResort, Arm,
// whose timer runs askParked; otherwise nothing.
func (n *Node[P]) lastResort(g GroupID, i uint32) {
	n.count(nrLastResort)
	if n.cfg.LastResort {
		n.lastResorts.Arm(nodeRetryEnv[P]{n}, g, i, n.cfg.Promise)
	}
}

// askParked is the last resort's timer: AskParked for chunk i of g.
func (n *Node[P]) askParked(g GroupID, i uint32) {
	n.count(nrAskParked)
	n.lastResorts.AskParked(nodeRetryEnv[P]{n}, &n.asks, g, i, n.now, n.cfg.Window, n.cfg.RetrySlack)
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

// armBeat arms the node's next heartbeat if it isn't armed, at the next whole multiple of Heartbeat.
func (n *Node[P]) armBeat() {
	if !n.beat {
		n.beat = true
		hb := n.cfg.Heartbeat
		n.after(TimerHeartbeat, hb-time.Duration(n.now.UnixNano())%hb, n.heartbeat)
	}
}

// heartbeat is the node's heartbeat: HeartbeatLimits, whose retry is the node's, and, with Gossip,
// HeartbeatGossip, or with PacedGossip PaceHeartbeat; the next heartbeat armed while the history
// holds a chunk.
func (n *Node[P]) heartbeat() {
	n.count(nrHeartbeat)
	n.beat = false
	HeartbeatLimits(&n.ihave, &n.heldBack, n.retry)
	if n.cfg.Gossip {
		if n.cfg.PacedGossip {
			PaceHeartbeat(nodeGossipEnv[P]{n}, &n.history, &n.pace, n.now, n.cfg.DLazy, n.cfg.GossipFactor,
				n.cfg.GossipWindows)
			n.armPace()
		} else {
			HeartbeatGossip(nodeGossipEnv[P]{n}, &n.history, n.peers, n.pushed, n.cfg.DLazy, n.cfg.GossipFactor,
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

// paceTick is the paced gossip's tick: OnPaceTick, the next tick armed while a job waits.
func (n *Node[P]) paceTick() {
	n.count(nrPace)
	n.ticking = false
	OnPaceTick(nodeGossipEnv[P]{n}, &n.pace, n.peers, n.pushed, n.now, n.cfg.Heartbeat)
	n.armPace()
}
