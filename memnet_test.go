package seacast

import (
	"bufio"
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// An in-memory binding, for tests: nodes in one process, each link two in-memory streams that
// carry seacast-bindings.md §2.2's frames. The core gives the state (the node's holdings, the
// peers' holdings, the pushes), the group machine, the encoding, the relations, the forward's
// choice of whom to push and offer to, the intake of a holding, what a chunk's arrival does and
// whom the node's holding goes to, the answer to an ask, the asks on an offer, their retry, the
// promises and the park, the last resort, the IHAVE limits and what they hold back, the heartbeat's
// gossip and its pacing, the source's paced holding and, as an option, whom the source pushes, and
// the ties and the deferred store of a copy that waits for its gate. What the core has no rule for
// yet (level 1 and its gate, the seen cache and the store, and the asks on a quiet network), and the
// source's stripe that the older tests keep, this binding supplies in the simplest form itself. Every rule it applies,
// its own or the core's, is named below as a memRule and counted. Its own are the list of what a
// core node has still to take over before a binding can be this thin.

// memRule names a rule this binding applies: one of its own, or the core's where the binding still
// calls it by hand.
type memRule string

const (
	ruleSourceHolding memRule = "without the net's paced source, the source sends its whole holding to every link before any chunk"
	ruleSourceLead    memRule = "with the net's paced source, a link hears the source's holding just before its first chunk, naming what is acknowledged and that chunk, once (the core's Origin.Lead)"
	ruleOriginAcked   memRule = "with the net's paced source, a chunk acknowledged at the source joins its holding, which goes to every link, and is offered to the links not pushed it (the core's Origin.Ack)"
	ruleSourceStripe  memRule = "the source pushes chunk i to its link i mod degree, once"
	ruleSourcePlan    memRule = "with the net's sourceR, the source pushes each chunk to sourceR links through the core's SourcePlan: every link wanting it a candidate (with the core's relations, its out-pushees), fewest known first, ties to the larger index, the first copy of every chunk before any second; this counts its pushes"
	ruleDefer         memRule = "with the net's gate, a chunk whose gate is closed is deferred through the core's Pending.Defer: its sender is tied to its root through the core's Ties, and the copy is kept within the net's pendingPerPeer reservations per peer (0 by default: every reservation refused)"
	ruleTieWait       memRule = "with the net's gate, another copy of one that waits ties its sender through the core's Ties, and goes no further"
	ruleResume        memRule = "with the net's gate, a copy kept while the gate was closed resumes level 1 at its opening, through the core's OpenGate and OnValidated, before the ties release"
	ruleGate          memRule = "with the net's gate, a node's gate opens at its time, through the core's OpenGate: the copies kept resume, the core's Ties.Release makes each tied index its sender's offer again, and the core's RetryOffer runs for every chunk offered and not held (the ledger)"
	ruleAccept        memRule = "a chunk goes through the core's OnChunk (level 1 the bytes the source published, what waits for its gate the core's Pending, nothing expiring or out of the live window, the net's group open from the start, no probe or standing ask), and one it fills is stored under its index and its id"
	ruleHolding       memRule = "after each chunk the core's OnChunk fills, the whole holding, complete when the group is, goes where it sends it with a claim: every link (with the core's relations, its in-pushers) and the sender"
	ruleAck           memRule = "a copy of a chunk held, or under an id stored, is acknowledged where the core's OnChunk sends it: the sender alone"
	ruleForward       memRule = "a FORWARD node forwards an accepted chunk by the core's Forward, every link its pusher, every link wanting every index; this counts its pushes"
	ruleForwardRel    memRule = "with the core's relations, the same over its out-pushees"
	ruleOffer         memRule = "the core's Forward's offers go out as one-index offers, less what OfferBits drops"
	ruleOffered       memRule = "an offer received is counted; with the net's askOnOffer it goes through the core's OnOffer (nothing expired or deferred, every group admitted, every index wanted, no gate, tie, park or IHAVE limit, its offerers kept in the order they offered, and an ask open only with the net's retry) and the indices it asks go to the sender as one WANT, and otherwise it is checked by ValidHave and ignored: the sender's holding, sent after each chunk it accepts, already names it"
	rulePeerHas       memRule = "a holding received goes through the core's OnHolding: expired groups none, every group admitted, HAVE_TTL 1 and no window; a chunk it newly names is acknowledged at its source (ruleOriginAcked)"
	ruleRetry         memRule = "with the net's retry, one window and RETRY_SLACK after an ask on an offer or by the retry, the core's RetryOffer runs over the chunk's offerers in the order they offered it (nobody tied, the park the core's Promises keeps) and asks the one it names; this counts its runs"
	rulePromise       memRule = "with the net's retry, an ask written opens a promise through the core's Promises, once per chunk and peer while one is open, closed when the chunk arrives; PROMISE later the core's Due parks the peer for the group for PARK_TTL if it is still open; this counts the promises falling due"
	ruleLastResort    memRule = "the last resort, when every announcer of a chunk is parked or tied: with the net's lastResort the core's LastResorts.Arm, which arms AskParked PROMISE × 2ⁿ later, and otherwise nothing; this counts its calls"
	ruleAskParked     memRule = "with the net's lastResort, the last resort's timer runs the core's AskParked over the chunk's offerers in the order they offered it (nobody tied, the park the core's Promises keeps), the queue taking every ask; this counts its runs"
	ruleHoldBack      memRule = "with the net's IHAVE limits, an ask on an offer over them is held back through the core's HeldBack, and the node's next heartbeat is armed for it; this counts them"
	ruleHeartbeat     memRule = "a node's heartbeat, armed only while an ask is held back or, with the net's gossip, its history holds a chunk, runs the core's HeartbeatLimits (the IHAVE limits start again, and the retry runs for each chunk held back) and, with the gossip, its HeartbeatGossip, or with the paced gossip its PaceHeartbeat; this counts the heartbeats"
	ruleGossip        memRule = "with the net's gossip, a heartbeat offers the chunks the node forwarded or published in the last 3 heartbeats, less what each holds or was pushed, to a sample of the links outside its relations, drawn in turn (with the paced gossip, the ticks offer them, one link a tick); this counts the offers"
	rulePace          memRule = "with the net's paced gossip, a heartbeat queues a job for each link drawn through the core's PaceHeartbeat, and a tick every HEARTBEAT / 16, armed from the first job queued while any waits, runs the core's OnPaceTick: the first job still fresh and to a link is offered, one a tick; this counts the ticks"
	ruleAsk           memRule = "on a quiet network, a node not complete, whose gate is open, asks each missing index of the first link not tied for it whose holding has it, if the core's MayAsk allows: once, as the binding's clock stands still"
	ruleServe         memRule = "a WANT goes through the core's OnWant: no index outside, every group admitted, no probe, SERVE_LIMIT the net's; each index it answers is pushed, recorded as pushed"
	ruleFault         memRule = "a chunk failing level 1, a holding or an offer failing ValidHave, and an ask for an index the asker's holding has are each a Fault against the sender, and otherwise ignored"
)

type memNode struct {
	// Node is the core's state of the node, which the rules here change until they move into it.
	*Node[int]
	id      int
	forward bool
	links   []int
	asked   map[GroupID]*Bits // every index the node asked, by either rule, for the tests
	store   map[GroupID]map[uint32]Chunk
	seen    map[string]bool // the seen cache by chunk id: true where a chunk was stored under the id
	// gateClosed, with the net's gate, says the group's gate is closed.
	gateClosed bool
	net        *memNet
	events     []Event
	faults     []memFault // what the node's score would be told, in order
	// refs is the queue attached to each link's end, which flush writes from.
	refs map[int]QueueRef
}

// memQueueCap is a link's queue: room for anything a test sends, so no send is refused.
const memQueueCap = 1 << 20

// send is the node's send of m to p through its writer, written to the stream at once: the writer's
// queue is flushed after each send, so the frames go out in the order the rules sent them.
func (n *memNode) send(p int, m Message) { n.sendMarked(p, m, 0) }

// sendMarked is send with a chunk's marks.
func (n *memNode) sendMarked(p int, m Message, marks ChunkMarks) {
	n.Node.send(p, m, marks)
	n.flush(p)
}

// flush writes every entry the writer has for p to the stream, in the order it hands them out.
func (n *memNode) flush(p int) {
	ref := n.refs[p]
	for {
		b, ok, err := n.w.Poll(ref)
		if err != nil {
			n.net.t.Fatalf("node %d to %d: %v", n.id, p, err)
		}
		if !ok {
			return
		}
		b, mode := n.w.Finalize(ref, b)
		if mode == WriteBytes {
			for _, it := range b.Entry.Items {
				n.net.send(n.id, p, it.Msg)
			}
		}
		n.w.Done(ref, b, WriteOK, n.net.now)
	}
}

// The core's state that the tests read goes through these accessors. When the state moves into the
// core's Node, only their bodies change, and the tests stay as they are.
func (n *memNode) Mine() Holdings                 { return n.mine }
func (n *memNode) Peers() PeerHoldings[int]       { return n.peers }
func (n *memNode) Pushed() Pushes[int]            { return n.pushed }
func (n *memNode) Asks() *Asks[int]               { return &n.asks }
func (n *memNode) Served() Served[int]            { return n.served }
func (n *memNode) Offers() *Offers[int]           { return &n.offers }
func (n *memNode) Promises() *Promises[int]       { return &n.promises }
func (n *memNode) LastResorts() *LastResorts[int] { return &n.lastResorts }
func (n *memNode) IHave() *IHaveLimits[int]       { return &n.ihave }
func (n *memNode) HeldBack() *HeldBack            { return &n.heldBack }
func (n *memNode) History() *GossipHistory        { return &n.history }
func (n *memNode) Pace() *PaceQueue[int]          { return &n.pace }
func (n *memNode) Ties() *Ties[int]               { return &n.ties }
func (n *memNode) Pending() *Pending[int]         { return &n.pending }
func (n *memNode) Machine() *Machine[struct{}]    { return n.m }
func (n *memNode) Rel() *Relations[int]           { return n.rel }

// memFault is one Fault against a peer.
type memFault struct {
	from int
	f    Fault
}

func (n *memNode) fault(p int, f Fault) {
	n.net.rule(ruleFault)
	n.faults = append(n.faults, memFault{p, f})
}

// memNet is the nodes, their streams (from, to) and the group's level 1: the chunks the source
// published, against which a chunk is checked, as a commitment would check it.
type memNet struct {
	t       testing.TB
	nodes   []*memNode
	streams map[[2]int]*bytes.Buffer
	order   [][2]int
	group   GroupID
	n, k    int
	rNode   int // R_NODE, the forward's push budget
	limit   int // SERVE_LIMIT; 0 bounds nothing
	// sourceR: the source pushes each chunk to sourceR links (R) through the core's SourcePlan; 0 keeps
	// the binding's stripe.
	sourceR int
	// askOnOffer: an offer is asked for at once, through the core's OnOffer, instead of being
	// ignored.
	askOnOffer bool
	valid      map[uint32][]byte
	frames     map[Kind]int
	used       map[memRule]int
	// relations: the links are joined and grafted through the core's relations, and a forwarding
	// node pushes to its out-pushees instead of to every link.
	relations bool
	// paced: the source paces its holding through the core's Origin ([P4], §4.7): leads and
	// acknowledgements in place of its whole holding before any chunk.
	paced bool
	// retry: an ask on an offer opens a promise and arms the core's RetryOffer (seacast-lite.md
	// §6.1), and the clock moves to the next timer when the net is quiet.
	retry bool
	// lastResort: with the retry, a chunk whose announcers are all parked is asked of them once
	// more each, through the core's LastResorts (seacast-lite.md §6.1), instead of being left.
	lastResort bool
	// limits: with askOnOffer, §8.2's IHAVE limits per peer and heartbeat, maxIHaveMessages frames
	// and maxIHaveLength asks (MAX_IHAVE_MESSAGES, MAX_IHAVE_LENGTH), through the core's IHaveLimits.
	limits                           bool
	maxIHaveMessages, maxIHaveLength int
	// gossip: the heartbeat's gossip (seacast-lite.md §6.4), unpaced, to dLazy links or gossipFactor
	// of the eligible (D_LAZY, GOSSIP_FACTOR), through the core's HeartbeatGossip.
	gossip       bool
	dLazy        int
	gossipFactor float64
	// pacedGossip: with gossip, the heartbeat queues its offers, and a tick every memPaceTick offers
	// one ([c15]), through the core's PaceHeartbeat and OnPaceTick.
	pacedGossip bool
	// pendingPerPeer: with the net's gate, the copies the core's deferred store keeps per peer
	// (Limits.PendingPerPeer); 0 keeps none.
	pendingPerPeer int
	// now is the binding's clock: memNow until a timer fires.
	now    time.Time
	timers []memTimer // armed and not yet run, in the order armed
	// fired is the timers run, in order, and delivered the frames delivered since the last one.
	fired     []memFired
	delivered int
	// noTimerBaseline: the test has no timer baseline to check (a network built for a measurement).
	noTimerBaseline bool
}

func newMemNet(t testing.TB, n int, forward []bool, links [][2]int) *memNet {
	net := &memNet{t: t, streams: map[[2]int]*bytes.Buffer{}, frames: map[Kind]int{}, used: map[memRule]int{}, rNode: 2,
		now: memNow}
	for i := range n {
		clock := func() time.Time { return net.now }
		w := NewWriter(NewByteRoom(1<<30, time.Second, clock, nil), clock, func(End, Report) {}, WriterConfig{})
		net.nodes = append(net.nodes, &memNode{Node: newNode[int](w), id: i, forward: forward[i],
			asked: map[GroupID]*Bits{}, store: map[GroupID]map[uint32]Chunk{}, seen: map[string]bool{}, net: net,
			refs: map[int]QueueRef{}})
	}
	for _, l := range links {
		for _, d := range [][2]int{l, {l[1], l[0]}} {
			net.streams[d] = &bytes.Buffer{}
			net.order = append(net.order, d)
			n := net.nodes[d[0]]
			n.links = append(n.links, d[1])
			n.refs[d[1]] = n.w.attach(n.linkUp(d[1]), NewQueue(memQueueCap, nil))
		}
	}
	if _, test := t.(*testing.T); test {
		t.Cleanup(func() {
			if !t.Failed() && !net.noTimerBaseline {
				net.checkTimers()
			}
		})
	}
	return net
}

func (net *memNet) rule(r memRule) { net.used[r]++ }

// send writes m's frame on the stream from a to b. There is none from a node to itself or between
// two nodes not linked: sending on one fails the test.
func (net *memNet) send(a, b int, m Message) {
	f, err := AppendFrame(nil, m)
	if err != nil {
		net.t.Fatalf("node %d to %d: %v", a, b, err)
	}
	s := net.streams[[2]int{a, b}]
	if s == nil {
		net.t.Fatalf("node %d to %d: no link", a, b)
	}
	s.Write(f)
}

// deliver reads one frame from each non-empty stream in turn, until none has one. It says whether
// any frame moved.
func (net *memNet) deliver() bool {
	moved := false
	for progress := true; progress; {
		progress = false
		for _, d := range net.order {
			s := net.streams[d]
			if s.Len() == 0 {
				continue
			}
			br := bytes.NewReader(s.Bytes())
			r := bufio.NewReader(br)
			k, body, err := ReadFrame(r)
			if err != nil {
				net.t.Fatalf("stream %d to %d: %v", d[0], d[1], err)
			}
			s.Next(s.Len() - br.Len() - r.Buffered()) // the one frame read
			net.frames[k]++
			net.delivered++
			m, err := DecodeBody(k, body)
			if err != nil {
				net.t.Fatalf("stream %d to %d, kind %#x: %v", d[0], d[1], k, err)
			}
			net.nodes[d[1]].onMessage(d[0], m)
			progress, moved = true, true
		}
	}
	return moved
}

// peek is the first frame waiting on the stream from a to b, decoded, left in place.
func (net *memNet) peek(a, b int) Message {
	k, body, err := ReadFrame(bufio.NewReader(bytes.NewReader(net.streams[[2]int{a, b}].Bytes())))
	if err != nil {
		net.t.Fatalf("stream %d to %d: %v", a, b, err)
	}
	m, err := DecodeBody(k, body)
	if err != nil {
		net.t.Fatalf("stream %d to %d, kind %#x: %v", a, b, k, err)
	}
	return m
}

// closeLink closes the link between a and b, as a connection closes: its two streams go, with what
// waits on them, and each end drops the other from its links and forgets it (gone). Closing a link
// that isn't there fails the test.
func (net *memNet) closeLink(a, b int) {
	for _, d := range [][2]int{{a, b}, {b, a}} {
		if net.streams[d] == nil {
			net.t.Fatalf("node %d to %d: no link to close", d[0], d[1])
		}
		delete(net.streams, d)
		net.order = slices.DeleteFunc(net.order, func(e [2]int) bool { return e == d })
		n := net.nodes[d[0]]
		n.links = slices.DeleteFunc(n.links, func(p int) bool { return p == d[1] })
		n.gone(d[1])
		n.linkDown(d[1])
		delete(n.refs, d[1])
	}
}

// gone is the close of the node's connection to p (seacast-lite.md §8.1): the core's per-connection
// state goes through PeerGone, and p's relations through Relations.Close.
func (n *memNode) gone(p int) {
	PeerGone(PeerState[int]{Holdings: n.peers, Pushes: n.pushed, Offers: &n.offers, Asks: &n.asks,
		LastResorts: &n.lastResorts, Promises: &n.promises, IHave: &n.ihave, Ties: &n.ties}, p)
	n.rel.Close(p)
}

func (n *memNode) env() memEnv { return memEnv{n} }

// memPushChoice is the binding's choose_push: the peer's index as the tie-break, a draw that
// always takes the first place left, and no guard.
var memPushChoice = PushChoice[int]{
	Rank: func(p int) uint64 { return uint64(p) }, // lint:ignore uintcast -- a node index.
	Intn: func(int) int { return 0 },
}

// holding is the node's holding of g. It claims complete alone, never claim_all, which no rule here
// sends. For a group the node publishes with the net's paced source, it names what is acknowledged
// and is complete once that is every chunk (the core's OriginClaims).
func (n *memNode) holding(g GroupID) Have {
	if o := n.origin[g]; o != nil {
		b := o.Acked()
		_, done := OriginClaims(b, n.net.n)
		return Have{Group: g, Bits: b, Complete: done}
	}
	h := Have{Group: g, Complete: n.m.Lookup(g) != nil && n.m.Lookup(g).State == Complete}
	if e := n.mine[g]; e != nil {
		h.Bits = append(Bits(nil), e.Bits...)
	}
	return h
}

// sendHolding is send_have (§4.2): the node's holding of g to each of to.
func (n *memNode) sendHolding(g GroupID, to []int) {
	h := n.holding(g)
	for _, p := range to {
		n.send(p, h)
	}
}

// scope is suppression_scope (§4.2): the links that may push g's family to the node. Without the
// core's relations, every link may.
func (n *memNode) scope(g GroupID) []int {
	if n.net.relations { // the payload's one family and, at M = 1, its one colour
		return n.rel.InPushers(g.Type(), 0, 0)
	}
	return n.links
}

// joined says whether the link to p has joined type t. Without the core's relations no link sends
// a JOIN, and every link counts as joined to the payload, the one type every node runs, as a
// gossipsub link to a topic both ends subscribe to.
func (n *memNode) joined(p int, t TypeID) bool {
	if n.net.relations {
		return n.rel.Joined(p, t)
	}
	return t == TypePayload
}

// hold stores c and claims it, as the source does and as a test puts a chunk at a node directly.
func (n *memNode) hold(c Chunk) {
	n.keep(c)
	n.claim(c.Group, c.Index)
}

// keep stores c under its index and records its id as stored: seen, and a copy of it acknowledged.
func (n *memNode) keep(c Chunk) {
	if n.store[c.Group] == nil {
		n.store[c.Group] = map[uint32]Chunk{}
	}
	n.store[c.Group][c.Index] = c
	n.seen[n.net.chunkID(c)] = true
}

// claim sets index i of g in the node's holding, and says whether it was not there yet.
func (n *memNode) claim(g GroupID, i uint32) bool {
	e := n.mine[g]
	if e == nil {
		e = &Holding{}
		n.mine[g] = e
	}
	if e.Bits.Has(i) {
		return false
	}
	e.Bits.Set(i)
	return true
}

// chunkID is c's id (ChunkID); every chunk a test here sends has one.
func (net *memNet) chunkID(c Chunk) string {
	id, err := ChunkID(c)
	if err != nil {
		net.t.Fatalf("a chunk without an id: %v", err)
	}
	return id
}

// answer is an answer to p's ask: recorded as pushed, as every chunk sent to p is, and marked an
// answer for the writer.
func (n *memNode) answer(p int, c Chunk) {
	e, _ := n.pushed.Entry(p, c.Group)
	e.Bits.Set(c.Index)
	n.sendMarked(p, c, MarkSolicited)
}

func (n *memNode) push(p int, c Chunk) {
	e, _ := n.pushed.Entry(p, c.Group)
	e.Bits.Set(c.Index)
	n.sendMarked(p, c, MarkPush)
}

// publish is the source: its holding first, then each chunk to one link, striped, or with the
// net's sourceR to the links the core's SourcePlan chooses. With the net's paced source, a link's
// first chunk follows its lead in place of the whole holding.
func (n *memNode) publish(chunks []Chunk) {
	for _, c := range chunks {
		n.hold(c)
		n.remember(c)
	}
	g := chunks[0].Group
	n.m.CheckCompletion(n.env(), g)
	targets, sends, rule := n.sourcePushes(g, chunks)
	if n.net.paced {
		o := &Origin[int]{}
		n.origin[g] = o
		for _, c := range chunks {
			o.Plan(c.Index, targets[c.Index])
		}
		for _, s := range sends {
			if b, ok := o.Lead(s.Peer, s.Index); ok {
				n.net.rule(ruleSourceLead)
				_, done := OriginClaims(b, n.net.n)
				n.send(s.Peer, Have{Group: g, Bits: b, Complete: done})
			}
			n.net.rule(rule)
			n.push(s.Peer, chunks[s.Index])
		}
		return
	}
	n.net.rule(ruleSourceHolding)
	n.sendHolding(g, n.links)
	for _, s := range sends {
		n.net.rule(rule)
		n.push(s.Peer, chunks[s.Index])
	}
}

// sourcePushes is whom the source pushes each chunk of g to, and the sends in their order. Without
// the net's sourceR it is the binding's stripe, chunk i to link i mod degree, in index order; with
// it, the core's SourcePlan. chunks are the whole group's, by index.
func (n *memNode) sourcePushes(g GroupID, chunks []Chunk) ([][]int, []SourceSend[int], memRule) {
	if n.net.sourceR > 0 {
		count := uint32(len(chunks)) // lint:ignore uintcast -- a test's chunk count.
		targets, sends := SourcePlan(memSourceEnv{n, g}, n.peers, n.pushed, g, count, n.net.sourceR)
		return targets, sends, ruleSourcePlan
	}
	var targets [][]int
	var sends []SourceSend[int]
	for i, c := range chunks {
		p := n.links[i%len(n.links)]
		targets = append(targets, []int{p})
		sends = append(sends, SourceSend[int]{Peer: p, Index: c.Index})
	}
	return targets, sends, ruleSourceStripe
}

// memSourceEnv is the source's SourceEnv for a memNode and the group it publishes: its pool is the
// one a forwarding node pushes over, every link, or with the net's relations its out-pushees, or
// every link when it has none; every link's interest is ALL, its choice memPushChoice, and a push
// noted is recorded as pushed.
type memSourceEnv struct {
	n *memNode
	g GroupID
}

func (e memSourceEnv) Pool(uint32) []int {
	if e.n.net.relations { // the payload's one family and, at M = 1, its one colour
		if out := e.n.rel.OutPushees(e.g.Type(), 0, 0); len(out) > 0 {
			return out
		}
	}
	return e.n.links
}
func (e memSourceEnv) Interest(int) *Bits            { return nil }
func (e memSourceEnv) Choice(uint32) PushChoice[int] { return memPushChoice }
func (e memSourceEnv) NotePush(p int, i uint32) {
	en, _ := e.n.pushed.Entry(p, e.g)
	en.Bits.Set(i)
}

func (n *memNode) onMessage(from int, m Message) {
	switch m := m.(type) {
	case Chunk:
		n.net.rule(ruleAccept)
		OnChunk(memChunkEnv{n}, &n.asks, from, m, n.net.chunkID(m))
	case Join:
		n.rel.OnJoin(n.relEnv(), from, m)
	case Graft:
		n.rel.OnGraft(n.relEnv(), from, m)
	case Prune:
		n.rel.OnPrune(n.relEnv(), from, m)
	case Have:
		if m.Offer {
			n.net.rule(ruleOffered)
			if n.net.askOnOffer {
				n.ihave.Frame(from)
				var w Bits
				for _, i := range OnOffer(memOfferEnv{n}, &n.asks, from, m, n.net.now, memWindow) {
					w.Set(i)
					n.noteAsked(m.Group, i)
				}
				if len(w) > 0 {
					n.want(from, m.Group, w)
				}
				return
			}
			if !ValidHave(m, n.net.n) {
				n.fault(from, FaultInvalidOffer)
			}
			return
		}
		n.net.rule(rulePeerHas)
		n.peers.OnHolding(memHoldEnv{n}, from, m)
	case Want:
		answer, _ := OnWant(memWantEnv{n}, n.peers, n.served, from, m)
		for _, i := range answer {
			n.net.rule(ruleServe)
			n.answer(from, n.store[m.Group][i])
		}
	default:
		n.net.t.Fatalf("node %d: %T, which no rule here sends", n.id, m)
	}
}

// memNow is where the binding's clock starts, which stands still until a timer fires, memWindow
// its IWANT_WINDOW, memRetrySlack its RETRY_SLACK, memPromise its PROMISE, memParkTTL its
// PARK_TTL, memHeartbeat its HEARTBEAT, and memPaceTick the paced gossip's tick, HEARTBEAT / 16.
var (
	memNow        = time.Unix(0, 0)
	memWindow     = 200 * time.Millisecond
	memRetrySlack = 5 * time.Millisecond
	memPromise    = 400 * time.Millisecond
	memHeartbeat  = 700 * time.Millisecond
	memParkTTL    = 30 * time.Second
	memPaceTick   = memHeartbeat / 16
)

// memTimer is a duty armed for a later instant: a node's own (node its id, what its kind), or a
// test's input (node -1).
type memTimer struct {
	at   time.Time
	node int
	what string
	f    func()
}

// after arms f for d from now, as a test's input.
func (net *memNet) after(d time.Duration, f func()) {
	net.timers = append(net.timers, memTimer{net.now.Add(d), -1, "input", f})
}

// after arms the node's own duty f, of kind what, for d from now.
func (n *memNode) after(what string, d time.Duration, f func()) {
	n.net.timers = append(n.net.timers, memTimer{n.net.now.Add(d), n.id, what, f})
}

// memFired is one timer the old driver ran, in order: delivered is the frames delivered since the
// timer before it.
type memFired struct {
	at        time.Duration // after memNow
	node      int
	what      string
	delivered int
}

// closeGate closes the group's gate at the nodes given, each to open d from now (openGate): the
// net's gate. A gate opens at the source's publish anywhere else.
func (net *memNet) closeGate(d time.Duration, nodes ...int) {
	for _, k := range nodes {
		nd := net.nodes[k]
		nd.gateClosed = true
		nd.after("gate", d, nd.openGate)
	}
}

// openGate is the gate's opening for the group (on_block_installed), through the core's OpenGate:
// the net's group is the one its root commits, and every group under the root is released.
func (n *memNode) openGate() {
	n.net.rule(ruleGate)
	n.gateClosed = false
	g := n.net.group
	OpenGate(memGateEnv{memReleaseEnv{n}}, &n.pending, &n.ties, g.Key(), func(GroupID) bool { return true }, []GroupID{g})
}

// armed is the number of timers armed and not yet run.
func (net *memNet) armed() int { return len(net.timers) }

// fire moves the clock to the earliest timer, the first armed of those due at the same instant,
// and runs it. It says whether one ran.
func (net *memNet) fire() bool {
	if len(net.timers) == 0 {
		return false
	}
	k := 0
	for j, tm := range net.timers {
		if tm.at.Before(net.timers[k].at) {
			k = j
		}
	}
	tm := net.timers[k]
	net.timers = slices.Delete(net.timers, k, k+1)
	net.now = tm.at
	net.fired = append(net.fired, memFired{tm.at.Sub(memNow), tm.node, tm.what, net.delivered})
	net.delivered = 0
	tm.f()
	return true
}

// marks are the instants at which one node ran two timers due at that instant with a frame
// delivered between them. A driver that runs all of a node's due timers in one turn would run them
// with no delivery between, so only at these instants can it count differently from this one.
func (net *memNet) marks() []string {
	var out []string
	for i, b := range net.fired {
		if b.node < 0 {
			continue
		}
		moved := b.delivered
		for j := i - 1; j >= 0; j-- {
			a := net.fired[j]
			if a.at != b.at {
				break
			}
			if a.node == b.node {
				if moved > 0 {
					out = append(out, fmt.Sprintf("mark +%v node=%d %s then %s, %d frames between", b.at, b.node, a.what, b.what, moved))
				}
				break
			}
			moved += a.delivered
		}
	}
	return out
}

// updateTimers rewrites the timer baselines in testdata/timers instead of checking them.
var updateTimers = flag.Bool("update-timers", false, "rewrite testdata/timers from this run")

// checkTimers compares the timers run, and the marks, with the test's baseline in testdata/timers:
// the sequence of this driver, which runs one timer and then delivers. A driver that runs a node's
// due timers together must keep every count where no instant is marked.
func (net *memNet) checkTimers() {
	t := net.t
	var b strings.Builder
	b.WriteString("# The old driver's timers (memnet_test.go's fire), one a line in the order run: the time after\n")
	b.WriteString("# memNow, the owner (-1 a test's input), the kind and the frames delivered since the timer before.\n")
	for _, f := range net.fired {
		fmt.Fprintf(&b, "+%v node=%d %s delivered=%d\n", f.at, f.node, f.what, f.delivered)
	}
	b.WriteString("# Marks: one node ran two timers due at one instant with a frame delivered between them.\n")
	for _, m := range net.marks() {
		b.WriteString(m + "\n")
	}
	path := filepath.Join("testdata", "timers", t.Name()+".txt")
	if *updateTimers {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("timer baseline: %v (go test -run %s -update-timers writes it)", err, t.Name())
	}
	if got := b.String(); got != string(want) {
		t.Fatalf("timers run differ from %s:\n%s", path, got)
	}
}

// want sends p one WANT of w's indices of g. With the net's retry each arms the retry for when the
// window has closed, and opens a promise, with its timer, unless one is open to p for the chunk.
func (n *memNode) want(p int, g GroupID, w Bits) {
	n.send(p, Want{Group: g, Bits: w})
	if !n.net.retry {
		return
	}
	for _, i := range w.Indices() {
		n.after("retry", memWindow+memRetrySlack, func() { n.retry(g, i) })
		if at := n.net.now; n.promises.Open(g, i, p, at) {
			n.after("promise", memPromise, func() { n.promiseDue(g, i, p, at) })
		}
	}
}

// promiseDue is a promise's timer: the core's Due, which parks p for g if the promise opened at at
// is still open.
func (n *memNode) promiseDue(g GroupID, i uint32, p int, at time.Time) {
	n.net.rule(rulePromise)
	n.promises.Due(g, i, p, at, n.net.now, memParkTTL)
}

// retry is the retry's timer: the core's RetryOffer for chunk i of g.
func (n *memNode) retry(g GroupID, i uint32) {
	n.net.rule(ruleRetry)
	RetryOffer(memRetryEnv{n}, &n.asks, g, i, n.net.now, memWindow)
}

// lastResort is last_resort for chunk i of g, from the retry or an offer: with the net's
// lastResort the core's Arm, whose timer runs askParked, and otherwise nothing.
func (n *memNode) lastResort(g GroupID, i uint32) {
	n.net.rule(ruleLastResort)
	if n.net.lastResort {
		n.lastResorts.Arm(memRetryEnv{n}, g, i, memPromise)
	}
}

// holdBack keeps the ask of chunk i of g for the node's next heartbeat, armed now if it isn't:
// heartbeats fall every memHeartbeat from memNow.
func (n *memNode) holdBack(g GroupID, i uint32) {
	n.net.rule(ruleHoldBack)
	n.heldBack.Hold(g, i)
	n.armBeat()
}

// remember is gossip_history.put, with the net's gossip: c joins the history, and the node's next
// heartbeat is armed if it isn't.
func (n *memNode) remember(c Chunk) {
	if !n.net.gossip {
		return
	}
	n.history.Put(c.Group, c.Index)
	n.armBeat()
}

// armBeat arms the node's next heartbeat if it isn't armed: heartbeats fall every memHeartbeat
// from memNow.
func (n *memNode) armBeat() {
	if !n.beat {
		n.beat = true
		n.after("heartbeat", memHeartbeat-n.net.now.Sub(memNow)%memHeartbeat, n.heartbeat)
	}
}

// heartbeat is the node's heartbeat: the core's HeartbeatLimits, whose retry is the node's, and,
// with the net's gossip, its HeartbeatGossip, or with the paced gossip its PaceHeartbeat, the next
// heartbeat armed while the history holds a chunk.
func (n *memNode) heartbeat() {
	n.net.rule(ruleHeartbeat)
	n.beat = false
	HeartbeatLimits(&n.ihave, &n.heldBack, n.retry)
	if n.net.gossip {
		if n.net.pacedGossip {
			PaceHeartbeat(memGossipEnv{n}, &n.history, &n.pace, n.net.now, n.net.dLazy, n.net.gossipFactor,
				memGossipWindows)
			n.armPace()
		} else {
			HeartbeatGossip(memGossipEnv{n}, &n.history, n.peers, n.pushed, n.net.dLazy, n.net.gossipFactor,
				memGossipWindows)
		}
		if !n.history.Empty() {
			n.armBeat()
		}
	}
}

// armPace arms the node's next pace tick, memPaceTick from now, if it isn't armed and a job waits.
// Heartbeats fall at whole ticks from memNow, so the ticks fall where a ticker started at the first
// job and never stopped would put them; at a heartbeat's instant the tick comes after it.
func (n *memNode) armPace() {
	if !n.ticking && n.pace.Len() > 0 {
		n.ticking = true
		n.after("pace", memPaceTick, n.paceTick)
	}
}

// paceTick is the paced gossip's tick: the core's OnPaceTick, the next tick armed while a job waits.
func (n *memNode) paceTick() {
	n.net.rule(rulePace)
	n.ticking = false
	OnPaceTick(memGossipEnv{n}, &n.pace, n.peers, n.pushed, n.net.now, memHeartbeat)
	n.armPace()
}

// askParked is the last resort's timer: the core's AskParked for chunk i of g.
func (n *memNode) askParked(g GroupID, i uint32) {
	n.net.rule(ruleAskParked)
	n.lastResorts.AskParked(memRetryEnv{n}, &n.asks, g, i, n.net.now, memWindow, memRetrySlack)
}

// noteAsked records that the node asked index i of g.
func (n *memNode) noteAsked(g GroupID, i uint32) {
	if n.asked[g] == nil {
		n.asked[g] = &Bits{}
	}
	n.asked[g].Set(i)
}

// ask is the quiet network's rule: each missing index of the first link that holds it, if MayAsk
// allows. It says whether the node asked anything.
func (n *memNode) ask(g GroupID) bool {
	if s := n.m.Lookup(g); s != nil && s.State == Complete || n.gateClosed {
		return false
	}
	wants := map[int]*Bits{}
	for i := range n.net.n {
		idx := uint32(i)
		if n.mine.Held(g, idx) {
			continue
		}
		for _, p := range n.links {
			if n.ties.Tied(p, g, idx) {
				continue
			}
			if h := n.peers.Of(p, g); h != nil && h.Bits.Has(idx) {
				if n.asks.MayAsk(g, idx, p, n.net.now, memWindow) {
					if wants[p] == nil {
						wants[p] = &Bits{}
					}
					wants[p].Set(idx)
					n.noteAsked(g, idx)
				}
				break
			}
		}
	}
	for _, p := range n.links {
		if w := wants[p]; w != nil {
			n.net.rule(ruleAsk)
			n.send(p, Want{Group: g, Bits: *w})
		}
	}
	return len(wants) > 0
}

// memEnv is the group machine's Env for a memNode: a type of n indices, all wanted, that completes
// at k = n and has no decode and no later duty.
type memEnv struct{ n *memNode }

func (e memEnv) Now() time.Time { return e.n.net.now }
func (e memEnv) After(time.Duration, Timer) {
	e.n.net.t.Fatal("a later duty armed, for a type without one")
}
func (e memEnv) Event(_ GroupID, ev Event) { e.n.events = append(e.n.events, ev) }
func (e memEnv) Known(GroupID) bool        { return true }
func (e memEnv) Holdings() Holdings        { return e.n.mine }
func (e memEnv) Interest(GroupID) *Bits {
	var all Bits
	for i := range e.n.net.n {
		all.Set(uint32(i))
	}
	return &all
}
func (e memEnv) IndexCount(GroupID) int                    { return e.n.net.n }
func (e memEnv) Threshold(GroupID) int                     { return e.n.net.k }
func (e memEnv) DecodeAtK(GroupID) bool                    { return false }
func (e memEnv) DecodeLater(GroupID) (time.Duration, bool) { return 0, false }
func (e memEnv) KnownAt(GroupID) (time.Time, bool)         { return time.Time{}, false }
func (e memEnv) Expired(GroupID) bool                      { return false }
func (e memEnv) DropQueuedAsks(GroupID)                    {}
func (e memEnv) ClosePromises(g GroupID)                   { e.n.promises.CloseGroup(g) }
func (e memEnv) SendHolding(g GroupID)                     { e.n.sendHolding(g, e.n.scope(g)) }
func (e memEnv) DropGroup(g GroupID)                       { DropGroup(memDropEnv{}, &e.n.history, &e.n.pace, g) }
func (e memEnv) StartDecode(GroupID, uint64) (int, bool)   { return 0, false }
func (e memEnv) JudgeProbe(GroupID)                        {}
func (e memEnv) SettleByClaims(GroupID) bool               { return false }

// memDropEnv is drop_group's DropGroupEnv for a memNode: its streams are the wire, so nothing waits
// in a queue to be discarded. A memNode never decodes, so its groups never fail and drop_group never
// runs.
type memDropEnv struct{}

func (memDropEnv) DiscardQueued(GroupID) {}

// memChunkEnv is on_chunk's ChunkEnv for a memNode. Level 1 is the bytes the source published,
// and with the net's gate a chunk is deferred while the node's gate is closed; the deferred copy
// ties its sender through the core's Ties and is not kept, so no copy waits. Nothing expires or
// leaves the live window; the net's group is open from the
// start, and a chunk fills it alone, at its own index. The node keeps no probe, standing ask or
// rebuilt chunk; its promises, with the net's retry, a chunk's arrival closes. The group machine is
// the node's, and a forwarding node forwards by the core's Forward.
type memChunkEnv struct{ n *memNode }

func (e memChunkEnv) Seen(mid string) bool                       { _, ok := e.n.seen[mid]; return ok }
func (e memChunkEnv) Pending(mid string) bool                    { return e.n.pending.Has(mid) }
func (e memChunkEnv) Accepted(mid string) bool                   { return e.n.seen[mid] }
func (e memChunkEnv) Project(c Chunk) []Projection               { return []Projection{{c.Group, c.Index}} }
func (e memChunkEnv) ProbeAnswer(GroupID, uint32, int)           {}
func (e memChunkEnv) Expired(GroupID) bool                       { return false }
func (e memChunkEnv) Live(Chunk) bool                            { return true }
func (e memChunkEnv) Fault(p int, f Fault)                       { e.n.fault(p, f) }
func (e memChunkEnv) Opened(g GroupID) bool                      { return g == e.n.net.group }
func (e memChunkEnv) Received(g GroupID, i uint32) bool          { _, ok := e.n.store[g][i]; return ok }
func (e memChunkEnv) Rebuilt(GroupID, uint32) bool               { return false }
func (e memChunkEnv) ServeStanding(GroupID, uint32)              {}
func (e memChunkEnv) ServeWaitingProbe(GroupID, uint32)          {}
func (e memChunkEnv) Claim(g GroupID, i uint32) bool             { return e.n.claim(g, i) }
func (e memChunkEnv) CheckCompletion(g GroupID)                  { e.n.m.CheckCompletion(e.n.env(), g) }
func (e memChunkEnv) Scope(g GroupID) []int                      { return e.n.scope(g) }
func (e memChunkEnv) Store(_ GroupID, _ uint32, c Chunk, _ bool) { e.n.keep(c) }
func (e memChunkEnv) Invalid(g GroupID) bool {
	s := e.n.m.Lookup(g)
	return s != nil && s.State == Invalid
}
func (e memChunkEnv) MarkSeen(mid string) {
	if _, ok := e.n.seen[mid]; !ok {
		e.n.seen[mid] = false
	}
}
func (e memChunkEnv) Verify(c Chunk) Verdict {
	if e.n.gateClosed {
		return VerdictDefer
	}
	if want, ok := e.n.net.valid[c.Index]; !ok || c.Group != e.n.net.group || !bytes.Equal(c.Data, want) {
		return VerdictReject
	}
	return VerdictAccept
}
func (e memChunkEnv) SendHave(to []int, g GroupID, claim bool) {
	if claim {
		e.n.net.rule(ruleHolding)
	} else {
		e.n.net.rule(ruleAck)
	}
	e.n.sendHolding(g, to)
}
func (e memChunkEnv) Duty(GroupID) Duty {
	if e.n.forward {
		return DutyForward
	}
	return DutyNone
}
func (e memChunkEnv) Forward(from int, c Chunk, _ []Projection) {
	n := e.n
	pushers, rule := n.links, ruleForward
	if n.net.relations { // the payload's one family and, at M = 1, its one colour
		pushers, rule = n.rel.OutPushees(c.Group.Type(), 0, 0), ruleForwardRel
	}
	push, offer := Forward(n.peers, n.pushed, c.Group, c.Index, from, pushers, n.net.rNode,
		func(int) bool { return true }, memPushChoice)
	for _, p := range push {
		n.net.rule(rule)
		n.push(p, c)
	}
	var one Bits
	one.Set(c.Index)
	for _, p := range offer {
		if b := OfferBits(n.peers, n.pushed, p, c.Group, one, nil); len(b) > 0 {
			n.net.rule(ruleOffer)
			n.send(p, Have{Group: c.Group, Bits: b, Offer: true})
		}
	}
	n.remember(c)
}

// ClosePromises is close_promises: chunk i of g arrived, and what was kept to ask for it goes: its
// promises, its offers and the last resort's count.
func (e memChunkEnv) ClosePromises(g GroupID, i uint32) {
	e.n.promises.Close(g, i)
	e.n.offers.Close(g, i)
	e.n.lastResorts.Forget(g, i)
}
func (e memChunkEnv) Tie(p int, c Chunk) {
	e.n.net.rule(ruleTieWait)
	e.n.ties.Tie(memTieEnv(e), p, c, 0)
}
func (e memChunkEnv) Defer(p int, c Chunk) {
	if !e.n.gateClosed {
		e.n.net.t.Fatalf("node %d: a chunk from %d deferred, where no gate is closed", e.n.id, p)
	}
	e.n.net.rule(ruleDefer)
	lim := Limits{PendingPerPeer: e.n.net.pendingPerPeer}
	if _, again := e.n.pending.Defer(memDeferEnv{memTieEnv(e)}, &e.n.ties, p, c, e.n.net.chunkID(c), lim); again {
		e.n.net.t.Fatalf("node %d: a chunk from %d found its gate open at defer, where level 1 answers at once", e.n.id, p)
	}
}
func (e memChunkEnv) Open(GroupID, Chunk) {
	e.n.net.t.Fatalf("node %d: a group opened, where the net's is open from the start", e.n.id)
}

// memTieEnv is tie's TieEnv for a memNode: the group's root is its key, every chunk names slot 0,
// which stays live, nothing expires, every group is admitted, the net's group has its count from the
// start, and a tie closes the sender's promise in the core's Promises.
type memTieEnv struct{ n *memNode }

func (e memTieEnv) Root(c Chunk) [32]byte                     { return c.Group.Key() }
func (e memTieEnv) Slot(Chunk) uint64                         { return 0 }
func (e memTieEnv) Expired(GroupID) bool                      { return false }
func (e memTieEnv) Live(uint64) bool                          { return true }
func (e memTieEnv) Admitted(int, GroupID) bool                { return true }
func (e memTieEnv) ClosePromiseOf(g GroupID, i uint32, p int) { e.n.promises.CloseFrom(g, i, p) }
func (e memTieEnv) IndexCount(GroupID) (uint32, bool)         { return memCount(e.n), true }

// memDeferEnv is defer's DeferEnv for a memNode: a tie's reads, and level 1 the chunk env's.
type memDeferEnv struct{ memTieEnv }

func (e memDeferEnv) Verify(c Chunk) Verdict { return memChunkEnv(e.memTieEnv).Verify(c) }

// memCount is the net's chunk count as an index count.
func memCount(n *memNode) uint32 { return uint32(n.net.n) }

// memReleaseEnv is a release's ReleaseEnv for a memNode: nothing expires, the root commits the
// net's group alone, every link joined the payload, the park and the last resort's count are the
// core's Promises and LastResorts, and the offer table is the node's. A dropped offer closes the
// peer's promise; the recovery is the node's retry.
type memReleaseEnv struct{ n *memNode }

func (e memReleaseEnv) Expired(GroupID) bool                { return false }
func (e memReleaseEnv) Commits(g GroupID) bool              { return g == e.n.net.group }
func (e memReleaseEnv) LiftPark(p int, g GroupID)           { e.n.promises.Unpark(p, g) }
func (e memReleaseEnv) IndexCount(GroupID) (uint32, bool)   { return memCount(e.n), true }
func (e memReleaseEnv) Joined(int, GroupID) bool            { return true }
func (e memReleaseEnv) Holds(g GroupID, i uint32) bool      { return e.n.mine.Held(g, i) }
func (e memReleaseEnv) AddOffer(p int, g GroupID, i uint32) { memOfferEnv(e).AddOffer(p, g, i) }
func (e memReleaseEnv) Authenticable(GroupID) bool          { return !e.n.gateClosed }
func (e memReleaseEnv) RetryOffer(g GroupID, i uint32)      { e.n.retry(g, i) }
func (e memReleaseEnv) ClearAskedParked(g GroupID, i uint32, p int) {
	e.n.lastResorts.Discard(g, i, p)
}
func (e memReleaseEnv) DropOffer(p int, g GroupID, i uint32) {
	e.n.offers.Drop(p, g, i)
	e.n.promises.CloseFrom(g, i, p)
}

// memGateEnv is the gate's opening's GateEnv for a memNode: a release's, a copy resumed through the
// core's OnValidated with level 1, no ask from before the gate to test, the ledger the chunks offered
// and not held, in index order, and its retry the core's RetryOffer at once.
type memGateEnv struct{ memReleaseEnv }

func (e memGateEnv) Resume(w Waiting[int]) {
	e.n.net.rule(ruleResume)
	c := memChunkEnv(e.memReleaseEnv)
	OnValidated(c, &e.n.asks, w.Peer, w.Chunk, w.ID, c.Verify(w.Chunk))
}
func (e memGateEnv) DropOutside(GroupID) {}
func (e memGateEnv) Ledger(g GroupID) []uint32 {
	return e.n.offers.Ledger(g, e.n.links, func(i uint32) bool { return e.n.mine.Held(g, i) })
}
func (e memGateEnv) RetryOffer(g GroupID, i uint32) {
	RetryOffer(memRetryEnv(e.memReleaseEnv), &e.n.asks, g, i, e.n.net.now, memWindow)
}

// memHoldEnv is on_holding's HoldingEnv for a memNode: no group expires, every group is admitted,
// a holding lives one heartbeat, and there is no window to release. A chunk is acknowledged at
// its source only with the net's paced source. No rule here sends a claim of a whole group.
type memHoldEnv struct{ n *memNode }

func (e memHoldEnv) Expired(GroupID) bool         { return false }
func (e memHoldEnv) IndexCount(GroupID) int       { return e.n.net.n }
func (e memHoldEnv) Admitted(int, GroupID) bool   { return true }
func (e memHoldEnv) Joined(p int, t TypeID) bool  { return e.n.joined(p, t) }
func (e memHoldEnv) HaveTTL() int                 { return 1 }
func (e memHoldEnv) Fault(p int, f Fault)         { e.n.fault(p, f) }
func (e memHoldEnv) Release(int, GroupID, uint32) {}
func (e memHoldEnv) OriginAcked(g GroupID, i uint32) {
	o := e.n.origin[g]
	if o == nil {
		return
	}
	offer, newly := o.Ack(i, e.n.links)
	if !newly {
		return
	}
	e.n.net.rule(ruleOriginAcked)
	e.n.sendHolding(g, e.n.scope(g))
	var b Bits
	b.Set(i)
	for _, p := range offer {
		e.n.send(p, Have{Group: g, Bits: b, Offer: true})
	}
}
func (e memHoldEnv) NoteClaim(p int, _ GroupID) {
	e.n.net.t.Fatalf("node %d: a claim from %d, which no rule here makes", e.n.id, p)
}

// memWantEnv is on_want's WantEnv for a memNode: every link's interest is ALL, so no index is
// outside, every group is admitted, and the net's SERVE_LIMIT holds. No rule here sends a probe.
type memWantEnv struct{ n *memNode }

func (e memWantEnv) Joined(p int, t TypeID) bool       { return e.n.joined(p, t) }
func (e memWantEnv) Expired(GroupID) bool              { return false }
func (e memWantEnv) IndexBound(GroupID) int            { return e.n.net.n }
func (e memWantEnv) Outside(int, GroupID, uint32) bool { return false }
func (e memWantEnv) AdmittedGroup(int, GroupID) bool   { return true }
func (e memWantEnv) ServeLimit(GroupID) int            { return e.n.net.limit }
func (e memWantEnv) Fault(p int, f Fault)              { e.n.fault(p, f) }
func (e memWantEnv) Held(g GroupID, i uint32) bool     { _, ok := e.n.store[g][i]; return ok }
func (e memWantEnv) ProbeOfClaim(p int, _ GroupID, _ uint32) bool {
	e.n.net.t.Fatalf("node %d: a probe from %d, which no rule here makes", e.n.id, p)
	return false
}
func (e memWantEnv) ServeProbe(p int, _ GroupID, _ uint32) {
	e.n.net.t.Fatalf("node %d: a probe's answer to %d, which no rule here makes", e.n.id, p)
}

// memOfferEnv is on_offer's OfferEnv for a memNode: nothing expires or waits for a start delay,
// every group is admitted and every index wanted; nothing may be pulled while the node's gate is
// closed, and its ties are the core's Ties. With the net's
// limits, its IHAVE limits and what they hold back are the core's IHaveLimits and HeldBack.
// Its offer table is each chunk's offerers in order; with the net's retry, its open asks and parks
// are the core's Promises, and its last resort is the node's (lastResort). Its draw keeps the
// candidates' order.
type memOfferEnv struct{ n *memNode }

func (e memOfferEnv) Expired(GroupID) bool           { return false }
func (e memOfferEnv) IndexCount(GroupID) int         { return e.n.net.n }
func (e memOfferEnv) Admitted(int, GroupID) bool     { return true }
func (e memOfferEnv) Deferred(int, Have) bool        { return false }
func (e memOfferEnv) Wants(GroupID, uint32) bool     { return true }
func (e memOfferEnv) Holds(g GroupID, i uint32) bool { return e.n.mine.Held(g, i) }
func (e memOfferEnv) Gated(GroupID, uint32) bool     { return e.n.gateClosed }
func (e memOfferEnv) Tied(p int, g GroupID, i uint32) bool {
	return e.n.ties.Tied(p, g, i)
}
func (e memOfferEnv) Parked(p int, g GroupID) bool { return e.n.promises.Parked(p, g, e.n.net.now) }
func (e memOfferEnv) Outstanding(p int, g GroupID, i uint32) bool {
	return e.n.promises.Promised(p, g, i)
}
func (e memOfferEnv) Intn(n int) int { return n - 1 }
func (e memOfferEnv) OverLimits(p int) bool {
	return e.n.net.limits && e.n.ihave.Over(p, e.n.net.maxIHaveMessages, e.n.net.maxIHaveLength)
}
func (e memOfferEnv) Asked(p int)                         { e.n.ihave.Ask(p) }
func (e memOfferEnv) Fault(p int, f Fault)                { e.n.fault(p, f) }
func (e memOfferEnv) AddOffer(p int, g GroupID, i uint32) { e.n.offers.Add(p, g, i) }
func (e memOfferEnv) LastResort(g GroupID, i uint32)      { e.n.lastResort(g, i) }
func (e memOfferEnv) HoldBack(_ int, g GroupID, i uint32) { e.n.holdBack(g, i) }

// memRetryEnv is retry_offer's RetryEnv for a memNode: nothing expires, the ties are the core's
// Ties, the park is the core's Promises', and a chunk's announcers are the core's Offers', among the
// node's links, ranked alike (the larger link first beyond the ordered list).
// The pull stops as the node's machine stops it. It is the last resort's LastResortEnv too, its
// queue taking every ask; the last resort itself is the node's (lastResort).
type memRetryEnv struct{ n *memNode }

func (e memRetryEnv) Held(g GroupID, i uint32) bool { return e.n.mine.Held(g, i) }
func (e memRetryEnv) Expired(GroupID) bool          { return false }
func (e memRetryEnv) Announcers(g GroupID, i uint32) []int {
	return e.n.offers.Announcers(g, i, e.n.links, func(int) uint64 { return 0 })
}
func (e memRetryEnv) Parked(p int, g GroupID) bool { return e.n.promises.Parked(p, g, e.n.net.now) }
func (e memRetryEnv) Tied(p int, g GroupID, i uint32) bool {
	return e.n.ties.Tied(p, g, i)
}
func (e memRetryEnv) Outstanding(p int, g GroupID, i uint32) bool {
	return e.n.promises.Promised(p, g, i)
}
func (e memRetryEnv) StopPull(g GroupID) bool {
	s := e.n.m.Lookup(g)
	return s != nil && s.StopPull
}
func (e memRetryEnv) RetryLater(g GroupID, i uint32) {
	e.n.after("retry", memWindow+memRetrySlack, func() { e.n.retry(g, i) })
}
func (e memRetryEnv) Ask(p int, g GroupID, i uint32) {
	var w Bits
	w.Set(i)
	e.n.noteAsked(g, i)
	e.n.want(p, g, w)
}
func (e memRetryEnv) LastResort(g GroupID, i uint32) { e.n.lastResort(g, i) }
func (e memRetryEnv) AskParkedAfter(g GroupID, i uint32, d time.Duration) {
	e.n.after("last resort", d, func() { e.n.askParked(g, i) })
}
func (e memRetryEnv) Enqueue(p int, g GroupID, i uint32) bool {
	e.Ask(p, g, i)
	return true
}

// memGossipEnv is the heartbeat gossip's GossipEnv for a memNode. Its eligible links are those
// outside the node's relations: with the net's relations, those that push the payload's one family
// neither to it nor from it; without them, every link of a node that doesn't forward and none of
// one that does, which pushes to each. Every link is joined, and admitted. Its draw takes the
// eligible in turn, from where the last draw stopped. Every group is gossiped (the payload's
// ANNOUNCE_EXTRA is SAMPLE), every link's interest is ALL, and every offer is sent. It is the paced
// gossip's PaceEnv too: a link stays connected.
type memGossipEnv struct{ n *memNode }

// memGossipWindows is how many heartbeats' chunks the history keeps: stock gossipsub's 3.
const memGossipWindows = 3

func (e memGossipEnv) Eligible() []int {
	n := e.n
	var related []int
	switch {
	case n.net.relations: // the payload's one family and, at M = 1, its one colour
		related = slices.Concat(n.rel.OutPushees(TypePayload, 0, 0), n.rel.InPushers(TypePayload, 0, 0))
	case n.forward:
		related = n.links
	}
	var out []int
	for _, p := range n.links {
		if n.joined(p, TypePayload) && !slices.Contains(related, p) {
			out = append(out, p)
		}
	}
	return out
}
func (e memGossipEnv) Sample(ps []int, k int) []int {
	var out []int
	for j := range k {
		out = append(out, ps[(e.n.draw+j)%len(ps)])
	}
	e.n.draw += k
	return out
}
func (e memGossipEnv) Connected(p int) bool        { return slices.Contains(e.n.links, p) }
func (e memGossipEnv) Gossiped(GroupID) bool       { return true }
func (e memGossipEnv) Interest(int, GroupID) *Bits { return nil }
func (e memGossipEnv) Announce(p int, g GroupID, b Bits) {
	e.n.net.rule(ruleGossip)
	e.n.send(p, Have{Group: g, Bits: b, Offer: true})
}

// memRelEnv is the relations' RelationEnv for a memNode: the payload only, its one family, at
// M = 1, kept as seacast-lite.md's mesh is (SYMMETRIC; §6.1), every link with interest ALL. Its
// draws take the first candidates, and its queues admit every message.
type memRelEnv struct{ n *memNode }

var (
	memDigest    = [4]byte{0xde, 0xad, 0xbe, 0xef}
	memRelParams = RelationParams{M: 1, FLo: 2, FHi: 3, DOut: 2, DOutFast: 2, DOutMax: 3, Symmetric: true}
)

func (n *memNode) relEnv() memRelEnv { return memRelEnv{n} }

func (e memRelEnv) Now() time.Time                       { return time.Unix(0, 0) }
func (e memRelEnv) RunsType(t TypeID) bool               { return t == TypePayload }
func (e memRelEnv) RelationParams(TypeID) RelationParams { return memRelParams }
func (e memRelEnv) OurJoin(t TypeID) Join {
	d := DutyNone
	if e.n.forward {
		d = DutyForward
	}
	return Join{ObjectType: t, ForkDigest: memDigest, Interest: InterestAll, Duty: d, Colours: memRelParams.M}
}
func (e memRelEnv) Send(p int, m Message, _ bool) bool { e.n.send(p, m); return true }
func (e memRelEnv) HasRoom(int) bool                   { return true }
func (e memRelEnv) Wake(int)                           {}
func (e memRelEnv) FamiliesWithDuty(TypeID) []FamilyID {
	if e.n.forward {
		return []FamilyID{0}
	}
	return nil
}
func (e memRelEnv) WantsFamily(TypeID, FamilyID) bool { return true }
func (e memRelEnv) Covers(_ int, _ TypeID, j Join, _ FamilyID) bool {
	return j.Interest == InterestAll
}
func (e memRelEnv) FastUplink() bool             { return false }
func (e memRelEnv) Sample(ps []int, k int) []int { return ps[:k] }
func (e memRelEnv) Announce(p int, _ TypeID, _ FamilyID, _ Colour) {
	if len(e.n.mine) > 0 {
		e.n.net.t.Fatalf("node %d: an announcement to %d, which no rule here makes", e.n.id, p)
	}
}

// join opens every link: each end sends its JOIN as it opens the link (§4.1's send_join), so the
// two cross and neither is answered.
func (net *memNet) join() {
	for _, n := range net.nodes {
		for _, p := range n.links {
			n.rel.SendJoin(n.relEnv(), p, n.relEnv().OurJoin(TypePayload))
		}
	}
	net.deliver()
}

// heartbeats runs each node's relation upkeep in turn, delivering after each, until a round of
// them moves no frame. It returns the rounds run, the quiet one included.
func (net *memNet) heartbeats() int {
	for round := 1; ; round++ {
		if round > 10 {
			net.t.Fatal("the relations still moving after 10 rounds")
		}
		moved := false
		for _, n := range net.nodes {
			n.rel.MaintainRelations(n.relEnv(), TypePayload)
			moved = net.deliver() || moved
		}
		if !moved {
			return round
		}
	}
}

// payload gives the net a group of n chunks, complete at k = n, and returns its chunks.
func (net *memNet) payload(n int) []Chunk {
	var k [32]byte
	k[0] = 0x5e
	net.group, net.n, net.k = NewGroupID(TypePayload, k, 0), n, n
	net.valid = map[uint32][]byte{}
	var chunks []Chunk
	for i := range uint32(n) {
		c := Chunk{Group: net.group, Index: i, Context: make([]byte, PayloadContextLen),
			Header: make([]byte, DescriptorLen), Data: []byte(fmt.Sprintf("chunk %d", i))}
		net.valid[i] = c.Data
		chunks = append(chunks, c)
	}
	return chunks
}

// run publishes the chunks at node 0, then settles.
func (net *memNet) run(chunks []Chunk) {
	net.nodes[0].publish(chunks)
	net.settle()
}

// settle delivers and lets the nodes ask until none asks.
func (net *memNet) settle() {
	for round := 0; ; round++ {
		if round > 30 {
			net.t.Fatal("no end after 30 rounds")
		}
		net.deliver()
		asked := false
		for _, nd := range net.nodes {
			asked = nd.ask(net.group) || asked
		}
		if !asked && !net.fire() {
			break
		}
	}
}

// complete checks that every node is COMPLETE, once, holding every chunk, knows every link
// complete, and has no fault against any peer.
func (net *memNet) complete() {
	t := net.t
	for _, nd := range net.nodes {
		s := nd.m.Lookup(net.group)
		if s == nil || s.State != Complete || nd.mine.Count(net.group) != net.n {
			t.Fatalf("node %d: %d of %d held, state %v", nd.id, nd.mine.Count(net.group), net.n, s)
		}
		if !slices.Equal(nd.events, []Event{EvCompleted}) {
			t.Fatalf("node %d: events %v, want one completion", nd.id, nd.events)
		}
		if len(nd.faults) != 0 {
			t.Fatalf("node %d: faults %v, want none", nd.id, nd.faults)
		}
		for _, p := range nd.links {
			if h := nd.peers.Of(p, net.group); h == nil || !h.Complete || h.Bits.Count() != net.n {
				t.Fatalf("node %d doesn't know link %d complete: %+v", nd.id, p, h)
			}
		}
	}
}

// heldBy is the indices of g that h holds, none when it holds nothing of g: a test that reads it
// fails rather than panics, and the tests after it still run.
func heldBy(h Holdings, g GroupID) []uint32 {
	if e := h[g]; e != nil {
		return e.Bits.Indices()
	}
	return nil
}

// peerHeld is the same for p's holding as h records it.
func peerHeld(h PeerHoldings[int], p int, g GroupID) []uint32 {
	if e := h.Of(p, g); e != nil {
		return e.Bits.Indices()
	}
	return nil
}

func (net *memNet) logRules() {
	net.t.Logf("frames by kind: %v", net.frames)
	net.t.Logf("rules this binding applied, its own and the core's, with their uses:")
	for _, r := range []memRule{ruleSourceHolding, ruleSourceLead, ruleSourceStripe, ruleSourcePlan, ruleOriginAcked, ruleDefer, ruleTieWait, ruleResume, ruleGate, ruleAccept, ruleHolding, ruleAck, ruleForward,
		ruleForwardRel, ruleOffer, ruleOffered, ruleRetry, rulePromise, ruleLastResort, ruleAskParked, ruleHoldBack, ruleHeartbeat, ruleGossip, rulePace, rulePeerHas, ruleAsk, ruleServe, ruleFault} {
		net.t.Logf("  %3d  %s", net.used[r], r)
	}
}

// TestMemNet completes a payload group over the in-memory binding. Node 0 publishes 8 chunks.
// Nodes 1 and 2 forward, and node 3 only receives. With links 0-1, 0-2, 1-3 and 2-3, node 1 gets
// the even chunks pushed and node 2 the odd ones. Each forwards its half to node 3, which pushes
// nothing on, so nodes 1 and 2 complete by asking node 0. Every node ends COMPLETE, once, and
// knows every link complete. The frames, counted by hand from the rules:
//   - CHUNK 24: the source's 8, the 4 + 4 that nodes 1 and 2 forward to node 3, and the 4 + 4 that
//     node 0 serves;
//   - WANT 2: one from node 1 and one from node 2, each naming its 4 missing indices;
//   - HAVE 50: the source's holding to its 2 links, then one holding to each of 2 links for every
//     chunk accepted: 8 at each of nodes 1, 2 and 3.
func TestMemNet(t *testing.T) {
	net := newMemNet(t, 4, []bool{true, true, true, false}, [][2]int{{0, 1}, {0, 2}, {1, 3}, {2, 3}})
	net.run(net.payload(8))
	net.complete()
	for _, r := range []memRule{ruleAsk, ruleServe, ruleForward} {
		if net.used[r] == 0 {
			t.Fatalf("rule not exercised: %s", r)
		}
	}
	if want := map[Kind]int{KindPayloadChunk: 24, KindWant: 2, KindHave: 50}; !maps.Equal(net.frames, want) {
		t.Fatalf("frames by kind: %v, want %v", net.frames, want)
	}
	net.logRules()
}

// TestMemNetRelations runs the in-memory binding over the core's relations. Four nodes, all with
// duty FORWARD as every node on the payload is (§1.2), on links 0-1, 0-2, 1-3 and 2-3. Each end
// opens each link with its JOIN: 8 JOIN frames, none answered. Then each node's upkeep runs in
// turn, delivering after each, with the payload's relation symmetric at M = 1, F_LO 2, D_OUT 2 and
// F_HI 3. Node 0 grafts both its links, and each says yes: 4 GRAFT frames. Node 1, with one
// in-pusher, grafts node 3, which says yes; node 2 does the same: 4 more. Node 3 then has its 2, a
// count between the floor and the cap, and the next round moves nothing. Every link is then a
// relation both ways at both ends. Node 0 publishes 8 chunks as in TestMemNet: the even ones to
// node 1 and the odd ones to node 2. A forwarding node pushes to its out-pushees: node 1 the evens
// to node 3 and node 2 the odds, and node 3 the evens on to node 2 and the odds to node 1; node 0
// holds them all. Every node completes without an ask. The frames: 8 JOIN, 8 GRAFT, no PRUNE;
// CHUNK 24 (the source's 8 and 4 on each of the four links 1-3, 2-3, 3-2 and 3-1); HAVE 50, as in
// TestMemNet; no WANT.
func TestMemNetRelations(t *testing.T) {
	links := [][2]int{{0, 1}, {0, 2}, {1, 3}, {2, 3}}
	net := newMemNet(t, 4, []bool{true, true, true, true}, links)
	net.relations = true
	chunks := net.payload(8)
	net.join()
	if rounds := net.heartbeats(); rounds != 2 {
		t.Fatalf("the relations rested after %d rounds, want 2", rounds)
	}
	for _, l := range links {
		for _, d := range [][2]int{l, {l[1], l[0]}} {
			a, b := net.nodes[d[0]], d[1]
			if !a.Rel().Pushes(b, TypePayload, 0, 0) || !a.Rel().PushedBy(b, TypePayload, 0, 0) {
				t.Fatalf("node %d: link %d not a relation both ways", a.id, b)
			}
		}
	}
	if want := map[Kind]int{KindJoin: 8, KindGraft: 8}; !maps.Equal(net.frames, want) {
		t.Fatalf("frames by kind before the publish: %v, want %v", net.frames, want)
	}
	net.run(chunks)
	net.complete()
	if want := map[Kind]int{KindJoin: 8, KindGraft: 8, KindPayloadChunk: 24, KindHave: 50}; !maps.Equal(net.frames, want) {
		t.Fatalf("frames by kind: %v, want %v", net.frames, want)
	}
	if net.used[ruleForwardRel] != 16 || net.used[ruleForward] != 0 || net.used[ruleAsk] != 0 {
		t.Fatalf("forwarded %d along the relations and %d to links, asked %d; want 16, 0, 0",
			net.used[ruleForwardRel], net.used[ruleForward], net.used[ruleAsk])
	}
	net.logRules()
}

// TestMemNetFaults runs the in-memory binding's three penalise points and some of the spec's
// unpenalised cases. Two nodes, both FORWARD, share one link. The group has 8 indices and nobody
// publishes it. Node 0 holds chunk 5, put there directly. Frames are written on the streams by
// hand. From node 0 to node 1: chunk 3 with forged data (§4.2: rejected, a fault), a holding of
// index 8 (§4.3: past the count, a fault), and a holding of index 7 (valid). From node 1 to node
// 0: a holding of index 2, then a WANT of indices 2, 5 and 9. Index 2 is in the asker's own
// holding (§4.5: a fault, not served). Index 5 is served. Index 9 is past the count, so it is
// ignored without a fault. Then a JOIN for the column type, which neither runs, and a GRAFT on a
// link that hasn't joined the payload (§4.1: both ignored, no fault). Node 1 accepts chunk 5 and
// sends its holding back. The frames: CHUNK 2, HAVE 4, WANT 1, JOIN 1, GRAFT 1.
func TestMemNetFaults(t *testing.T) {
	net := newMemNet(t, 2, []bool{true, true}, [][2]int{{0, 1}})
	chunks := net.payload(8)
	g := net.group
	n0, n1 := net.nodes[0], net.nodes[1]
	n0.hold(chunks[5])
	forged := chunks[3]
	forged.Data = []byte("forged")
	net.send(0, 1, forged)
	net.send(0, 1, Have{Group: g, Bits: Bits{0, 1}}) // index 8
	net.send(0, 1, Have{Group: g, Bits: Bits{0x80}}) // index 7
	net.send(1, 0, Have{Group: g, Bits: Bits{0x04}}) // index 2
	var asks Bits
	for _, i := range []uint32{2, 5, 9} {
		asks.Set(i)
	}
	net.send(1, 0, Want{Group: g, Bits: asks})
	net.send(1, 0, n1.relEnv().OurJoin(TypeColumn))
	net.send(1, 0, Graft{ObjectType: TypePayload, Direction: DirectionOut})
	net.deliver()

	if want := []memFault{{0, FaultChunkRejected}, {0, FaultInvalidHolding}}; !slices.Equal(n1.faults, want) {
		t.Fatalf("node 1's faults %v, want %v", n1.faults, want)
	}
	if want := []memFault{{1, FaultAskedClaimed}}; !slices.Equal(n0.faults, want) {
		t.Fatalf("node 0's faults %v, want %v", n0.faults, want)
	}
	if got := heldBy(n1.Mine(), g); !slices.Equal(got, []uint32{5}) {
		t.Fatalf("node 1 holds %v, want 5 only", got)
	}
	if got := peerHeld(n1.Peers(), 0, g); !slices.Equal(got, []uint32{7}) {
		t.Fatalf("node 1's record of node 0: %v, want 7", got)
	}
	if got := peerHeld(n0.Peers(), 1, g); !slices.Equal(got, []uint32{2, 5}) {
		t.Fatalf("node 0's record of node 1: %v, want 2 and 5", got)
	}
	for _, nd := range net.nodes {
		if l := nd.Rel().Links(TypePayload); len(l) != 0 || nd.Rel().Joined(1-nd.id, TypeColumn) {
			t.Fatalf("node %d joined something: payload links %v", nd.id, l)
		}
	}
	if want := map[Kind]int{KindPayloadChunk: 2, KindHave: 4, KindWant: 1, KindJoin: 1, KindGraft: 1}; !maps.Equal(net.frames, want) {
		t.Fatalf("frames by kind: %v, want %v", net.frames, want)
	}
	if net.used[ruleFault] != 3 || net.used[ruleServe] != 1 {
		t.Fatalf("faults %d, served %d; want 3 and 1", net.used[ruleFault], net.used[ruleServe])
	}
	net.logRules()
}

// TestMemNetBudget runs the core's forward where the push budget is short. Node 0 publishes 4
// chunks to node 1, its one link. Node 1 has links to 0, 2, 3 and 4. R_NODE is 2, and node 0's
// holding names every chunk, so node 1 pushes each chunk to one of 2, 3 and 4 and offers it to the
// other two. Its choice, with the binding's tie-break (the larger index first) and its draw (the
// first place left), goes by what each is known to hold, which is what node 1 pushed it:
//   - chunk 0: none holds anything, so 4;
//   - chunk 1: 4 holds 1, so 3 or 2, and 3 by the tie-break;
//   - chunk 2: 2 holds none, so 2;
//   - chunk 3: each holds 1, so 4.
//
// Nodes 2, 3 and 4 push nothing on: node 1 holds every chunk they get. Then each asks node 1 once
// for what it misses, and node 1 serves 3 to node 2, 3 to node 3 and 2 to node 4. The frames:
//   - CHUNK 16: the source's 4, node 1's 4 pushes, and 8 served;
//   - HAVE 37: the source's holding; node 1's holding to its 4 links after each of its 4 chunks;
//     node 1's 8 offers; and the holding of nodes 2, 3 and 4 to node 1 after each of the 12 chunks
//     they accept;
//   - WANT 3.
func TestMemNetBudget(t *testing.T) {
	net := newMemNet(t, 5, []bool{true, true, true, true, true}, [][2]int{{0, 1}, {1, 2}, {1, 3}, {1, 4}})
	net.run(net.payload(4))
	net.complete()
	for p, want := range map[int][]uint32{2: {2}, 3: {1}, 4: {0, 3}} {
		var got []uint32 // node 1's pushes to p that p didn't ask for
		asked := net.nodes[p].asked[net.group]
		if e := net.nodes[1].Pushed().Of(p, net.group); e != nil {
			for _, i := range e.Bits.Indices() {
				if asked == nil || !asked.Has(i) {
					got = append(got, i)
				}
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("node 1 pushed node %d %v unasked, want %v", p, got, want)
		}
	}
	if want := map[Kind]int{KindPayloadChunk: 16, KindHave: 37, KindWant: 3}; !maps.Equal(net.frames, want) {
		t.Fatalf("frames by kind: %v, want %v", net.frames, want)
	}
	if net.used[ruleForward] != 4 || net.used[ruleOffer] != 8 || net.used[ruleOffered] != 8 || net.used[ruleAsk] != 3 || net.used[ruleServe] != 8 {
		t.Fatalf("pushes %d, offers %d sent and %d received, asks %d, served %d; want 4, 8, 8, 3, 8",
			net.used[ruleForward], net.used[ruleOffer], net.used[ruleOffered], net.used[ruleAsk], net.used[ruleServe])
	}
	net.logRules()
}

// TestMemNetAck runs the two sends of the holding on a chunk's arrival (§4.2). Three nodes, none
// forwarding, on links 0-1 and 1-2. The group has 4 indices and nobody publishes it. Node 0 writes
// chunk 1 to node 1 twice, by hand. The first copy is new to node 1, so it claims the chunk and
// sends its holding with a claim to every link and the sender, so nodes 0 and 2. The second copy is
// under an id stored, so its holding goes to the sender alone, node 0. Nodes 0 and 2 each record
// node 1 as holding index 1, and nobody faults anybody. The frames: CHUNK 2, HAVE 3.
func TestMemNetAck(t *testing.T) {
	net := newMemNet(t, 3, []bool{false, false, false}, [][2]int{{0, 1}, {1, 2}})
	chunks := net.payload(4)
	g := net.group
	net.send(0, 1, chunks[1])
	net.send(0, 1, chunks[1])
	net.deliver()

	for _, nd := range net.nodes {
		if len(nd.faults) != 0 {
			t.Fatalf("node %d: faults %v, want none", nd.id, nd.faults)
		}
	}
	for _, p := range []int{0, 2} {
		if h := net.nodes[p].Peers().Of(1, g); h == nil || !slices.Equal(h.Bits.Indices(), []uint32{1}) {
			t.Fatalf("node %d's record of node 1: %+v, want 1", p, h)
		}
	}
	if want := map[Kind]int{KindPayloadChunk: 2, KindHave: 3}; !maps.Equal(net.frames, want) {
		t.Fatalf("frames by kind: %v, want %v", net.frames, want)
	}
	if net.used[ruleHolding] != 1 || net.used[ruleAck] != 1 || net.used[rulePeerHas] != 3 {
		t.Fatalf("holdings sent on a claim %d, acknowledgements %d, holdings taken %d; want 1, 1, 3",
			net.used[ruleHolding], net.used[ruleAck], net.used[rulePeerHas])
	}
	net.logRules()
}

// TestMemNetServeLimit runs on_want's SERVE_LIMIT (§4.5, R6) at 2. Two nodes, neither forwarding,
// share one link. The group has 4 indices and nobody publishes it. Node 0 holds every chunk, put
// there directly. Node 1 writes two WANTs by hand: indices 0, 1 and 2, then index 3. Node 0
// answers 0 and 1 and refuses 2, and then 3, with no fault: node 1 is at the limit. Node 1 accepts
// both chunks and sends its holding to node 0 after each. The frames: WANT 2, CHUNK 2, HAVE 2.
func TestMemNetServeLimit(t *testing.T) {
	net := newMemNet(t, 2, []bool{false, false}, [][2]int{{0, 1}})
	net.limit = 2
	chunks := net.payload(4)
	g := net.group
	n0, n1 := net.nodes[0], net.nodes[1]
	for _, c := range chunks {
		n0.hold(c)
	}
	var first Bits
	for _, i := range []uint32{0, 1, 2} {
		first.Set(i)
	}
	var second Bits
	second.Set(3)
	net.send(1, 0, Want{Group: g, Bits: first})
	net.send(1, 0, Want{Group: g, Bits: second})
	net.deliver()

	for _, nd := range net.nodes {
		if len(nd.faults) != 0 {
			t.Fatalf("node %d: faults %v, want none", nd.id, nd.faults)
		}
	}
	if got := heldBy(n1.Mine(), g); !slices.Equal(got, []uint32{0, 1}) {
		t.Fatalf("node 1 holds %v, want 0 and 1", got)
	}
	if got := n0.Served().Of(g, 1); got != 2 {
		t.Fatalf("node 0 served node 1 %d, want 2", got)
	}
	if want := map[Kind]int{KindWant: 2, KindPayloadChunk: 2, KindHave: 2}; !maps.Equal(net.frames, want) {
		t.Fatalf("frames by kind: %v, want %v", net.frames, want)
	}
	if net.used[ruleServe] != 2 {
		t.Fatalf("served %d, want 2", net.used[ruleServe])
	}
	net.logRules()
}

// TestMemNetOffer runs on_offer with the net's askOnOffer (§4.3, seacast-lite.md §6.1). Three
// nodes, none forwarding, on links 0-1 and 1-2. The group has 4 indices and nobody publishes it.
// Node 0 holds chunks 0 and 1, node 1 chunk 0 and node 2 chunk 1, put there directly. Node 0 writes
// node 1 an offer of 0 and 1, and node 2 one of 1, by hand. Node 1 takes node 0's first: it holds
// 0, so it asks node 0 for 1 alone, and node 0 serves it. Node 2's offer of 1 comes before the
// chunk, while that ask is in flight, so MayAsk lets no second ask go to node 2. Node 1 accepts the
// chunk and sends its holding to nodes 0 and 2. The frames: HAVE 4 (2 offers, 2 holdings), WANT 1,
// CHUNK 1. Node 1 asked for 1 only, holds 0 and 1, and nobody faults anybody.
func TestMemNetOffer(t *testing.T) {
	net := newMemNet(t, 3, []bool{false, false, false}, [][2]int{{0, 1}, {1, 2}})
	net.askOnOffer = true
	chunks := net.payload(4)
	g := net.group
	n0, n1, n2 := net.nodes[0], net.nodes[1], net.nodes[2]
	n0.hold(chunks[0])
	n0.hold(chunks[1])
	n1.hold(chunks[0])
	n2.hold(chunks[1])
	var both, one Bits
	both.Set(0)
	both.Set(1)
	one.Set(1)
	net.send(0, 1, Have{Group: g, Bits: both, Offer: true})
	net.send(2, 1, Have{Group: g, Bits: one, Offer: true})
	net.deliver()

	for _, nd := range net.nodes {
		if len(nd.faults) != 0 {
			t.Fatalf("node %d: faults %v, want none", nd.id, nd.faults)
		}
	}
	var asked []uint32
	if b := n1.asked[g]; b != nil {
		asked = b.Indices()
	}
	if !slices.Equal(asked, []uint32{1}) {
		t.Fatalf("node 1 asked %v, want 1", asked)
	}
	if got := heldBy(n1.Mine(), g); !slices.Equal(got, []uint32{0, 1}) {
		t.Fatalf("node 1 holds %v, want 0 and 1", got)
	}
	if want := map[Kind]int{KindHave: 4, KindWant: 1, KindPayloadChunk: 1}; !maps.Equal(net.frames, want) {
		t.Fatalf("frames by kind: %v, want %v", net.frames, want)
	}
	if net.used[ruleOffered] != 2 || net.used[ruleServe] != 1 || net.used[ruleAsk] != 0 {
		t.Fatalf("offers taken %d, served %d, asked on a quiet network %d; want 2, 1, 0",
			net.used[ruleOffered], net.used[ruleServe], net.used[ruleAsk])
	}
	net.logRules()
}

// TestMemNetSeen runs the seen cache that the core's OnChunk reads (§4.2). Two nodes, neither
// forwarding, share one link. The group has 8 indices and nobody publishes it. Node 0 writes node 1
// chunk 3 with forged data, then chunk 2, and then both again, by hand. The forged copy fails
// level 1, a fault, and its id is seen. Its second copy is under that id, seen with nothing stored
// under it, so it goes no further, with no second fault. Chunk 2 is stored and claimed, and node
// 1's holding goes to node 0; its second copy is under an id stored, so it is acknowledged to node
// 0. Node 1 holds 2 alone and has one fault against node 0, and node 0 none. The frames: CHUNK 4,
// HAVE 2. The rules used: 4 chunks through OnChunk, 1 holding on a claim, 1 acknowledgement, 2
// holdings taken and 1 fault.
func TestMemNetSeen(t *testing.T) {
	net := newMemNet(t, 2, []bool{false, false}, [][2]int{{0, 1}})
	chunks := net.payload(8)
	g := net.group
	n0, n1 := net.nodes[0], net.nodes[1]
	forged := chunks[3]
	forged.Data = []byte("forged")
	for range 2 {
		net.send(0, 1, forged)
		net.send(0, 1, chunks[2])
	}
	net.deliver()

	if want := []memFault{{0, FaultChunkRejected}}; !slices.Equal(n1.faults, want) {
		t.Fatalf("node 1's faults %v, want %v", n1.faults, want)
	}
	if len(n0.faults) != 0 {
		t.Fatalf("node 0's faults %v, want none", n0.faults)
	}
	if got := heldBy(n1.Mine(), g); !slices.Equal(got, []uint32{2}) {
		t.Fatalf("node 1 holds %v, want 2 only", got)
	}
	if want := map[Kind]int{KindPayloadChunk: 4, KindHave: 2}; !maps.Equal(net.frames, want) {
		t.Fatalf("frames by kind: %v, want %v", net.frames, want)
	}
	if net.used[ruleAccept] != 4 || net.used[ruleHolding] != 1 || net.used[ruleAck] != 1 || net.used[rulePeerHas] != 2 ||
		net.used[ruleFault] != 1 {
		t.Fatalf("chunks %d, holdings on a claim %d, acknowledgements %d, holdings taken %d, faults %d; want 4, 1, 1, 2, 1",
			net.used[ruleAccept], net.used[ruleHolding], net.used[ruleAck], net.used[rulePeerHas], net.used[ruleFault])
	}
	net.logRules()
}

// TestMemNetSource runs the source's paced holding ([P4], §4.7, at SOURCE_OFFERS = ACK) through
// the core's Origin, with the net's paced source. Node 0 publishes 4 chunks to nodes 1 and 2, its
// two links, which forward nothing and share no link. The stripe pushes 0 and 2 to node 1, and 1
// and 3 to node 2. Before its first chunk each hears the lead, a holding naming that chunk alone
// and not complete: 0 for node 1, 1 for node 2. Each chunk is acknowledged at the first holding
// that names it, from the node it was pushed to; it then joins node 0's holding, which goes to
// both links, and is offered to the other. The fourth acknowledgement's holding names all 4 and is
// complete. Then node 1 asks node 0 for 1 and 3, and node 2 for 0 and 2; node 0 serves them, and
// every node completes and knows every link complete. The frames:
//   - CHUNK 8: the 4 pushed and the 4 served;
//   - WANT 2;
//   - HAVE 22: the 2 leads, node 0's holding to its 2 links at each of 4 acknowledgements, the 4
//     offers, and the holding of nodes 1 and 2 to node 0 after each of the 8 chunks they accept.
//
// The rules used: 2 leads, no whole holding at the publish, 4 acknowledgements, 4 offers taken, 18
// holdings taken (5 at each of nodes 1 and 2, 8 at node 0), 2 asks and 4 chunks served.
func TestMemNetSource(t *testing.T) {
	net := newMemNet(t, 3, []bool{false, false, false}, [][2]int{{0, 1}, {0, 2}})
	net.paced = true
	net.nodes[0].publish(net.payload(4))
	for _, l := range []struct {
		to int
		i  uint32
	}{{1, 0}, {2, 1}} {
		if h, ok := net.peek(0, l.to).(Have); !ok || h.Offer || h.Complete || !slices.Equal(h.Bits.Indices(), []uint32{l.i}) {
			t.Fatalf("node 0's first frame to node %d: %+v, want the lead naming %d alone", l.to, net.peek(0, l.to), l.i)
		}
	}
	net.settle()
	net.complete()
	if want := map[Kind]int{KindPayloadChunk: 8, KindWant: 2, KindHave: 22}; !maps.Equal(net.frames, want) {
		t.Fatalf("frames by kind: %v, want %v", net.frames, want)
	}
	u := net.used
	if u[ruleSourceLead] != 2 || u[ruleSourceHolding] != 0 || u[ruleOriginAcked] != 4 || u[ruleOffered] != 4 ||
		u[rulePeerHas] != 18 || u[ruleAsk] != 2 || u[ruleServe] != 4 {
		t.Fatalf("leads %d, whole holdings %d, acknowledgements %d, offers taken %d, holdings taken %d, asks %d, "+
			"served %d; want 2, 0, 4, 4, 18, 2, 4", u[ruleSourceLead], u[ruleSourceHolding], u[ruleOriginAcked],
			u[ruleOffered], u[rulePeerHas], u[ruleAsk], u[ruleServe])
	}
	net.logRules()
}

// TestMemNetRetry runs the retry (seacast-lite.md §6.1) through the core's RetryOffer, with the
// net's retry and its asks on an offer. Node 0 links to nodes 1 and 2, and none forwards. Node 2
// holds the group's one chunk; node 1 holds nothing. Both offer it to node 0, node 1 first: node 0
// asks node 1, and node 2's offer finds the ask in flight. Node 1 answers nothing, and its promise
// stays open. One window and RETRY_SLACK later the retry passes over node 1, outstanding, and asks
// node 2, which serves; node 0 completes and sends its holding to both. Node 1 then asks node 0 on
// the quiet network and is served. The retry armed by the second ask finds the chunk held, and
// both promises, falling due PROMISE after their asks, closed when the chunk arrived: nobody is
// parked. The frames:
//   - HAVE 5: the 2 offers, node 0's holding to nodes 1 and 2, and node 1's to node 0;
//   - WANT 3: node 0's to node 1 and to node 2, and node 1's to node 0;
//   - CHUNK 2.
//
// The rules used: 2 offers taken, 2 retries, 2 promises falling due, no last resort, 1 ask on the
// quiet network, 2 chunks served and 3 holdings taken. The clock ends at the second ask's promise:
// one window, one RETRY_SLACK and PROMISE.
func TestMemNetRetry(t *testing.T) {
	net := newMemNet(t, 3, []bool{false, false, false}, [][2]int{{0, 1}, {0, 2}})
	net.askOnOffer, net.retry = true, true
	chunks := net.payload(1)
	net.nodes[2].hold(chunks[0])
	var b Bits
	b.Set(0)
	net.send(1, 0, Have{Group: net.group, Bits: b, Offer: true})
	net.send(2, 0, Have{Group: net.group, Bits: b, Offer: true})
	net.settle()
	n0 := net.nodes[0]
	if s := n0.Machine().Lookup(net.group); s == nil || s.State != Complete || !n0.Mine().Held(net.group, 0) {
		t.Fatalf("node 0: state %v, holding %v; want complete, holding 0", s, heldBy(n0.Mine(), net.group))
	}
	if !net.nodes[1].Mine().Held(net.group, 0) {
		t.Fatalf("node 1 holds %v, want 0", heldBy(net.nodes[1].Mine(), net.group))
	}
	if a, b, c := net.nodes[2].Served().Of(net.group, 0), net.nodes[1].Served().Of(net.group, 0), n0.Served().Of(net.group, 1); a != 1 || b != 0 || c != 1 {
		t.Fatalf("node 2 served node 0 %d times, node 1 served it %d, node 0 served node 1 %d; want 1, 0, 1", a, b, c)
	}
	if n0.Promises().Promised(1, net.group, 0) || n0.Promises().Promised(2, net.group, 0) || !n0.Offers().Empty() {
		t.Fatalf("node 0 kept a promise or its offers %v after the chunk arrived", n0.Offers())
	}
	if n0.Promises().Parked(1, net.group, net.now) || n0.Promises().Parked(2, net.group, net.now) {
		t.Fatalf("node 0 parked node 1 or node 2")
	}
	if want := memNow.Add(memWindow + memRetrySlack + memPromise); !net.now.Equal(want) || net.armed() != 0 {
		t.Fatalf("the clock at %v with %d timers left, want %v and none", net.now, net.armed(), want)
	}
	for _, nd := range net.nodes {
		if len(nd.faults) != 0 {
			t.Fatalf("node %d: faults %v, want none", nd.id, nd.faults)
		}
	}
	if want := map[Kind]int{KindPayloadChunk: 2, KindWant: 3, KindHave: 5}; !maps.Equal(net.frames, want) {
		t.Fatalf("frames by kind: %v, want %v", net.frames, want)
	}
	u := net.used
	if u[ruleOffered] != 2 || u[ruleRetry] != 2 || u[rulePromise] != 2 || u[ruleLastResort] != 0 || u[ruleAsk] != 1 ||
		u[ruleServe] != 2 || u[rulePeerHas] != 3 {
		t.Fatalf("offers taken %d, retries %d, promises due %d, last resorts %d, asks on the quiet network %d, served %d, "+
			"holdings taken %d; want 2, 2, 2, 0, 1, 2, 3", u[ruleOffered], u[ruleRetry], u[rulePromise], u[ruleLastResort],
			u[ruleAsk], u[ruleServe], u[rulePeerHas])
	}
	net.logRules()
}

// TestMemNetPark runs the promises and the park (seacast-lite.md §6.1) through the core's
// Promises, with the net's retry and its asks on an offer. Node 0 links to nodes 1 and 2, and none
// forwards. The group has 2 chunks. Node 2 holds both; node 1 holds neither. Node 1 offers both to
// node 0, and node 2 then offers chunk 1 alone. Node 0 asks node 1 for both in one WANT, opening
// two promises, and node 2's offer finds chunk 1's ask in flight. Node 1 answers nothing.
//   - One window and RETRY_SLACK later, chunk 0's retry finds its one announcer, node 1,
//     outstanding and looks again later. Chunk 1's passes over node 1 and asks node 2, which
//     serves. Node 0 sends its holding to both, and node 1 asks node 0 for chunk 1 on the quiet
//     network and is served.
//   - PROMISE after the first ask, node 1's promise of chunk 0 is still open: node 0 parks node 1
//     for the group. Its promise of chunk 1 closed when the chunk arrived.
//   - Chunk 0's retry then finds node 1 parked and turns to the last resort, which does nothing
//     here. Chunk 1's finds the chunk held. The promise of chunk 1 to node 2 closed too.
//
// Node 0 ends holding chunk 1 alone, with node 1 parked and node 2 not, no promise open, and the
// clock at the last promise: one window, one RETRY_SLACK and PROMISE. The frames:
//   - HAVE 5: the 2 offers, node 0's holding to nodes 1 and 2, and node 1's to node 0;
//   - WANT 3: node 0's to node 1 and to node 2, and node 1's to node 0;
//   - CHUNK 2.
//
// The rules used: 2 offers taken, 4 retries, 3 promises falling due, 1 last resort, 1 ask on the
// quiet network, 2 chunks served and 3 holdings taken.
func TestMemNetPark(t *testing.T) {
	net := newMemNet(t, 3, []bool{false, false, false}, [][2]int{{0, 1}, {0, 2}})
	net.askOnOffer, net.retry = true, true
	chunks := net.payload(2)
	net.nodes[2].hold(chunks[0])
	net.nodes[2].hold(chunks[1])
	var both, one Bits
	both.Set(0)
	both.Set(1)
	one.Set(1)
	net.send(1, 0, Have{Group: net.group, Bits: both, Offer: true})
	net.send(2, 0, Have{Group: net.group, Bits: one, Offer: true})
	net.settle()
	n0, g := net.nodes[0], net.group
	if got := heldBy(n0.Mine(), g); !slices.Equal(got, []uint32{1}) {
		t.Fatalf("node 0 holds %v, want 1 alone", got)
	}
	if !n0.Promises().Parked(1, g, net.now) || n0.Promises().Parked(2, g, net.now) {
		t.Fatalf("node 1 parked %v, node 2 parked %v; want node 1 alone", n0.Promises().Parked(1, g, net.now),
			n0.Promises().Parked(2, g, net.now))
	}
	for _, c := range []struct {
		p int
		i uint32
	}{{1, 0}, {1, 1}, {2, 1}} {
		if n0.Promises().Promised(c.p, g, c.i) {
			t.Fatalf("node 0's promise of chunk %d to node %d still open", c.i, c.p)
		}
	}
	if _, asked := n0.Asks().Tried(g, 0, 2); asked {
		t.Fatalf("node 0 asked node 2 for chunk 0, which node 2 never offered")
	}
	if want := memNow.Add(memWindow + memRetrySlack + memPromise); !net.now.Equal(want) || net.armed() != 0 {
		t.Fatalf("the clock at %v with %d timers left, want %v and none", net.now, net.armed(), want)
	}
	for _, nd := range net.nodes {
		if len(nd.faults) != 0 {
			t.Fatalf("node %d: faults %v, want none", nd.id, nd.faults)
		}
	}
	if want := map[Kind]int{KindPayloadChunk: 2, KindWant: 3, KindHave: 5}; !maps.Equal(net.frames, want) {
		t.Fatalf("frames by kind: %v, want %v", net.frames, want)
	}
	u := net.used
	if u[ruleOffered] != 2 || u[ruleRetry] != 4 || u[rulePromise] != 3 || u[ruleLastResort] != 1 || u[ruleAsk] != 1 ||
		u[ruleServe] != 2 || u[rulePeerHas] != 3 {
		t.Fatalf("offers taken %d, retries %d, promises due %d, last resorts %d, asks on the quiet network %d, served %d, "+
			"holdings taken %d; want 2, 4, 3, 1, 1, 2, 3", u[ruleOffered], u[ruleRetry], u[rulePromise], u[ruleLastResort],
			u[ruleAsk], u[ruleServe], u[rulePeerHas])
	}
	net.logRules()
}

// TestMemNetLastResort runs the last resort (seacast-lite.md §6.1's last_resort and ask_parked)
// through the core's LastResorts, with the net's retry, its asks on an offer and its lastResort.
// The net and the offers are TestMemNetPark's, and so is everything up to PROMISE after the first
// ask, when node 0 parks node 1. Node 1 then gets chunk 0 by other means, at 500 ms, and tells
// nobody.
//   - Chunk 0's retry, one window and RETRY_SLACK after it looked again, finds its one announcer,
//     node 1, parked, and turns to the last resort: none of the chunk's parked announcers has been
//     asked this way, so it arms its timer, PROMISE away.
//   - The timer finds node 1 parked, not asked this way and with no ask outstanding (its promise
//     fell due), and asks it. The queue takes the ask, so node 1 is counted. Node 1 serves chunk 0,
//     whose arrival closes the promise and drops the count, and node 0 completes and sends its
//     holding to both.
//   - The retry the ask armed finds the chunk held; the promise falls due closed.
//
// Node 0 ends complete, holding both chunks, with node 1 still parked, node 2 not, no promise open,
// nothing counted and no timer armed. Nodes 2 and 1 each served it once, and it served node 1 once.
// The clock ends at the last promise: two windows, two RETRY_SLACKs and two PROMISEs. The frames:
//   - HAVE 7: TestMemNetPark's 5, and node 0's holding to nodes 1 and 2 again;
//   - WANT 4: TestMemNetPark's 3, and the last resort's to node 1;
//   - CHUNK 3: TestMemNetPark's 2, and node 1's chunk 0.
//
// The rules used: 2 offers taken, 5 retries, 4 promises falling due, 1 last resort, 1 last resort's
// ask, 1 ask on the quiet network, 3 chunks served and 5 holdings taken.
func TestMemNetLastResort(t *testing.T) {
	net := newMemNet(t, 3, []bool{false, false, false}, [][2]int{{0, 1}, {0, 2}})
	net.askOnOffer, net.retry, net.lastResort = true, true, true
	chunks := net.payload(2)
	net.nodes[2].hold(chunks[0])
	net.nodes[2].hold(chunks[1])
	net.after(500*time.Millisecond, func() { net.nodes[1].hold(chunks[0]) })
	var both, one Bits
	both.Set(0)
	both.Set(1)
	one.Set(1)
	net.send(1, 0, Have{Group: net.group, Bits: both, Offer: true})
	net.send(2, 0, Have{Group: net.group, Bits: one, Offer: true})
	net.settle()
	n0, g := net.nodes[0], net.group
	if s, got := n0.Machine().Lookup(g), heldBy(n0.Mine(), g); s == nil || s.State != Complete || !slices.Equal(got, []uint32{0, 1}) {
		t.Fatalf("node 0: state %v, holding %v; want complete, holding both", s, got)
	}
	if a, b, c := net.nodes[2].Served().Of(g, 0), net.nodes[1].Served().Of(g, 0), n0.Served().Of(g, 1); a != 1 || b != 1 || c != 1 {
		t.Fatalf("node 2 served node 0 %d times, node 1 served it %d, node 0 served node 1 %d; want 1, 1, 1", a, b, c)
	}
	if !n0.Promises().Parked(1, g, net.now) || n0.Promises().Parked(2, g, net.now) {
		t.Fatalf("node 1 parked %v, node 2 parked %v; want node 1 alone", n0.Promises().Parked(1, g, net.now),
			n0.Promises().Parked(2, g, net.now))
	}
	for _, c := range []struct {
		p int
		i uint32
	}{{1, 0}, {1, 1}, {2, 1}} {
		if n0.Promises().Promised(c.p, g, c.i) {
			t.Fatalf("node 0's promise of chunk %d to node %d still open", c.i, c.p)
		}
	}
	if n0.LastResorts().Asked(g, 0, 1) || len(n0.LastResorts().asked) != 0 || len(n0.LastResorts().armed) != 0 {
		t.Fatalf("the last resort's count %v and timers %v left, want none", n0.LastResorts().asked, n0.LastResorts().armed)
	}
	if want := memNow.Add(2*(memWindow+memRetrySlack) + 2*memPromise); !net.now.Equal(want) || net.armed() != 0 {
		t.Fatalf("the clock at %v with %d timers left, want %v and none", net.now, net.armed(), want)
	}
	for _, nd := range net.nodes {
		if len(nd.faults) != 0 {
			t.Fatalf("node %d: faults %v, want none", nd.id, nd.faults)
		}
	}
	if want := map[Kind]int{KindPayloadChunk: 3, KindWant: 4, KindHave: 7}; !maps.Equal(net.frames, want) {
		t.Fatalf("frames by kind: %v, want %v", net.frames, want)
	}
	u := net.used
	if u[ruleOffered] != 2 || u[ruleRetry] != 5 || u[rulePromise] != 4 || u[ruleLastResort] != 1 || u[ruleAskParked] != 1 ||
		u[ruleAsk] != 1 || u[ruleServe] != 3 || u[rulePeerHas] != 5 {
		t.Fatalf("offers taken %d, retries %d, promises due %d, last resorts %d, its asks %d, asks on the quiet network %d, "+
			"served %d, holdings taken %d; want 2, 5, 4, 1, 1, 1, 3, 5", u[ruleOffered], u[ruleRetry], u[rulePromise],
			u[ruleLastResort], u[ruleAskParked], u[ruleAsk], u[ruleServe], u[rulePeerHas])
	}
	net.logRules()
}

// TestMemNetHeldBack runs §8.2's IHAVE limits and the retry of what they hold back (seacast-lite.md
// §4.4's over_ihave_limits and held_back, and §6.4's on_heartbeat) through the core's IHaveLimits
// and HeldBack, with the net's asks on an offer and its limits at one IHAVE-bearing frame and three
// asks per peer and heartbeat. The net is two linked nodes, neither forwarding. Node 1 holds all
// five chunks of the group and offers them to node 0 in one frame.
//   - Node 0 counts the frame, the one allowed, and draws the candidates in order. It asks node 1
//     for chunks 0, 1 and 2, which reaches the three asks allowed, and holds chunks 3 and 4 back.
//     The first held back arms its next heartbeat, 700 ms from the start, and the second finds it
//     armed. Node 1 serves the three, and node 0 sends it its holding after each.
//   - At 1 ms, a timer of the test's own finds node 0 holding chunks 0 to 2, chunks 3 and 4 held
//     back and no other, the heartbeat armed, and one frame and three asks counted of node 1.
//   - At the heartbeat the limits start again, and the retry of chunk 3, then of chunk 4, finds
//     its one announcer, node 1, neither parked nor asked for it, and asks it, in a WANT of its
//     own. Node 1 serves them, and node 0 completes.
//
// Node 0 ends complete, holding all five chunks, with nothing held back, nothing counted, no
// heartbeat armed, and the clock at the heartbeat. Node 1 served it five chunks. The frames:
//   - HAVE 6: the offer, and node 0's holding after each chunk;
//   - WANT 3: chunks 0 to 2 in one, and chunks 3 and 4 in one each;
//   - CHUNK 5.
//
// The rules used: 1 offer taken, 2 asks held back, 1 heartbeat, 2 retries, no ask on the quiet
// network (node 0 never learns node 1's holding), 5 chunks served and 5 holdings taken.
func TestMemNetHeldBack(t *testing.T) {
	net := newMemNet(t, 2, []bool{false, false}, [][2]int{{0, 1}})
	net.askOnOffer, net.limits, net.maxIHaveMessages, net.maxIHaveLength = true, true, 1, 3
	chunks := net.payload(5)
	for _, c := range chunks {
		net.nodes[1].hold(c)
	}
	n0, g := net.nodes[0], net.group
	net.after(time.Millisecond, func() {
		if got := heldBy(n0.Mine(), g); !slices.Equal(got, []uint32{0, 1, 2}) {
			t.Fatalf("node 0 at 1 ms: holding %v, want chunks 0 to 2", got)
		}
		var back []uint32
		for i := range uint32(5) {
			if n0.HeldBack().Holds(g, i) {
				back = append(back, i)
			}
		}
		if !slices.Equal(back, []uint32{3, 4}) || !n0.beat {
			t.Fatalf("node 0 at 1 ms: chunks %v held back, heartbeat armed %v; want chunks 3 and 4, armed", back, n0.beat)
		}
		if f, a := n0.IHave().frames[1], n0.IHave().asked[1]; f != 1 || a != 3 {
			t.Fatalf("node 0 at 1 ms: %d frames and %d asks counted of node 1, want 1 and 3", f, a)
		}
	})
	var all Bits
	for i := range uint32(5) {
		all.Set(i)
	}
	net.send(1, 0, Have{Group: g, Bits: all, Offer: true})
	net.settle()
	s, got := n0.Machine().Lookup(g), heldBy(n0.Mine(), g)
	if s == nil || s.State != Complete || !slices.Equal(got, []uint32{0, 1, 2, 3, 4}) {
		t.Fatalf("node 0: state %v, holding %v; want complete, holding all five", s, got)
	}
	if got := net.nodes[1].Served().Of(g, 0); got != 5 {
		t.Fatalf("node 1 served node 0 %d chunks, want 5", got)
	}
	if len(n0.HeldBack().order) != 0 || len(n0.HeldBack().in) != 0 || n0.beat {
		t.Fatalf("node 0: %d chunks held back (%d in the set), heartbeat armed %v; want none, not armed",
			len(n0.HeldBack().order), len(n0.HeldBack().in), n0.beat)
	}
	if len(n0.IHave().frames) != 0 || len(n0.IHave().asked) != 0 {
		t.Fatalf("node 0: frames %v and asks %v counted after the heartbeat, want none", n0.IHave().frames, n0.IHave().asked)
	}
	if want := memNow.Add(memHeartbeat); !net.now.Equal(want) || net.armed() != 0 {
		t.Fatalf("the clock at %v with %d timers left, want %v and none", net.now, net.armed(), want)
	}
	for _, nd := range net.nodes {
		if len(nd.faults) != 0 {
			t.Fatalf("node %d: faults %v, want none", nd.id, nd.faults)
		}
	}
	if want := map[Kind]int{KindPayloadChunk: 5, KindWant: 3, KindHave: 6}; !maps.Equal(net.frames, want) {
		t.Fatalf("frames by kind: %v, want %v", net.frames, want)
	}
	u := net.used
	if u[ruleOffered] != 1 || u[ruleHoldBack] != 2 || u[ruleHeartbeat] != 1 || u[ruleRetry] != 2 || u[ruleAsk] != 0 ||
		u[ruleServe] != 5 || u[rulePeerHas] != 5 {
		t.Fatalf("offers taken %d, asks held back %d, heartbeats %d, retries %d, asks on the quiet network %d, served %d, "+
			"holdings taken %d; want 1, 2, 1, 2, 0, 5, 5", u[ruleOffered], u[ruleHoldBack], u[ruleHeartbeat], u[ruleRetry],
			u[ruleAsk], u[ruleServe], u[rulePeerHas])
	}
	net.logRules()
}

// TestMemNetGossip runs the heartbeat's gossip (seacast-lite.md §6.4's on_heartbeat and
// send_gossip) through the core's HeartbeatGossip, with the net's asks on an offer and its gossip at
// D_LAZY 2 and GOSSIP_FACTOR 0.25. Node 0 is linked to nodes 1, 2 and 3; nobody forwards, so node
// 0's links are all outside its relations. Node 0 holds both chunks of the group, with nothing
// pushed and no holding sent, and its history has them, as a source's does. Its heartbeat is armed
// for 700 ms. Of 3 eligible links, each heartbeat draws min(3, max(2, floor(0.75))) = 2, in turn.
//   - At 700 ms node 0 offers both chunks to nodes 1 and 2, drawn first. Each asks for both in one
//     WANT, node 0 serves them, and each sends node 0 its holding after each chunk.
//   - At 701 ms, a timer of the test's own finds nodes 1 and 2 holding both chunks, node 3 none.
//   - At 1.4 s node 0 draws nodes 3 and 1. Node 3 is offered both and gets them as nodes 1 and 2
//     did. Node 1 holds both and was served them, so its offer is empty and not sent.
//   - At 2.1 s node 0 draws nodes 2 and 3, both holding everything: nothing is sent. The history
//     then lets the chunks go, as they were put 3 heartbeats ago, and no heartbeat is armed again.
//
// Nodes 1, 2 and 3 end complete, each served twice by node 0. Node 0's history is empty, no
// heartbeat is armed, and the clock is at the third heartbeat. The frames:
//   - HAVE 9: 3 offers, and each of nodes 1, 2 and 3's holding after each chunk;
//   - WANT 3: one from each of nodes 1, 2 and 3;
//   - CHUNK 6.
//
// The rules used: 3 heartbeats, 3 offers sent by the gossip and taken, no ask on the quiet network
// (no node learns node 0's holding), 6 chunks served and 6 holdings taken.
func TestMemNetGossip(t *testing.T) {
	net := newMemNet(t, 4, []bool{false, false, false, false}, [][2]int{{0, 1}, {0, 2}, {0, 3}})
	net.askOnOffer, net.gossip, net.dLazy, net.gossipFactor = true, true, 2, 0.25
	chunks := net.payload(2)
	n0, g := net.nodes[0], net.group
	for _, c := range chunks {
		n0.hold(c)
		n0.remember(c)
	}
	net.after(701*time.Millisecond, func() {
		for p, want := range [][]uint32{1: {0, 1}, 2: {0, 1}, 3: nil} {
			if p == 0 {
				continue
			}
			if got := heldBy(net.nodes[p].Mine(), g); !slices.Equal(got, want) {
				t.Fatalf("node %d at 701 ms: holding %v, want %v", p, got, want)
			}
		}
	})
	net.settle()
	for p := 1; p <= 3; p++ {
		nd := net.nodes[p]
		s, got := nd.Machine().Lookup(g), heldBy(nd.Mine(), g)
		if s == nil || s.State != Complete || !slices.Equal(got, []uint32{0, 1}) {
			t.Fatalf("node %d: state %v, holding %v; want complete, holding both", p, s, got)
		}
		if got := n0.Served().Of(g, p); got != 2 {
			t.Fatalf("node 0 served node %d %d chunks, want 2", p, got)
		}
	}
	if !n0.History().Empty() || n0.beat {
		t.Fatalf("node 0: history empty %v, heartbeat armed %v; want empty, not armed", n0.History().Empty(), n0.beat)
	}
	if want := memNow.Add(3 * memHeartbeat); !net.now.Equal(want) || net.armed() != 0 {
		t.Fatalf("the clock at %v with %d timers left, want %v and none", net.now, net.armed(), want)
	}
	for _, nd := range net.nodes {
		if len(nd.faults) != 0 {
			t.Fatalf("node %d: faults %v, want none", nd.id, nd.faults)
		}
	}
	if want := map[Kind]int{KindPayloadChunk: 6, KindWant: 3, KindHave: 9}; !maps.Equal(net.frames, want) {
		t.Fatalf("frames by kind: %v, want %v", net.frames, want)
	}
	u := net.used
	if u[ruleHeartbeat] != 3 || u[ruleGossip] != 3 || u[ruleOffered] != 3 || u[ruleAsk] != 0 || u[ruleServe] != 6 ||
		u[rulePeerHas] != 6 {
		t.Fatalf("heartbeats %d, offers sent by the gossip %d, offers taken %d, asks on the quiet network %d, served %d, "+
			"holdings taken %d; want 3, 3, 3, 0, 6, 6", u[ruleHeartbeat], u[ruleGossip], u[ruleOffered], u[ruleAsk],
			u[ruleServe], u[rulePeerHas])
	}
	net.logRules()
}

// TestMemNetPacedGossip runs the heartbeat's gossip paced ([c15], seacast-lite.md §6.4's pace_queue
// and on_pace_tick) through the core's PaceHeartbeat and OnPaceTick: TestMemNetGossip's net and
// holdings, with the net's paced gossip. Each heartbeat draws 2 of node 0's 3 links in turn, as
// there, and queues a job for each. A tick every HEARTBEAT / 16 = 43.75 ms, armed from the first job
// queued while any waits, offers the first job's chunks, less what the link holds or was pushed by
// then, one link a tick.
//   - At 700 ms node 0 queues nodes 1 and 2. At 743.75 ms it offers node 1 both chunks. Node 1 asks
//     for both in one WANT, node 0 serves them, and node 1 sends node 0 its holding after each.
//   - At 744 ms, a timer of the test's own finds node 1 holding both chunks, nodes 2 and 3 none.
//   - At 787.5 ms node 2 is offered both and gets them as node 1 did. No job waits, so no tick is
//     armed.
//   - At 1.4 s node 0 queues nodes 3 and 1. At 1443.75 ms node 3 is offered both and gets them. At
//     1487.5 ms node 1's job has nothing left to offer, so nothing is sent, and the tick is spent.
//   - At 2.1 s node 0 queues nodes 2 and 3, and its history lets the chunks go, so no heartbeat is
//     armed again. The ticks at 2143.75 and 2187.5 ms find nothing left to offer either.
//
// Nodes 1, 2 and 3 end complete, each served twice by node 0. Node 0's history and queue are empty,
// no heartbeat or tick is armed, and the clock is at the sixth tick, 2187.5 ms. The frames are
// TestMemNetGossip's: HAVE 9, WANT 3 and CHUNK 6. The rules used: 3 heartbeats, 6 ticks, 3 offers
// sent by the gossip and 3 taken, no ask on the quiet network, 6 chunks served and 6 holdings taken.
func TestMemNetPacedGossip(t *testing.T) {
	net := newMemNet(t, 4, []bool{false, false, false, false}, [][2]int{{0, 1}, {0, 2}, {0, 3}})
	net.askOnOffer, net.gossip, net.pacedGossip, net.dLazy, net.gossipFactor = true, true, true, 2, 0.25
	chunks := net.payload(2)
	n0, g := net.nodes[0], net.group
	for _, c := range chunks {
		n0.hold(c)
		n0.remember(c)
	}
	net.after(744*time.Millisecond, func() {
		for p, want := range [][]uint32{1: {0, 1}, 2: nil, 3: nil} {
			if p == 0 {
				continue
			}
			if got := heldBy(net.nodes[p].Mine(), g); !slices.Equal(got, want) {
				t.Fatalf("node %d at 744 ms: holding %v, want %v", p, got, want)
			}
		}
	})
	net.settle()
	for p := 1; p <= 3; p++ {
		nd := net.nodes[p]
		s, got := nd.Machine().Lookup(g), heldBy(nd.Mine(), g)
		if s == nil || s.State != Complete || !slices.Equal(got, []uint32{0, 1}) {
			t.Fatalf("node %d: state %v, holding %v; want complete, holding both", p, s, got)
		}
		if got := n0.Served().Of(g, p); got != 2 {
			t.Fatalf("node 0 served node %d %d chunks, want 2", p, got)
		}
	}
	if !n0.History().Empty() || n0.beat || n0.Pace().Len() != 0 || n0.ticking {
		t.Fatalf("node 0: history empty %v, heartbeat armed %v, %d jobs, tick armed %v; want empty, not armed, none, "+
			"not armed", n0.History().Empty(), n0.beat, n0.Pace().Len(), n0.ticking)
	}
	if want := memNow.Add(3*memHeartbeat + 2*memPaceTick); !net.now.Equal(want) || net.armed() != 0 {
		t.Fatalf("the clock at %v with %d timers left, want %v and none", net.now, net.armed(), want)
	}
	for _, nd := range net.nodes {
		if len(nd.faults) != 0 {
			t.Fatalf("node %d: faults %v, want none", nd.id, nd.faults)
		}
	}
	if want := map[Kind]int{KindPayloadChunk: 6, KindWant: 3, KindHave: 9}; !maps.Equal(net.frames, want) {
		t.Fatalf("frames by kind: %v, want %v", net.frames, want)
	}
	u := net.used
	if u[ruleHeartbeat] != 3 || u[rulePace] != 6 || u[ruleGossip] != 3 || u[ruleOffered] != 3 || u[ruleAsk] != 0 ||
		u[ruleServe] != 6 || u[rulePeerHas] != 6 {
		t.Fatalf("heartbeats %d, ticks %d, offers sent by the gossip %d, offers taken %d, asks on the quiet network %d, "+
			"served %d, holdings taken %d; want 3, 6, 3, 3, 0, 6, 6", u[ruleHeartbeat], u[rulePace], u[ruleGossip],
			u[ruleOffered], u[ruleAsk], u[ruleServe], u[rulePeerHas])
	}
	net.logRules()
}

// TestMemNetSourcePlan runs the source's pushes through the core's SourcePlan (seacast.md §4.7's
// publish, over seacast-lite.md §5.3), with the net's sourceR at R = 2. Node 0 publishes 4 chunks
// and is linked to nodes 1, 2 and 3; nobody forwards. Node 0 sends its whole holding to each link,
// and plans the chunks in index order, fewest known first, ties to the larger index, each choice
// counting the pushes chosen before it:
//   - chunk 0 to nodes 3 and 2, all three knowing none;
//   - chunk 1 to nodes 1 and 3, node 1 knowing none and nodes 2 and 3 one each;
//   - chunk 2 to nodes 2 and 1, knowing one each, and node 3 two;
//   - chunk 3 to nodes 3 and 2, all three knowing two.
//
// The first copy of every chunk leaves before any second, so after the holding node 1's stream
// carries chunks 1 and 2, node 2's chunks 2, 0 and 3, and node 3's chunks 0, 3 and 1. Each node
// then asks node 0, on the quiet network, for what it lacks in one WANT: node 1 for chunks 0 and 3,
// node 2 for chunk 1 and node 3 for chunk 2. Every node ends complete and knows its links complete.
// The frames:
//   - CHUNK 12: the 8 pushes and the 4 answers;
//   - WANT 3;
//   - HAVE 15: node 0's holding to its 3 links, and each of nodes 1, 2 and 3's holding after each of
//     its 4 chunks.
//
// The rules used: 8 pushes by the plan and none by the stripe, 3 asks on the quiet network, 4
// chunks served (2 to node 1, 1 each to nodes 2 and 3) and 15 holdings taken.
func TestMemNetSourcePlan(t *testing.T) {
	net := newMemNet(t, 4, []bool{false, false, false, false}, [][2]int{{0, 1}, {0, 2}, {0, 3}})
	net.sourceR = 2
	net.nodes[0].publish(net.payload(4))
	for p, want := range [][]uint32{1: {1, 2}, 2: {2, 0, 3}, 3: {0, 3, 1}} {
		if p == 0 {
			continue
		}
		if got := streamChunks(net, 0, p); !slices.Equal(got, want) {
			t.Fatalf("node 0 to node %d: chunks %v, want %v", p, got, want)
		}
	}
	net.settle()
	net.complete()
	n0, g := net.nodes[0], net.group
	for p, want := range []int{1: 2, 2: 1, 3: 1} {
		if p == 0 {
			continue
		}
		if got := n0.Served().Of(g, p); got != want {
			t.Fatalf("node 0 served node %d %d chunks, want %d", p, got, want)
		}
	}
	if want := map[Kind]int{KindPayloadChunk: 12, KindWant: 3, KindHave: 15}; !maps.Equal(net.frames, want) {
		t.Fatalf("frames by kind: %v, want %v", net.frames, want)
	}
	u := net.used
	if u[ruleSourcePlan] != 8 || u[ruleSourceStripe] != 0 || u[ruleAsk] != 3 || u[ruleServe] != 4 ||
		u[rulePeerHas] != 15 {
		t.Fatalf("pushes by the plan %d, by the stripe %d, asks on the quiet network %d, served %d, holdings taken "+
			"%d; want 8, 0, 3, 4, 15", u[ruleSourcePlan], u[ruleSourceStripe], u[ruleAsk], u[ruleServe],
			u[rulePeerHas])
	}
	net.logRules()
}

// TestMemNetTies runs the ties of copies that wait for their gate through the core's Ties
// (seacast.md §4.2), with the net's gate. Node 0 publishes 4 chunks to node 1, its one link, whose
// gate opens 500 ms later; nobody forwards. Node 1 takes node 0's holding, then defers each chunk:
// node 0 is tied for it and the copy is not kept, so after the first delivery node 1 holds nothing,
// is tied to node 0 for chunks 0 to 3, and has asked nothing. Its gate closed, it asks nothing on
// the quiet network either. At 500 ms the gate opens: the release makes each chunk node 0's offer
// again, and the ledger's retry asks node 0 for each, one WANT apiece. Node 0 answers them, and both
// nodes end complete, with no tie left and no timer, the clock at 500 ms. The frames:
//   - CHUNK 8: the 4 pushes deferred and the 4 answers;
//   - WANT 4;
//   - HAVE 5: node 0's holding, and node 1's after each chunk it accepts.
//
// The rules used: 4 pushes by the stripe, 8 chunks through OnChunk, 4 deferred, 1 gate opened,
// 4 holdings sent with a claim and none as an acknowledgement, 5 holdings taken, 4 chunks served
// and no ask on the quiet network.
func TestMemNetTies(t *testing.T) {
	net := newMemNet(t, 2, []bool{false, false}, [][2]int{{0, 1}})
	chunks := net.payload(4)
	net.closeGate(500*time.Millisecond, 1)
	net.nodes[0].publish(chunks)
	net.deliver()
	n1, g := net.nodes[1], net.group
	for i := range uint32(4) {
		if !n1.Ties().Tied(0, g, i) {
			t.Fatalf("after the first delivery: node 1 not tied to node 0 for chunk %d", i)
		}
	}
	if got := heldBy(n1.Mine(), g); len(got) != 0 || net.frames[KindWant] != 0 {
		t.Fatalf("after the first delivery: node 1 holds %v and %d WANTs went, want nothing", got, net.frames[KindWant])
	}
	net.settle()
	net.complete()
	if len(n1.Ties().tied) != 0 || net.armed() != 0 || !net.now.Equal(memNow.Add(500*time.Millisecond)) {
		t.Fatalf("ties left %v, timers left %d, the clock %v after memNow; want none, none, 500ms", n1.Ties().tied,
			net.armed(), net.now.Sub(memNow))
	}
	if got := net.nodes[0].Served().Of(g, 1); got != 4 {
		t.Fatalf("node 0 served node 1 %d chunks, want 4", got)
	}
	if want := map[Kind]int{KindPayloadChunk: 8, KindWant: 4, KindHave: 5}; !maps.Equal(net.frames, want) {
		t.Fatalf("frames by kind: %v, want %v", net.frames, want)
	}
	u := net.used
	if u[ruleSourceStripe] != 4 || u[ruleAccept] != 8 || u[ruleDefer] != 4 || u[ruleGate] != 1 || u[ruleHolding] != 4 ||
		u[ruleAck] != 0 || u[rulePeerHas] != 5 || u[ruleServe] != 4 || u[ruleAsk] != 0 {
		t.Fatalf("stripe %d, accept %d, deferred %d, gates %d, holdings with a claim %d, acks %d, holdings taken %d, "+
			"served %d, asks on the quiet network %d; want 4, 8, 4, 1, 4, 0, 5, 4, 0", u[ruleSourceStripe],
			u[ruleAccept], u[ruleDefer], u[ruleGate], u[ruleHolding], u[ruleAck], u[rulePeerHas], u[ruleServe], u[ruleAsk])
	}
	net.logRules()
}

// TestMemNetDeferred runs the deferred store through the core's Pending (seacast.md §4.2), with the
// net's gate and 3 reservations per peer. Node 0 publishes 4 chunks to node 1, its one link, whose
// gate opens 500 ms later; nobody forwards. Node 1 defers each chunk: node 0 is tied for each, and
// chunks 0 to 2 are kept, chunk 3 refused. Then node 0 sends chunks 0 and 3 again: chunk 0's copy
// waits, so the second ties node 0 and goes no further; chunk 3's was refused, so the second is
// deferred afresh, and refused again. At 500 ms the gate opens: chunks 0 to 2 resume level 1 and
// are accepted, so the release makes only chunk 3 node 0's offer again, and the ledger's retry
// asks node 0 for it in one WANT. Node 0 answers, and both nodes end complete, with nothing kept,
// no tie left and no timer, the clock at 500 ms. The frames:
//   - CHUNK 7: the 4 pushes, the 2 copies sent again and the answer;
//   - WANT 1;
//   - HAVE 5: node 0's holding, and node 1's after each chunk it accepts.
//
// The rules used: 4 pushes by the stripe, 7 chunks through OnChunk, 5 deferred, 1 tie by a copy of
// one that waits, 3 copies resumed, 1 gate opened, 4 holdings sent with a claim and none as an
// acknowledgement, 5 holdings taken, 1 chunk served and no ask on the quiet network.
func TestMemNetDeferred(t *testing.T) {
	net := newMemNet(t, 2, []bool{false, false}, [][2]int{{0, 1}})
	net.pendingPerPeer = 3
	chunks := net.payload(4)
	net.closeGate(500*time.Millisecond, 1)
	net.nodes[0].publish(chunks)
	net.deliver()
	n1, g := net.nodes[1], net.group
	kept := func(when string, want ...bool) {
		t.Helper()
		for i, w := range want {
			if got := n1.Pending().Has(net.chunkID(chunks[i])); got != w {
				t.Fatalf("%s: chunk %d kept %v, want %v", when, i, got, w)
			}
		}
		if n := n1.Pending().Len(); n != 3 || n1.Pending().Of(0) != 3 {
			t.Fatalf("%s: %d kept, %d of node 0; want 3, 3", when, n, n1.Pending().Of(0))
		}
	}
	kept("after the first delivery", true, true, true, false)
	for i := range uint32(4) {
		if !n1.Ties().Tied(0, g, i) {
			t.Fatalf("after the first delivery: node 1 not tied to node 0 for chunk %d", i)
		}
	}
	if got := heldBy(n1.Mine(), g); len(got) != 0 || net.frames[KindWant] != 0 {
		t.Fatalf("after the first delivery: node 1 holds %v and %d WANTs went, want nothing", got, net.frames[KindWant])
	}
	net.send(0, 1, chunks[0])
	net.send(0, 1, chunks[3])
	net.deliver()
	kept("after the copies sent again", true, true, true, false)
	if u := net.used; u[ruleTieWait] != 1 || u[ruleDefer] != 5 {
		t.Fatalf("after the copies sent again: ties by a copy of one that waits %d, deferred %d; want 1, 5",
			u[ruleTieWait], u[ruleDefer])
	}
	net.settle()
	net.complete()
	if n1.Pending().Len() != 0 || len(n1.Ties().tied) != 0 || net.armed() != 0 ||
		!net.now.Equal(memNow.Add(500*time.Millisecond)) {
		t.Fatalf("kept %d, ties left %v, timers left %d, the clock %v after memNow; want none, none, none, 500ms",
			n1.Pending().Len(), n1.Ties().tied, net.armed(), net.now.Sub(memNow))
	}
	if got := net.nodes[0].Served().Of(g, 1); got != 1 {
		t.Fatalf("node 0 served node 1 %d chunks, want 1", got)
	}
	if want := map[Kind]int{KindPayloadChunk: 7, KindWant: 1, KindHave: 5}; !maps.Equal(net.frames, want) {
		t.Fatalf("frames by kind: %v, want %v", net.frames, want)
	}
	u := net.used
	if u[ruleSourceStripe] != 4 || u[ruleAccept] != 7 || u[ruleDefer] != 5 || u[ruleTieWait] != 1 ||
		u[ruleResume] != 3 || u[ruleGate] != 1 || u[ruleHolding] != 4 || u[ruleAck] != 0 || u[rulePeerHas] != 5 ||
		u[ruleServe] != 1 || u[ruleAsk] != 0 {
		t.Fatalf("stripe %d, accept %d, deferred %d, ties by a copy of one that waits %d, resumed %d, gates %d, "+
			"holdings with a claim %d, acks %d, holdings taken %d, served %d, asks on the quiet network %d; want 4, "+
			"7, 5, 1, 3, 1, 4, 0, 5, 1, 0", u[ruleSourceStripe], u[ruleAccept], u[ruleDefer], u[ruleTieWait],
			u[ruleResume], u[ruleGate], u[ruleHolding], u[ruleAck], u[rulePeerHas], u[ruleServe], u[ruleAsk])
	}
	net.logRules()
}

// TestMemNetClose runs a connection's close (seacast-lite.md §8.1) through the core's PeerGone,
// with the net's retry and its asks on an offer. The net and the offers are TestMemNetRetry's:
// node 0 asks node 1, and node 2's offer finds the ask in flight. Node 1 answers nothing. Node 0's
// link to node 1 then closes, and node 1's offer, its place in the chunk's ordered list, its try,
// its promise and its IHAVE counts go with it. Node 2's offer and counts stay, and so does the time
// the chunk was asked. One window and RETRY_SLACK after the ask, the retry finds node 2 the one
// announcer left and asks it. Node 2 serves, and node 0 completes and sends its holding to node 2,
// its one link. Node 1's promise, falling due PROMISE after its ask, closed with the link, and
// node 2's closed when the chunk arrived: nobody is parked. The retry armed by the second ask finds
// the chunk held. Node 1 ends holding nothing, and the clock at the second ask's promise: one
// window, one RETRY_SLACK and PROMISE. The frames:
//   - HAVE 3: the 2 offers and node 0's holding to node 2;
//   - WANT 2: node 0's to node 1, before the close, and to node 2;
//   - CHUNK 1.
//
// The rules used: 2 offers taken, 2 retries, 2 promises falling due, no last resort, no ask on the
// quiet network, 1 chunk served and 1 holding taken.
func TestMemNetClose(t *testing.T) {
	net := newMemNet(t, 3, []bool{false, false, false}, [][2]int{{0, 1}, {0, 2}})
	net.askOnOffer, net.retry = true, true
	chunks := net.payload(1)
	net.nodes[2].hold(chunks[0])
	var b Bits
	b.Set(0)
	net.send(1, 0, Have{Group: net.group, Bits: b, Offer: true})
	net.send(2, 0, Have{Group: net.group, Bits: b, Offer: true})
	net.deliver()
	n0, g := net.nodes[0], net.group
	_, tried := n0.Asks().Tried(g, 0, 1)
	if !n0.Offers().Offered(1, g, 0) || !n0.Offers().Offered(2, g, 0) || !slices.Equal(n0.Offers().List(g, 0), []int{1, 2}) ||
		!tried || !n0.Promises().Promised(1, g, 0) {
		t.Fatalf("before the close: node 0's offers %v, node 1 tried %v and promised %v; want both offers, listed 1 then 2, "+
			"node 1 tried and promised", n0.Offers(), tried, n0.Promises().Promised(1, g, 0))
	}
	if n0.IHave().frames[1] != 1 || n0.IHave().asked[1] != 1 || n0.IHave().frames[2] != 1 {
		t.Fatalf("before the close: node 0's IHAVE frames %v and asks %v; want frames 1 from each, and 1 ask of node 1",
			n0.IHave().frames, n0.IHave().asked)
	}
	net.closeLink(0, 1)
	if !slices.Equal(n0.links, []int{2}) || len(net.nodes[1].links) != 0 {
		t.Fatalf("after the close: node 0's links %v, node 1's %v; want 2 alone, and none", n0.links, net.nodes[1].links)
	}
	_, tried = n0.Asks().Tried(g, 0, 1)
	if n0.Offers().Offered(1, g, 0) || !n0.Offers().Offered(2, g, 0) || !slices.Equal(n0.Offers().List(g, 0), []int{2}) ||
		tried || n0.Promises().Promised(1, g, 0) {
		t.Fatalf("after the close: node 0's offers %v, node 1 tried %v and promised %v; want node 2's offer alone, "+
			"listed, and node 1 neither tried nor promised", n0.Offers(), tried, n0.Promises().Promised(1, g, 0))
	}
	if at, ok := n0.Asks().at[chunkKey{g, 0}]; !ok || !at.Equal(memNow) {
		t.Fatalf("after the close: node 0 asked chunk 0 at %v (%v), want %v kept", at, ok, memNow)
	}
	if n0.IHave().frames[1] != 0 || n0.IHave().asked[1] != 0 || n0.IHave().frames[2] != 1 {
		t.Fatalf("after the close: node 0's IHAVE frames %v and asks %v; want node 1's gone and node 2's frame kept",
			n0.IHave().frames, n0.IHave().asked)
	}
	net.settle()
	if s := n0.Machine().Lookup(g); s == nil || s.State != Complete || !n0.Mine().Held(g, 0) {
		t.Fatalf("node 0: state %v, holding %v; want complete, holding 0", s, heldBy(n0.Mine(), g))
	}
	if got := heldBy(net.nodes[1].Mine(), g); len(got) != 0 {
		t.Fatalf("node 1 holds %v, want nothing", got)
	}
	if a, b := net.nodes[2].Served().Of(g, 0), net.nodes[1].Served().Of(g, 0); a != 1 || b != 0 {
		t.Fatalf("node 2 served node 0 %d times, node 1 served it %d; want 1, 0", a, b)
	}
	if n0.Promises().Promised(1, g, 0) || n0.Promises().Promised(2, g, 0) || !n0.Offers().Empty() {
		t.Fatalf("node 0 kept a promise or its offers %v after the chunk arrived", n0.Offers())
	}
	if n0.Promises().Parked(1, g, net.now) || n0.Promises().Parked(2, g, net.now) {
		t.Fatalf("node 0 parked node 1 or node 2")
	}
	if want := memNow.Add(memWindow + memRetrySlack + memPromise); !net.now.Equal(want) || net.armed() != 0 {
		t.Fatalf("the clock at %v with %d timers left, want %v and none", net.now, net.armed(), want)
	}
	for _, nd := range net.nodes {
		if len(nd.faults) != 0 {
			t.Fatalf("node %d: faults %v, want none", nd.id, nd.faults)
		}
	}
	if want := map[Kind]int{KindPayloadChunk: 1, KindWant: 2, KindHave: 3}; !maps.Equal(net.frames, want) {
		t.Fatalf("frames by kind: %v, want %v", net.frames, want)
	}
	u := net.used
	if u[ruleOffered] != 2 || u[ruleRetry] != 2 || u[rulePromise] != 2 || u[ruleLastResort] != 0 || u[ruleAsk] != 0 ||
		u[ruleServe] != 1 || u[rulePeerHas] != 1 {
		t.Fatalf("offers taken %d, retries %d, promises due %d, last resorts %d, asks on the quiet network %d, served %d, "+
			"holdings taken %d; want 2, 2, 2, 0, 0, 1, 1", u[ruleOffered], u[ruleRetry], u[rulePromise], u[ruleLastResort],
			u[ruleAsk], u[ruleServe], u[rulePeerHas])
	}
	net.logRules()
}

// streamChunks is the indices of the chunks on the stream from a to b, in order, read without
// taking them off it.
func streamChunks(net *memNet, a, b int) []uint32 {
	r := bufio.NewReader(bytes.NewReader(net.streams[[2]int{a, b}].Bytes()))
	var out []uint32
	for {
		k, body, err := ReadFrame(r)
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			net.t.Fatalf("stream %d to %d: %v", a, b, err)
		}
		m, err := DecodeBody(k, body)
		if err != nil {
			net.t.Fatalf("stream %d to %d, kind %#x: %v", a, b, k, err)
		}
		if c, ok := m.(Chunk); ok {
			out = append(out, c.Index)
		}
	}
}

// TestMemTimerMarks checks the marks on sequences made up for it: a node's two timers at one instant
// are marked only with a frame delivered between them, counted across another node's timer.
func TestMemTimerMarks(t *testing.T) {
	ms := time.Millisecond
	for _, c := range []struct {
		name  string
		fired []memFired
		want  []string
	}{
		{"nothing between", []memFired{{5 * ms, 0, "retry", 3}, {5 * ms, 0, "retry", 0}}, nil},
		{"a frame between", []memFired{{5 * ms, 0, "retry", 0}, {5 * ms, 0, "promise", 2}},
			[]string{"mark +5ms node=0 retry then promise, 2 frames between"}},
		{"across another node", []memFired{{5 * ms, 0, "retry", 0}, {5 * ms, 1, "retry", 1}, {5 * ms, 0, "retry", 0}},
			[]string{"mark +5ms node=0 retry then retry, 1 frames between"}},
		{"different instants", []memFired{{5 * ms, 0, "retry", 0}, {6 * ms, 0, "retry", 4}}, nil},
		{"a test's input", []memFired{{5 * ms, -1, "input", 0}, {5 * ms, -1, "input", 2}}, nil},
	} {
		if got := (&memNet{fired: c.fired}).marks(); !slices.Equal(got, c.want) {
			t.Errorf("%s: marks %q, want %q", c.name, got, c.want)
		}
	}
}
