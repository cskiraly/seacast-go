package seacast

import (
	"cmp"
	"math"
	"slices"
	"time"

	"github.com/cskiraly/seacast-go/wire"
)

// A frame in stages (seacast.md §4's on_frame, as a binding drives it): Begin opens one frame
// from a peer; OfferLimits, RecordOffer and SelectOffers take its offers under the IHAVE limits;
// Asks serves its asks; End sends the one reply, with what the host adds to it. Frame is the same
// stages for one whole frame of the protocol's messages.

// Topic is a binding's name for where a message travels, as a gossipsub topic. The core gives it
// no meaning: it passes it between the host's authorities.
type Topic string

// Offer is one offer in a frame, as the binding read it: a protocol offer, Bitmap (a Have, the
// offer's group and indices), or a stock offer of the message WireID, which the host keeps for
// itself. A protocol offer of one chunk by its id has both. Topic is where it came.
type Offer struct {
	Topic  Topic
	WireID string
	Bitmap *Have
}

// OfferCandidate is one candidate of a frame's offers: chunk Cell of a protocol offer, by its id
// when WireID is set, or with Stock the stock message WireID. Topic is where its offer came.
type OfferCandidate struct {
	WireID string
	Topic  Topic
	Stock  bool
	Cell   Projection
}

// OfferBudget is what §4.3's limits leave the frame's peer this heartbeat: whether it is over them,
// and how many more asks it may be sent.
type OfferBudget struct {
	Over      bool
	Remaining int
}

// HostParts is what the host adds to a frame's reply (End): its own answers, as stock messages,
// and its own controls, as the PRUNE that refuses a GRAFT on its mesh. Each is a binding's
// constituent, which the core passes on untouched as an item's Wire: the host's answers first,
// then the node's answers and asks, then the host's controls.
type HostParts struct {
	Answers, Controls []any
}

func (h HostParts) empty() bool { return len(h.Answers) == 0 && len(h.Controls) == 0 }

// MessageCache is the host's cache of the messages it sent lately (gossipsub's mcache). GetForPeer
// is the copy of chunk id, if the cache has it, and the times it was given end's peer, this one
// counted. The node answers from it before its store.
type MessageCache interface {
	GetForPeer(end End, id string) (Chunk, int, bool)
}

// WireTopics is the topic a chunk travels on, as it arrived or was stored: the topic an answer
// goes out on.
type WireTopics interface {
	WireTopic(c Chunk) Topic
}

// ServePolicy is the host's word on an answer to end on topic, the wire topic of the copy the node
// would send (the peer filter).
type ServePolicy interface {
	AllowServe(end End, topic Topic) bool
}

// RequestPolicy is the host's word on asking end for candidate c, once the node's own rules let it.
type RequestPolicy interface {
	AllowPull(end End, c OfferCandidate) bool
}

// UnwantedIDs is the host's record of the ids end's peer said it doesn't want: on gossipsub's
// wires, the IDONTWANT entries that are not holdings (seacast-bindings.md §4), kept with the
// host's own admission and lifetime. An ask of a chunk whose id is one goes unanswered, unless the
// answer is a probe's (seacast.md §4.5's unwanted[p]).
type UnwantedIDs interface {
	Unwanted(end End, id string) bool
}

// IncomingFrame is one frame from a peer, in its stages: Join, Chunks, OfferLimits, then RecordOffer
// and SelectOffers for its offers, then Asks, then Relations and Holdings, then End. The stages run on the node's goroutine, and
// End closes the frame: the node keeps one frame and opens it again at the next Begin. A frame
// from an end with no peer takes its stages and does nothing.
type IncomingFrame[P cmp.Ordered] struct {
	n    *Node[P]
	end  End
	p    P
	live bool
	open bool
	// framed says whether the frame was counted against the offer-bearing frames.
	framed bool
	// asks and answers are the reply's, in abuf and cbuf while they fit; keys are what the staged
	// path's answers answered, one for each answer, in kbuf while they fit; taken is the indices
	// asked that Frame's answers answered, in tbuf while they fit.
	asks    []AskItem
	answers []Chunk
	keys    []answerKey
	taken   []chunkKey
	// askID is the id of the ask serve tests, while it tests it: Held's.
	askID string
	abuf  [8]AskItem
	cbuf  [8]Chunk
	kbuf  [8]answerKey
	tbuf  [8]chunkKey
}

// answerKey is what one answer of the staged path answered: an id asked, or an index asked by index.
type answerKey struct {
	id   string
	cell chunkKey
}

// Begin opens a frame from the peer at end. The frame before it must have ended.
func (n *Node[P]) Begin(now time.Time, end End) *IncomingFrame[P] {
	fr := &n.fr
	if fr.open {
		panic("seacast: Begin before the last frame's End")
	}
	n.now = now
	p, ok := n.endPeer[end]
	fr.n, fr.end, fr.p, fr.live, fr.open, fr.framed = n, end, p, ok, true, false
	fr.asks, fr.answers, fr.keys, fr.taken = fr.abuf[:0], fr.cbuf[:0], fr.kbuf[:0], fr.tbuf[:0]
	return fr
}

func (fr *IncomingFrame[P]) check() {
	if !fr.open {
		panic("seacast: a frame's stage after its End")
	}
}

// RelationChange is a GRAFT or a PRUNE in a frame (Message), with the relation it names. Committed
// says that the host's mesh already took it: on a host mesh the host accepts a GRAFT in silence, and
// keeps the relation.
type RelationChange struct {
	Key       RelationKey
	Message   Message
	Committed bool
}

// Join is the frame's JOINs (§4.1's on_join), on a link whose relations the node keeps.
func (fr *IncomingFrame[P]) Join(js []Join) {
	fr.check()
	if !fr.live {
		return
	}
	for _, j := range js {
		fr.join(j)
	}
}

func (fr *IncomingFrame[P]) join(j Join) { fr.n.rel.OnJoin(fr.n.relEnv(), fr.p, j) }

// Chunks is the frame's chunks through the node's own pipeline (on_chunk), for a host that runs
// none of its own.
func (fr *IncomingFrame[P]) Chunks(cs []Chunk) {
	fr.check()
	if !fr.live {
		return
	}
	for _, c := range cs {
		fr.chunk(c)
	}
}

func (fr *IncomingFrame[P]) chunk(c Chunk) {
	n := fr.n
	n.count(nrAccept)
	n.register(c.Group)
	if !n.isExpired(c.Group) {
		n.refreshHolding(c.Group) // a copy of g seen (HoldTTL)
	}
	n.traceArrival(fr.p, c)
	onChunk(nodeChunkEnv[P]{n}, &n.asks, fr.p, c, n.host.ChunkID(c))
	n.oneAskArrived(fr.p, c.Group, c.Index)
}

// Relations is the frame's GRAFTs and PRUNEs (§4's on_frame): every GRAFT, then every PRUNE, in the
// order given. One the host's mesh committed changes nothing the node records; a GRAFT of it runs
// join_push with JoinPush (RelationOpened). Otherwise each acts on a joined link (§4.1's joined,
// which counts our JOIN only once the writer queued it).
func (fr *IncomingFrame[P]) Relations(changes []RelationChange) {
	fr.check()
	if !fr.live {
		return
	}
	for _, rc := range changes {
		if _, ok := rc.Message.(Graft); ok {
			fr.relation(rc)
		}
	}
	for _, rc := range changes {
		if _, ok := rc.Message.(Prune); ok {
			fr.relation(rc)
		}
	}
}

func (fr *IncomingFrame[P]) relation(rc RelationChange) {
	n, p := fr.n, fr.p
	if rc.Committed {
		if gr, ok := rc.Message.(Graft); ok {
			n.meshJoinPush(p, gr.ObjectType, gr.Family)
		}
		return
	}
	switch m := rc.Message.(type) {
	case Graft:
		if n.joined(p, m.ObjectType) {
			n.rel.OnGraft(n.relEnv(), p, m)
		}
	case Prune:
		if n.joined(p, m.ObjectType) {
			n.rel.OnPrune(n.relEnv(), p, m)
		}
	}
}

// Holdings is the frame's holdings (on_holding): each one accepted, valid, admitted and of a live
// group, is the writer's to know too.
func (fr *IncomingFrame[P]) Holdings(hs []Have) {
	fr.check()
	if !fr.live {
		return
	}
	for _, h := range hs {
		fr.holding(h)
	}
}

func (fr *IncomingFrame[P]) holding(h Have) {
	n := fr.n
	n.count(nrPeerHas)
	n.released = false
	n.peers.OnHolding(nodeHoldEnv[P]{n}, fr.p, h)
	if n.released {
		n.w.notePeerHas(fr.end, h.Group, h.Bits)
	}
	if n.cfg.CancelClaimed {
		if e := n.peers.Of(fr.p, h.Group); e != nil && (e.ClaimAll || e.Complete) {
			n.w.notePeerClaims(fr.end, h.Group, n.indexCount(h.Group))
		}
	}
}

// OfferLimits is the frame's budget under §4.3's limits. With countFrame the frame counts once
// against the peer's offer-bearing frames: on the first call that sets it, whatever its offers
// turn out to hold.
func (fr *IncomingFrame[P]) OfferLimits(countFrame bool) OfferBudget {
	fr.check()
	n := fr.n
	if !fr.live {
		return OfferBudget{Over: true}
	}
	if countFrame && !fr.framed {
		n.ihave.Frame(fr.p)
		fr.framed = true
	}
	if !n.cfg.IHaveLimits {
		return OfferBudget{Remaining: math.MaxInt}
	}
	frames, asked := n.ihave.Counts(fr.p)
	return OfferBudget{Over: overIHaveLimits(frames, asked, n.cfg.MaxIHaveMessages, n.cfg.MaxIHaveLength),
		Remaining: max(0, n.cfg.MaxIHaveLength-asked)}
}

// RecordOffer records o, a protocol offer of the frame (on_offer up to its draw: offerCandidates)
// and returns its candidates in index order. A stock offer has none. The binding draws their order
// and hands them to SelectOffers.
func (fr *IncomingFrame[P]) RecordOffer(o Offer) []OfferCandidate {
	fr.check()
	if !fr.live || o.Bitmap == nil {
		return nil
	}
	h := *o.Bitmap
	idx := fr.recordOffer(h)
	if len(idx) == 0 {
		return nil
	}
	out := make([]OfferCandidate, len(idx))
	for k, i := range idx {
		out[k] = OfferCandidate{WireID: o.WireID, Topic: o.Topic, Cell: Projection{Group: h.Group, Index: i}}
	}
	return out
}

// recordOffer is RecordOffer for h: counted as offered; without AskOnOffer only checked
// (validHave), and on a type the link hasn't joined ignored.
func (fr *IncomingFrame[P]) recordOffer(h Have) []uint32 {
	n := fr.n
	n.count(nrOffered)
	n.register(h.Group)
	if !n.cfg.AskOnOffer {
		if !validHave(h, n.indexCount(h.Group)) {
			n.fault(fr.p, FaultInvalidOffer)
		}
		return nil
	}
	if !n.joined(fr.p, h.Group.Type()) {
		return nil
	}
	return offerCandidates(nodeOfferEnv[P]{n}, fr.p, h)
}

// SelectOffers makes the frame's asks of its candidates: the stock messages the host chose to ask,
// each charged against the IHAVE limits first, then the chunk candidates in the order drawn (with
// Config.RarestAsks, a group's candidates in its places of that order, those the fewest peers
// offered first, ties in the order drawn; drawnChunks is not changed). Over a limit a chunk is held
// back; otherwise the host's request policy and MayAsk decide its ask, which is charged. It returns
// the asks made, which the reply carries (End); the slice is the frame's, valid until End.
func (fr *IncomingFrame[P]) SelectOffers(selectedStock, drawnChunks []OfferCandidate) []AskItem {
	fr.check()
	if !fr.live {
		return nil
	}
	n, from := fr.n, len(fr.asks)
	for _, s := range selectedStock {
		n.ihave.Ask(fr.p)
		fr.asks = append(fr.asks, AskItem{Item: n.item(), Ask: WireAsk{WireID: s.WireID, Stock: true},
			Purpose: AskOnOffer})
	}
	if n.cfg.RarestAsks {
		drawnChunks = slices.Clone(drawnChunks)
		rarestWithin(drawnChunks, func(c OfferCandidate) chunkKey { return chunkKey{c.Cell.Group, c.Cell.Index} },
			n.offers.Count)
	}
	for _, c := range drawnChunks {
		fr.selectChunk(c)
	}
	return fr.asks[from:len(fr.asks):len(fr.asks)]
}

// selectChunk is on_offer's choice for candidate c, drawn: held back over an IHAVE limit, else
// asked if the host's request policy and MayAsk let it, by its id when it has one.
func (fr *IncomingFrame[P]) selectChunk(c OfferCandidate) {
	n, p := fr.n, fr.p
	env := nodeOfferEnv[P]{n}
	g, i := c.Cell.Group, c.Cell.Index
	if env.OverLimits(p) {
		env.HoldBack(p, g, i)
		return
	}
	if n.pullPolicy != nil && !n.pullPolicy.AllowPull(fr.end, c) {
		return
	}
	if !n.askCapAllows(g, i) || !n.oneAskAllows(p, g, i) {
		return
	}
	if n.asks.MayAsk(g, i, p, n.now, n.cfg.Window) {
		a := indexAsk(n.item(), g, i)
		if c.WireID != "" {
			a.Ask.WireID, a.Ask.ByIndex = c.WireID, false
		}
		fr.asks = append(fr.asks, a)
		env.Asked(p)
		n.traceAsk(p, g, i, AskWhyOffer)
		n.noteAsk(p, g, i)
	}
}

// Asks serves the frame's asks, one occurrence each, in order (on_want for each index asked). A
// stock ask is the host's, which serves it and hands its answer to End. Each occurrence is served
// and counted; the reply keeps one answer per id its copy was found under, as Prysm's answer map
// does: an id asked twice, or asked by its index and by itself, is answered once, and so are two
// ids of one cell the node holds, which fetch resolves to the held chunk's id; two ids of a cell it
// doesn't hold are answered both. A copy from the store stands for its id by its id cell (idCell). A probe's
// cap and exemption go with the answer the reply keeps, which can be the copy of an earlier ask: a
// cell's twin, fetched through the cell's other group, has the same id.
func (fr *IncomingFrame[P]) Asks(asks []WireAsk) {
	fr.check()
	if !fr.live {
		return
	}
	for _, a := range asks {
		if a.Stock {
			continue
		}
		c, id, probed, ok := fr.serve(a.Cell.Group, a.Cell.Index, a.WireID, a.Flags.Probe, false, false)
		if !ok {
			continue
		}
		k := answerKey{id: id}
		if id == "" {
			g, i, _ := wire.IDCell(c.Group, c.Index)
			k = answerKey{cell: chunkKey{g, i}}
		}
		j := slices.Index(fr.keys, k)
		if j < 0 {
			j = len(fr.answers)
			fr.keys = append(fr.keys, k)
			fr.answers = append(fr.answers, c)
		}
		if probed {
			fr.n.serveProbe(fr.p, a.Cell.Group, fr.answers[j]) // (R5) on the answer kept
		}
	}
}

// answerOfID is the frame's answer of a copy of c's id, if it has one: one whose id cell is c's
// (idCell), c's own cell or its twin's in the other orientation.
func (fr *IncomingFrame[P]) answerOfID(c Chunk) (Chunk, bool) {
	g, i, _ := wire.IDCell(c.Group, c.Index)
	for _, a := range fr.answers {
		if ag, ai, _ := wire.IDCell(a.Group, a.Index); ag == g && ai == i {
			return a, true
		}
	}
	return Chunk{}, false
}

// serve is one ask of index i of g by the frame's peer, by id when id is set, marked a probe when
// probe is: on_want's tests (wantGroup, wantIndex), then the copy to send (fetch), the host's
// unwanted ids (but for a probe's answer), the count against the retransmission limit whether the
// cache or the store has it, the host's serve policy on its wire topic and that limit. It says whether the chunk is answered, and then counts it served; the
// id is the one the cache found the copy under, empty for a copy from the store. With once (the
// spec profile), a copy the frame answered already is not answered again and not counted
// (seacast.md §4.5: an id once a frame). The copy's id cell stands for its id: the store holds one
// chunk a cell, and a chunk's id is its id cell's and its content's (ChunkID), so a row's copy of a
// cell and its column's twin are one id, which the frame need not hash. probed says that the answer
// is a probe's (R5): with once, serve takes the probe's cap and exemption on it; without, the caller
// does, on the answer it keeps. An index the node lacks is kept for later (missing): p's probe of
// our claim while we decode, or a standing request, for an ask marked standing or a DECLARED asker.
func (fr *IncomingFrame[P]) serve(g GroupID, i uint32, id string, probe, standing, once bool) (c Chunk, cid string, probed, ok bool) {
	n, p := fr.n, fr.p
	n.register(g)
	env := nodeWantEnv[P]{n}
	if !wantGroup(env, p, g) {
		return Chunk{}, "", false, false
	}
	fr.askID = id
	v := wantIndex(env, n.peers, n.served, p, g, i, probe)
	fr.askID = ""
	switch {
	case v == wantMissing || v == wantProbeMissing:
		n.missing(p, g, i, v == wantProbeMissing, standing) // answered when stored
		return Chunk{}, "", false, false
	case v == wantProbeAnswer && !n.w.attached(fr.end):
		n.keepProbeInPlace(p, g, i) // (R5) no queue: answered at the attach
		return Chunk{}, "", false, false
	case v != wantAnswer && v != wantProbeAnswer:
		return Chunk{}, "", false, false
	}
	c, cid, count, fromStore, ok := n.fetch(fr.end, g, i, id)
	if !ok {
		if id != "" && !n.invalid(g) {
			n.missing(p, g, i, v == wantProbeAnswer, standing) // by id, in neither the cache nor the store
		}
		return Chunk{}, "", false, false
	}
	if once {
		if a, ok := fr.answerOfID(c); ok {
			if v == wantProbeAnswer {
				n.serveProbe(p, g, a) // (R5) the probe's exemption, on the answer already chosen
			}
			return Chunk{}, "", false, false
		}
	}
	if n.unwanted != nil && v != wantProbeAnswer {
		mid := cid
		if mid == "" {
			mid = n.host.ChunkID(c)
		}
		if n.unwanted.Unwanted(fr.end, mid) {
			return Chunk{}, "", false, false // p said it doesn't want the id (§4.5), not counted
		}
	}
	if n.cfg.Retransmissions > 0 {
		count = n.serveCount(g, i, p) // the cache's count would let a peer pull the limit from each
	}
	if !n.allowServe(fr.end, c) {
		return Chunk{}, "", false, false
	}
	if n.cfg.Retransmissions > 0 && count > n.cfg.Retransmissions {
		return Chunk{}, "", false, false
	}
	if fromStore {
		n.count(nrServeStore)
	}
	n.served.Note(g, p)
	probed = v == wantProbeAnswer
	if probed && once {
		n.serveProbe(p, g, c)
	}
	n.count(nrServe)
	return c, cid, probed, true
}

// allowServe is the host's ServePolicy on an answer of c to end, on c's wire topic; true where the
// host has none.
func (n *Node[P]) allowServe(end End, c Chunk) bool {
	if n.servePolicy == nil {
		return true
	}
	var t Topic
	if n.wireTopics != nil {
		t = n.wireTopics.WireTopic(c)
	}
	return n.servePolicy.AllowServe(end, t)
}

// serveCount counts an ask of chunk i of g by p that found a copy, and returns its count.
func (n *Node[P]) serveCount(g GroupID, i uint32, p P) int {
	if n.serveTx == nil {
		n.serveTx = map[GroupID]map[askKey[P]]int{}
	}
	m := n.serveTx[g]
	if m == nil {
		m = map[askKey[P]]int{}
		n.serveTx[g] = m
	}
	k := askKey[P]{chunkKey{g, i}, p}
	m[k]++
	return m[k]
}

// forgetServed drops p's answer counts, whose link ended.
func (n *Node[P]) forgetServed(p P) {
	for g, m := range n.serveTx {
		for k := range m {
			if k.p == p {
				delete(m, k)
			}
		}
		if len(m) == 0 {
			delete(n.serveTx, g)
		}
	}
}

// fetch is the copy of chunk i of g to answer end with: the host's message cache's, by id under that
// id, with the times it was given end's peer; else the store's, fromStore, with no id. When the node
// holds the index, the id is its stored chunk's, whether the ask came by index or by any id
// (seacast-lite.md §4.5's resolve: our id at that index), so two asks of one held chunk find their
// copy under one id.
func (n *Node[P]) fetch(end End, g GroupID, i uint32, id string) (c Chunk, cid string, count int, fromStore, ok bool) {
	if n.invalid(g) {
		return Chunk{}, "", 0, false, false // resolve returns nothing for a group the node dropped
	}
	if n.cache != nil {
		if s, held := n.chunk(g, i); held {
			id = n.host.ChunkID(s)
		}
		if id != "" {
			if c, count, ok := n.cache.GetForPeer(end, id); ok {
				return c, id, count, false, true
			}
		}
	}
	c, ok = n.chunk(g, i)
	return c, "", 0, true, ok
}

// End closes the frame and sends its reply: the node's answers and asks with extra, the host's
// parts, in one logical entry when extra has any (respondWhole), else as respond sends them.
func (fr *IncomingFrame[P]) End(extra HostParts) {
	fr.check()
	n := fr.n
	if fr.live {
		if extra.empty() {
			n.respond(fr.p, fr.asks, fr.answers)
		} else {
			n.respondWhole(fr.p, fr.end, fr.asks, fr.answers, extra)
		}
	}
	*fr = IncomingFrame[P]{} // the node keeps none of the frame
}
