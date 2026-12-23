package seacast

import (
	"iter"
	"slices"
	"time"
)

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
// §4.7's unpush), as it stands at the send, or whichever peer it is with SourceOwesRefused.
func (n *Node[P]) sourceMarks(g GroupID) func(sourceSend[P]) ChunkMarks {
	base := MarkPush
	if n.cfg.OwnFirst {
		base |= MarkOwn
	}
	if n.cfg.SourceOwesRefused && n.mesh == nil {
		return func(sourceSend[P]) ChunkMarks { return base | MarkOweOffer }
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
