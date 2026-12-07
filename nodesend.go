package seacast

import (
	"cmp"
	"time"
)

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
