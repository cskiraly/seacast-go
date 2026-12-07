package seacast

import (
	"slices"
	"time"
)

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
