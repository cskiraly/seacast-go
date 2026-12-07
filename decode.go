package seacast

import (
	"cmp"
	"slices"
	"time"
)

// Level 2 at the node (seacast.md §4.6's decode_group): a group whose type decodes is decoded from
// the chunks the node holds, off the node's goroutine, by the host's DecodeWorker. The result comes
// back with Decoded and the job's token, and a result for another decode or another lifetime of
// the group is stale.

// DecodePolicy is an optional part of an ObjectType that decodes (Decoder): DecodeAtK says whether
// the node decodes g as soon as it completes, and DecodeLater is the later duty's delay after g
// became known (§6.3's DECODE_AT_K and DECODE_LATER). A node decodes a type only with both, and
// with a DecodeWorker.
type DecodePolicy interface {
	DecodeAtK(g GroupID) bool
	DecodeLater(g GroupID) (time.Duration, bool)
}

// DecodeWorker is an optional authority: it runs a decode job's work off the node's goroutine, and
// hands the result back with Node.Decoded under the job's token. Decode returns without calling the
// node.
type DecodeWorker interface {
	Decode(tok Token, job DecodeJob)
}

// Token names one decode of one lifetime of a group.
type Token struct {
	Group GroupToken
	Op    uint64
}

// IndexedChunk is a chunk at an index of a group: for a cell, its index in that group, which is not
// its own where the group is its row.
type IndexedChunk struct {
	Index uint32
	Chunk Chunk
}

// DecodeJob is a decode of Group: Held is the chunks the node held when it started, in index order,
// and Work, run off the node's goroutine, is the type's decode from them (Decoder). Its result goes
// back to the node as it is.
type DecodeJob struct {
	Group GroupID
	Held  []IndexedChunk
	Work  func() DecodeResult
}

// DecodeStatus is how a decode ended.
type DecodeStatus uint8

const (
	// DecodeFailed: the chunks did not decode, and the group is dropped (INVALID).
	DecodeFailed DecodeStatus = iota + 1
	// DecodeDone: the group decoded.
	DecodeDone
)

// DecodeResult is a decode's result: whether it is done, and where it is, the group's chunks by
// index (those it rebuilt at least) and the object the group makes. A Status other than DecodeDone
// is a failed decode.
type DecodeResult struct {
	Status  DecodeStatus
	Cells   []IndexedChunk
	Payload any
}

// decoding is g's type's level 2 and its policy, where the node can decode g: its type has both,
// and the host a DecodeWorker.
func (n *Node[P]) decoding(g GroupID) (Decoder, DecodePolicy, bool) {
	if n.worker == nil {
		return nil, nil, false
	}
	t, ok := n.objectType(g)
	if !ok {
		return nil, nil, false
	}
	d, ok := t.(Decoder)
	pol, ok2 := t.(DecodePolicy)
	return d, pol, ok && ok2
}

// startDecode starts decode op of g: the type takes the chunks the node holds, and the worker runs
// its work. It says how many the node holds. A group the node can't decode starts nothing.
func (n *Node[P]) startDecode(g GroupID, op uint64) (int, bool) {
	d, _, ok := n.decoding(g)
	if !ok {
		return 0, false
	}
	var held []IndexedChunk
	for i := range n.indexCount(g) {
		k := uint32(i) // lint:ignore uintcast -- an index below the group's count.
		if c, ok := n.chunk(g, k); ok {
			held = append(held, IndexedChunk{Index: k, Chunk: c})
		}
	}
	n.worker.Decode(Token{Group: n.takeToken(g), Op: op}, DecodeJob{Group: g, Held: held, Work: d.Decode(g, held)})
	return len(held), true
}

// Decoded is decode_group's result for the decode tok names. A result for another decode, or for a
// group that expired or left its decode meanwhile, is stale. A failed decode drops the group
// (drop_group): it is INVALID. A done one stores, as rebuilt and in index order, each chunk the node
// doesn't hold, and fills each other group the chunk projects into (R4). The group is then COMPLETE, its holding goes
// out, the chunks rebuilt are pushed with PushRebuilt (push_rebuilt), and the host is handed the
// object (EventDecoded), also where nothing was left to store. With DropTombstones a failed decode
// expires the group as well, so that its later copies are dropped at admission.
func (n *Node[P]) Decoded(now time.Time, tok Token, res DecodeResult) {
	n.now = now
	g := tok.Group.Group
	if tok.Group != n.groupToken(g) {
		return // another lifetime of the group
	}
	env := n.env()
	failed := res.Status != DecodeDone && n.m.Decoding(g, tok.Op) && !env.Expired(g)
	if failed {
		n.count(nrDecodeFailed)
	}
	if !n.m.Decoded(env, g, tok.Op, res.Status == DecodeDone) {
		if failed && n.cfg.DropTombstones {
			n.Expire(now, g)
		}
		return
	}
	ce := nodeChunkEnv[P]{n}
	var none P
	cells := slices.SortedFunc(slices.Values(res.Cells), func(a, b IndexedChunk) int { return cmp.Compare(a.Index, b.Index) })
	var rebuilt []IndexedChunk
	for _, x := range cells {
		if ce.Received(g, x.Index) || ce.Rebuilt(g, x.Index) {
			continue
		}
		ce.Store(g, x.Index, x.Chunk, false)
		rebuilt = append(rebuilt, x)
		n.count(nrCellRebuilt)
		n.claim(g, x.Index)
		ce.ServeStanding(g, x.Index)
		ce.ServeWaitingProbe(g, x.Index)
		for _, y := range liveProjections(ce, ce.Project(x.Chunk)) {
			if y.Group != g {
				fill(ce, &n.asks, y.Group, y.Index, x.Chunk, none, false)
			}
		}
	}
	n.m.Installed(env, g)
	n.pushRebuilt(g, rebuilt)
	n.count(nrDecoded)
	n.host.Event(NodeEvent{Kind: EventDecoded, Group: g, Payload: res.Payload})
}

// pushRebuilt is push_rebuilt(g, new) (seacast.md §4.6), with PushRebuilt: the repair targets, in an
// order drawn, each get the rebuilt chunks they lack within their interest, drawn, up to their
// shortfall under g's threshold, counting what they hold and what the node pushed them. A target whose
// holding is complete, or with no interest in g, gets none. A push the queue refuses is owed as an
// offer, as any push. Past g's push phase (Config.PushPhase) nothing is pushed: the holding names
// the chunks rebuilt.
func (n *Node[P]) pushRebuilt(g GroupID, rebuilt []IndexedChunk) {
	if !n.cfg.PushRebuilt || len(rebuilt) == 0 || n.isExpired(g) || n.pushPhaseOver(g) {
		return
	}
	n.count(nrRepairGroup)
	k := n.env().Threshold(g)
	targets := n.repairTo(g, rebuilt[0].Index)
	n.shuffle(len(targets), func(a, b int) { targets[a], targets[b] = targets[b], targets[a] })
	for _, q := range targets {
		want := n.interest(q, g)
		if want != nil && want.Count() == 0 {
			n.count(nrRepairNoInterest)
			continue
		}
		var known Bits
		if e := n.peers.Of(q, g); e != nil {
			if e.Complete {
				continue
			}
			known.Or(e.Bits)
		}
		if e := n.pushed.Of(q, g); e != nil {
			known.Or(e.Bits)
		}
		short := k - known.Count()
		if short <= 0 {
			n.count(nrRepairNotShort)
			continue
		}
		var lacks []IndexedChunk
		for _, x := range rebuilt {
			if !known.Has(x.Index) && (want == nil || want.Has(x.Index)) {
				lacks = append(lacks, x)
			}
		}
		n.shuffle(len(lacks), func(a, b int) { lacks[a], lacks[b] = lacks[b], lacks[a] })
		for _, x := range lacks[:min(short, len(lacks))] {
			if n.pushMarked(q, x.Chunk, MarkPush|MarkOweOffer|MarkRepair) {
				n.count(nrRepairPush) // a refused push is offered, and doesn't count
			}
		}
	}
}

// repairTo is push_rebuilt's REPAIR_TO for g: the host's pool for repair on a host mesh, the push
// relation's out-pushees with the node's own relations, else every link.
func (n *Node[P]) repairTo(g GroupID, i uint32) []P {
	switch {
	case n.mesh != nil:
		return slices.Clone(n.mesh.Pool(PushQuery{Group: g, Index: i, Repair: true}))
	case n.cfg.Relations:
		return slices.Clone(n.rel.outPushees(g.Type(), n.family(g), 0))
	}
	return slices.Clone(n.links)
}

// shuffle draws an order of k places with the offer draw (Fisher-Yates), swap exchanging two.
func (n *Node[P]) shuffle(k int, swap func(a, b int)) {
	for i := k - 1; i > 0; i-- {
		swap(i, n.draws.OfferDraw(i+1))
	}
}
