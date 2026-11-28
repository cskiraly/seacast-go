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

// DecodeJob is a decode of Group: Held is the indices the node held when it started, and Work, run
// off the node's goroutine, is the type's decode from them (Decoder).
type DecodeJob struct {
	Group GroupID
	Held  []uint32
	Work  func() (chunks map[uint32]Chunk, ok bool)
}

// DecodeStatus is how a decode ended.
type DecodeStatus uint8

const (
	// DecodeFailed: the chunks did not decode, and the group is dropped (INVALID).
	DecodeFailed DecodeStatus = iota + 1
	// DecodeDone: the group decoded.
	DecodeDone
)

// DecodeResult is a decode's result: where it is done, the chunks it rebuilt, by index, and the
// object the group makes.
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

// startDecode starts decode op of g: the type takes the indices the node holds, and the worker runs
// its work. It says how many the node holds. A group the node can't decode starts nothing.
func (n *Node[P]) startDecode(g GroupID, op uint64) (int, bool) {
	d, _, ok := n.decoding(g)
	if !ok {
		return 0, false
	}
	var held []uint32
	for i := range n.indexCount(g) {
		k := uint32(i) // lint:ignore uintcast -- an index below the group's count.
		if _, ok := n.chunk(g, k); ok {
			held = append(held, k)
		}
	}
	n.worker.Decode(Token{Group: n.groupToken(g), Op: op}, DecodeJob{Group: g, Held: held, Work: d.Decode(g, held)})
	return len(held), true
}

// Decoded is decode_group's result for the decode tok names. A result for another decode, or for a
// group that expired or left its decode meanwhile, is stale. A failed decode drops the group
// (drop_group): it is INVALID. A done one stores, as rebuilt and in index order, each chunk the node
// doesn't hold, and fills each other group the chunk projects into (R4). The group is then COMPLETE, its holding goes
// out, and the host is handed the object (EventDecoded), also where nothing was left to store. The
// node pushes no rebuilt chunk yet (push_rebuilt).
func (n *Node[P]) Decoded(now time.Time, tok Token, res DecodeResult) {
	n.now = now
	g := tok.Group.Group
	if tok.Group != n.groupToken(g) {
		return // another lifetime of the group
	}
	env := n.env()
	if !n.m.Decoded(env, g, tok.Op, res.Status == DecodeDone) {
		return
	}
	ce := nodeChunkEnv[P]{n}
	var none P
	cells := slices.SortedFunc(slices.Values(res.Cells), func(a, b IndexedChunk) int { return cmp.Compare(a.Index, b.Index) })
	for _, x := range cells {
		if ce.Received(g, x.Index) || ce.Rebuilt(g, x.Index) {
			continue
		}
		ce.Store(g, x.Index, x.Chunk, false)
		n.claim(g, x.Index)
		ce.ServeStanding(g, x.Index)
		ce.ServeWaitingProbe(g, x.Index)
		for _, y := range ce.Project(x.Chunk) {
			if y.Group != g {
				Fill(ce, &n.asks, y.Group, y.Index, x.Chunk, none, false)
			}
		}
	}
	n.m.Installed(env, g)
	n.count(nrDecoded)
	n.host.Event(NodeEvent{Kind: EventDecoded, Group: g, Payload: res.Payload})
}
