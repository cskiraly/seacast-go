package eip8529

import (
	"bytes"
	"fmt"

	"github.com/libp2p/go-libp2p/core/peer"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/wire"
)

// ObjectID is g's AggregateID, SSZ serialized; false for a group the type doesn't track.
func (t *Type) ObjectID(g seacast.GroupID) ([]byte, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if a := t.groups[g]; a != nil {
		return a.id.Bytes(), true
	}
	return nil, false
}

// Parse checks that a message is well-formed, recording nothing: objectID is an AggregateID, and
// pieces, if any, are an AggregatePiece within EIP-8529's limits, its header, if any, with a
// SignedAggregateHeader's layout. An error is ErrMalformed, a REJECT.
func (t *Type) Parse(objectID, pieces []byte) error {
	if _, err := ParseID(objectID); err != nil {
		return err
	}
	if len(pieces) == 0 {
		return nil
	}
	p, err := DecodePieces(pieces)
	if err != nil {
		return err
	}
	if p.Header != nil {
		if _, err := ParseHeader(p.Header); err != nil {
			return err
		}
	}
	return nil
}

// Group is the group of the aggregate a well-formed message's objectID names, after the checks of
// its AggregateID in EIP-8529's order: the tracking window (IGNORE), the client's CheckID (the fork
// digest, an IGNORE, and the aggregator, a REJECT), no other AggregateID of the same slot and
// aggregator from p before (REJECT), and no header held of another aggregate of them (IGNORE). It
// starts to track the aggregate, and records the id as p's for its slot and aggregator once the
// checks before that rule pass.
func (t *Type) Group(p peer.ID, objectID []byte) (seacast.GroupID, error) {
	id, err := ParseID(objectID)
	if err != nil {
		return "", err
	}
	if !t.cfg.Clock.InWindow(id.Slot) {
		return "", fmt.Errorf("%w: eip8529: an aggregate of slot %d, outside its tracking window", waggle.ErrIgnore, id.Slot)
	}
	if err := t.cfg.Checks.CheckID(id); err != nil {
		return "", err
	}
	s, g := seat{id.Slot, id.Aggregator}, t.groupOf(id)
	t.mu.Lock()
	defer t.mu.Unlock()
	t.sweep(t.cfg.Clock.Now())
	seats := t.first[p]
	if seats == nil {
		seats = map[seat]Root{}
		t.first[p] = seats
	}
	if r, ok := seats[s]; !ok {
		seats[s] = id.HeaderRoot
	} else if r != id.HeaderRoot {
		return "", fmt.Errorf("%w: eip8529: a second aggregate of slot %d and aggregator %d", wire.ErrViolation, id.Slot, id.Aggregator)
	}
	if h, ok := t.held[s]; ok && h != g {
		return "", fmt.Errorf("%w: eip8529: another aggregate's header holds slot %d and aggregator %d", waggle.ErrIgnore, id.Slot, id.Aggregator)
	}
	if t.groups[g] == nil {
		t.groups[g] = newAggregate(id)
	}
	return g, nil
}

// Live says whether the type still tracks g: its tracking window has not ended, and no other
// aggregate's header holds its seat.
func (t *Type) Live(g seacast.GroupID) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	a := t.groups[g]
	return a != nil && !a.gone && !t.ended(a.id.Slot, t.cfg.Clock.Now())
}

// Read is the chunk a message of g from p carries (waggle.Attached): Take's, with what the piece
// brings kept at once.
func (t *Type) Read(p peer.ID, g seacast.GroupID, _, pieces []byte) (seacast.Chunk, bool, error) {
	c, admit, keep, err := t.Take(p, g, pieces)
	if keep != nil {
		keep()
	}
	return c, admit, err
}

// Take is the chunk a message of g from p carries (waggle.ObjectIDs), after EIP-8529's checks of a
// piece, recording nothing. The IGNORE comes first, as in EIP-8529; the index and the branch come
// before the client's check of a carried header and before the binding's rule on a chunk p sent
// before, which EIP-8529 puts first, and each is a REJECT either way:
//   - with no header held, none under check and none carried, or of an aggregate no longer
//     tracked: the chunk goes (admit false, an IGNORE);
//   - with the header held, the piece's header, if any, is ignored unchecked; the index is below
//     64 and the chunk's branch checks against the held root (each a REJECT); keep records p as
//     holding the header;
//   - with a header of g under check and none carried, the same against that header's root: the
//     chunk waits with the header, and there is nothing to keep;
//   - with none held, a header the piece carries: its hash_tree_root (the client's) is the id's
//     root and its slot and aggregator are the id's; the index is below 64, and the chunk's branch
//     checks against its proof_chunks_root (each a REJECT). keep has the client check it
//     (Checks.VerifyHeader), or has it wait as its seat's next, and the chunk waits with it.
//
// EIP-8529 keeps a header only if the chunk it came with passes every check, the binding's among
// them, so the binding calls keep only once the message and its chunk stand. A chunk's data is its
// ProofChunk (ProofChunk.Bytes).
func (t *Type) Take(p peer.ID, g seacast.GroupID, pieces []byte) (seacast.Chunk, bool, func(), error) {
	piece, err := DecodePieces(pieces)
	if err != nil {
		return seacast.Chunk{}, false, nil, err
	}
	pc := piece.Chunk
	t.mu.Lock()
	a := t.groups[g]
	switch {
	case a == nil || a.gone:
		t.mu.Unlock()
		return seacast.Chunk{}, false, nil, nil
	case a.signed != nil:
		root := a.root
		t.mu.Unlock()
		chunk, err := chunkOf(g, pc, root)
		if err != nil {
			return seacast.Chunk{}, false, nil, err
		}
		return chunk, true, func() { t.holds(a, p) }, nil
	case piece.Header == nil:
		root, pending := t.pendingRoot(g, a.seat())
		t.mu.Unlock()
		if !pending {
			return seacast.Chunk{}, false, nil, nil
		}
		// Unchecked, the copy would hold the chunk's id in the node's deferred store, and once
		// rejected there, mark it seen, so that no valid copy of the index is taken.
		chunk, err := chunkOf(g, pc, root)
		return chunk, err == nil, nil, err
	}
	id := a.id
	t.mu.Unlock()

	h, err := ParseHeader(piece.Header)
	if err != nil {
		return seacast.Chunk{}, false, nil, err
	}
	root, err := t.cfg.Checks.HeaderRoot(h.Message)
	switch {
	case err != nil:
		return seacast.Chunk{}, false, nil, fmt.Errorf("%w: eip8529: a header whose root can't be computed: %v", wire.ErrViolation, err)
	case root != id.HeaderRoot:
		return seacast.Chunk{}, false, nil, fmt.Errorf("%w: eip8529: a header that isn't the id's", wire.ErrViolation)
	case h.Slot != id.Slot || h.Aggregator != id.Aggregator:
		return seacast.Chunk{}, false, nil, fmt.Errorf("%w: eip8529: a header of slot %d and aggregator %d under an id of slot %d and aggregator %d",
			wire.ErrViolation, h.Slot, h.Aggregator, id.Slot, id.Aggregator)
	}
	chunk, err := chunkOf(g, pc, h.ProofChunksRoot)
	if err != nil {
		return seacast.Chunk{}, false, nil, err
	}
	c := &candidate{g: g, id: id, signed: bytes.Clone(piece.Header), root: h.ProofChunksRoot, from: p}
	return chunk, true, func() { t.keep(a, c) }, nil
}

// holds records that p holds the header of a, whose header is held.
func (t *Type) holds(a *aggregate, p peer.ID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	a.holders[p] = true
}

// keep is Take's keep for c, a header of a that came with a chunk that stands: checked by the client
// or waiting as its seat's next. If a's header came to be held meanwhile, it is c's, as its root
// commits to it, and c's sender holds it. Nothing is kept once the type no longer tracks a, because
// another header holds its seat or because a's window ended after Take, whether or not the sweep has
// dropped a since. Not under t.mu.
func (t *Type) keep(a *aggregate, c *candidate) {
	t.mu.Lock()
	switch {
	case a.gone || t.ended(a.id.Slot, t.cfg.Clock.Now()):
		t.mu.Unlock()
		return
	case a.signed != nil:
		a.holders[c.from] = true
		t.mu.Unlock()
		return
	}
	s := a.seat()
	start, reopen := t.offer(s, c)
	t.mu.Unlock()
	if reopen != "" {
		t.cfg.Gate(reopen.Key())
	}
	if start != nil {
		t.verify(s, start)
	}
}

// chunkOf is pc as a chunk of g, after the chunk's checks against root, a header's
// proof_chunks_root: its index is below 64, then its branch leads to root (each a REJECT).
func chunkOf(g seacast.GroupID, pc ProofChunk, root Root) (seacast.Chunk, error) {
	if pc.Index >= TotalChunks {
		return seacast.Chunk{}, fmt.Errorf("%w: eip8529: chunk %d of %d", wire.ErrViolation, pc.Index, TotalChunks)
	}
	if !VerifyBranch(int(pc.Index), pc.Chunk, &pc.Branch, root) {
		return seacast.Chunk{}, fmt.Errorf("%w: eip8529: chunk %d's branch doesn't lead to its header's root", wire.ErrViolation, pc.Index)
	}
	return seacast.Chunk{Group: g, Index: uint32(pc.Index), Data: pc.Bytes()}, nil
}

// Write is chunk c as written to p (waggle.Attached): an AggregatePiece, with the header unless p is
// known to hold it or the type wrote it to p since p's last link. Nothing is written of a group
// whose header the node doesn't hold.
func (t *Type) Write(p peer.ID, c seacast.Chunk) (attachment, pieces []byte, ok bool) {
	pc, err := ParseChunk(c.Data)
	if err != nil {
		return nil, nil, false
	}
	t.mu.Lock()
	a := t.groups[c.Group]
	if a == nil || a.signed == nil {
		t.mu.Unlock()
		return nil, nil, false
	}
	var header []byte
	if !a.holders[p] && !a.sent[p] {
		header, a.sent[p] = a.signed, true
	}
	t.mu.Unlock()
	return nil, EncodePieces(Piece{Header: header, Chunk: pc}), true
}

// Offerable says whether an offer of g may go out (waggle.Attached): the node holds its header, and
// still tracks it.
func (t *Type) Offerable(g seacast.GroupID) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	a := t.groups[g]
	return a != nil && a.signed != nil && !a.gone && !t.ended(a.id.Slot, t.cfg.Clock.Now())
}

// Told is the binding's word that p holds a chunk of g (waggle.Attached): p holds its header.
func (t *Type) Told(g seacast.GroupID, p peer.ID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if a := t.groups[g]; a != nil {
		a.holders[p] = true
	}
}

// Linked is the binding's word that p may lack what the type wrote to it (waggle.LinkAware): the
// header goes to p again with its next chunk, unless p is known to hold it.
func (t *Type) Linked(p peer.ID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, a := range t.groups {
		delete(a.sent, p)
	}
}

// ChunkID is c's id in the node's seen cache (waggle.Attached): its group and index.
func (t *Type) ChunkID(c seacast.Chunk) (string, error) {
	return string(c.Group) + string([]byte{byte(c.Index)}), nil
}
