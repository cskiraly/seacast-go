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

// Read is the chunk a message of g from p carries (waggle.Attached), after EIP-8529's checks of a
// piece:
//   - an index past 63: REJECT;
//   - with the header held, the piece's header, if any, is ignored unchecked, and the chunk's
//     branch checks against the held root (REJECT); p then holds the header;
//   - with none held, a header the piece carries: its hash_tree_root (the client's) is the id's
//     root, its slot and aggregator are the id's, and the chunk's branch checks against its
//     proof_chunks_root (each a REJECT). It is then checked by the client (Checks.VerifyHeader), or
//     waits as its seat's next, and the chunk waits with it;
//   - with none held or under check and none carried: the chunk goes (admit false, an IGNORE).
//
// A chunk's data is its ProofChunk (ProofChunk.Bytes).
func (t *Type) Read(p peer.ID, g seacast.GroupID, _, pieces []byte) (seacast.Chunk, bool, error) {
	piece, err := DecodePieces(pieces)
	if err != nil {
		return seacast.Chunk{}, false, err
	}
	pc := piece.Chunk
	if pc.Index >= TotalChunks {
		return seacast.Chunk{}, false, fmt.Errorf("%w: eip8529: chunk %d of %d", wire.ErrViolation, pc.Index, TotalChunks)
	}
	chunk := seacast.Chunk{Group: g, Index: uint32(pc.Index), Data: pc.Bytes()}
	t.mu.Lock()
	a := t.groups[g]
	switch {
	case a == nil || a.gone:
		t.mu.Unlock()
		return seacast.Chunk{}, false, nil
	case a.signed != nil:
		return t.readHeld(p, a, pc, chunk)
	case piece.Header == nil:
		pending := t.pending(g, a.seat())
		t.mu.Unlock()
		return chunk, pending, nil
	}
	id := a.id
	t.mu.Unlock()

	h, err := ParseHeader(piece.Header)
	if err != nil {
		return seacast.Chunk{}, false, err
	}
	root, err := t.cfg.Checks.HeaderRoot(h.Message)
	switch {
	case err != nil:
		return seacast.Chunk{}, false, fmt.Errorf("%w: eip8529: a header whose root can't be computed: %v", wire.ErrViolation, err)
	case root != id.HeaderRoot:
		return seacast.Chunk{}, false, fmt.Errorf("%w: eip8529: a header that isn't the id's", wire.ErrViolation)
	case h.Slot != id.Slot || h.Aggregator != id.Aggregator:
		return seacast.Chunk{}, false, fmt.Errorf("%w: eip8529: a header of slot %d and aggregator %d under an id of slot %d and aggregator %d",
			wire.ErrViolation, h.Slot, h.Aggregator, id.Slot, id.Aggregator)
	case !VerifyBranch(int(pc.Index), pc.Chunk, &pc.Branch, h.ProofChunksRoot):
		return seacast.Chunk{}, false, fmt.Errorf("%w: eip8529: chunk %d's branch doesn't lead to its header's root", wire.ErrViolation, pc.Index)
	}
	t.mu.Lock()
	switch {
	case a.gone:
		t.mu.Unlock()
		return seacast.Chunk{}, false, nil
	case a.signed != nil: // held meanwhile: the same root, as the root commits to it
		return t.readHeld(p, a, pc, chunk)
	}
	s := a.seat()
	start, reopen := t.offer(s, &candidate{g: g, id: id, signed: bytes.Clone(piece.Header), root: h.ProofChunksRoot, from: p})
	t.mu.Unlock()
	if reopen != "" {
		t.cfg.Gate(reopen.Key())
	}
	if start != nil {
		t.verify(s, start)
	}
	return chunk, true, nil
}

// readHeld is Read's chunk of a, whose header is held: under t.mu, which it releases.
func (t *Type) readHeld(p peer.ID, a *aggregate, pc ProofChunk, chunk seacast.Chunk) (seacast.Chunk, bool, error) {
	root := a.root
	t.mu.Unlock()
	if !VerifyBranch(int(pc.Index), pc.Chunk, &pc.Branch, root) {
		return seacast.Chunk{}, false, fmt.Errorf("%w: eip8529: chunk %d's branch doesn't lead to its header's root", wire.ErrViolation, pc.Index)
	}
	t.mu.Lock()
	a.holders[p] = true
	t.mu.Unlock()
	return chunk, true, nil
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
