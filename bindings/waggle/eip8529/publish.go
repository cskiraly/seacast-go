package eip8529

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/libp2p/go-libp2p/core/peer"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/driver"
)

// ErrAlreadyTracked is Publish's refusal of an aggregate whose header the type holds already: one
// that a peer sent and that passed its checks, or the aggregator's own from an earlier Publish
// whose chunks the driver took. The node spreads such an aggregate already, so Publish sends
// nothing.
var ErrAlreadyTracked = errors.New("eip8529: the aggregate's header is held already")

// Publish is the aggregator's side: it publishes the aggregate of signed, a SignedAggregateHeader
// whose proof_chunks_root is ProofChunksRoot(proof), as the 64 chunks of proof through d, the
// driver of the binding that runs the type. The node holds the header from then on, and sends it
// with the first chunk to each peer not known to hold it. It returns the aggregate's id.
//
// It refuses an aggregate whose header the type holds already (ErrAlreadyTracked), and d gets
// nothing. An aggregate the type tracks without its header, from offers or from chunks that wait
// while a peer's header is under check, is published: the node then holds the aggregator's header
// and chunks, and reports no event for what it had received of the aggregate, so a host that
// records what it receives ends that record itself.
//
// The header is held before d takes the chunks, so that the first written to such a peer carries it,
// and it stays held if d refuses them or ctx ends first: it is the aggregator's own, signed once for
// its slot, and Publish takes it again.
func (t *Type) Publish(ctx context.Context, d *driver.Driver[peer.ID], signed, proof []byte) (AggregateID, seacast.PublishResult, error) {
	id, shards, err := t.shards(signed, proof)
	if err != nil {
		return id, seacast.PublishResult{}, err
	}
	res, err := d.Publish(ctx, seacast.PublishInput{Shards: shards})
	if err == nil {
		t.mu.Lock()
		if a := t.groups[shards[0].Group]; a != nil {
			a.unsent = false
		}
		t.mu.Unlock()
	}
	return id, res, err
}

// shards holds signed as the header of its aggregate, after checking it against proof, and gives
// the aggregate's chunks: each chunk's data is its ProofChunk.
func (t *Type) shards(signed, proof []byte) (AggregateID, []seacast.Chunk, error) {
	if len(proof) > MaxProofSize {
		return AggregateID{}, nil, fmt.Errorf("eip8529: a proof of %d bytes, over %d", len(proof), MaxProofSize)
	}
	signed = bytes.Clone(signed)
	h, err := ParseHeader(signed)
	if err != nil {
		return AggregateID{}, nil, err
	}
	chunks := Chunks(proof)
	tree := NewTree(&chunks)
	if tree.Root() != h.ProofChunksRoot {
		return AggregateID{}, nil, fmt.Errorf("eip8529: the header's proof_chunks_root isn't the proof's")
	}
	root, err := t.cfg.Checks.HeaderRoot(h.Message)
	if err != nil {
		return AggregateID{}, nil, err
	}
	id := AggregateID{Slot: h.Slot, Aggregator: h.Aggregator, HeaderRoot: root}
	if !t.cfg.Clock.InWindow(id.Slot) {
		return id, nil, fmt.Errorf("eip8529: an aggregate of slot %d, outside its tracking window", id.Slot)
	}
	s, g := seat{id.Slot, id.Aggregator}, t.groupOf(id)
	t.mu.Lock()
	t.sweep(t.cfg.Clock.Now())
	if o, ok := t.held[s]; ok && o != g {
		t.mu.Unlock()
		return id, nil, fmt.Errorf("eip8529: another aggregate's header holds slot %d and aggregator %d", id.Slot, id.Aggregator)
	}
	a := t.groups[g]
	if a != nil && a.signed != nil && !a.unsent {
		t.mu.Unlock()
		return id, nil, ErrAlreadyTracked
	}
	if a == nil {
		a = newAggregate(id)
		t.groups[g] = a
	}
	a.unsent, a.retained = true, ^uint64(0)
	open := t.hold(s, g, signed, h.ProofChunksRoot)
	t.mu.Unlock()
	for _, o := range open {
		t.cfg.Gate(o.Key())
	}
	shards := make([]seacast.Chunk, TotalChunks)
	for i := range shards {
		pc := ProofChunk{Index: uint8(i), Chunk: chunks[i], Branch: tree.Branch(i)}
		shards[i] = seacast.Chunk{Group: g, Index: uint32(i), Data: pc.Bytes()}
	}
	return id, shards, nil
}
