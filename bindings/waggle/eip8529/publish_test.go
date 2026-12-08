package eip8529

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"github.com/libp2p/go-libp2p/core/peer"

	seacast "github.com/cskiraly/seacast-go"
)

// TestPublish: the aggregator's chunks are the proof's ProofChunks, the node holds the header, and
// the checks of its inputs refuse a header and a proof that don't make an aggregate.
func TestPublish(t *testing.T) {
	g := newGated()
	a := newAgg(10, 3, 1000)
	signed := slices.Clone(a.signed)
	id, shards, err := g.shards(signed, proofOf(1000))
	if err != nil || id != a.id || len(shards) != TotalChunks {
		t.Fatalf("publish: %v, %d chunks, %v; want %v", id, len(shards), err, a.id)
	}
	signed[0] ^= 1 // the caller's bytes are its own
	gr := g.groupOf(id)
	for i, c := range shards {
		if c.Group != gr || c.Index != uint32(i) || !bytes.Equal(c.Data, a.chunk(i).Bytes()) {
			t.Fatalf("chunk %d: %v %d, %x", i, c.Group, c.Index, c.Data[:8])
		}
		if v := g.Verify(c); v != seacast.VerdictAccept {
			t.Errorf("chunk %d: %v", i, v)
		}
	}
	if !g.Offerable(gr) {
		t.Error("a published aggregate isn't offerable")
	}
	_, pieces, ok := g.Write("r", shards[7])
	if p, err := DecodePieces(pieces); !ok || err != nil || !bytes.Equal(p.Header, a.signed) {
		t.Errorf("the first chunk to r: written %v, %v, header %t", ok, err, p.Header != nil)
	}

	other := newAgg(10, 3, 999)
	for _, tc := range []struct {
		name          string
		signed, proof []byte
	}{
		{"a proof over MAX_STARK_PROOF_SIZE", a.signed, proofOf(MaxProofSize + 1)},
		// Of a seat with no header held, so that only the root tells.
		{"another proof's header", signedHeader(10, 9, other.tree.Root(), 8), proofOf(1000)},
		{"a header cut short", a.signed[:len(a.signed)-1], proofOf(1000)},
		{"a header of a slot past the window", signedHeader(14, 3, a.tree.Root(), 8), proofOf(1000)},
		{"another header of a seat whose header is held", other.signed, proofOf(999)},
	} {
		if _, _, err := g.shards(tc.signed, tc.proof); err == nil {
			t.Errorf("%s: published", tc.name)
		}
	}
	if _, _, err := g.shards(a.signed, proofOf(1000)); err != nil {
		t.Errorf("the same aggregate again: %v", err)
	}
}

// TestPublishEndsChecks: an aggregator that publishes while a header of its seat is under check
// holds its own; the gates the check closed open, and the check's end opens nothing more, though a
// header that failed is still reported (a REJECT, whatever became of its check).
func TestPublishEndsChecks(t *testing.T) {
	g := newGated()
	a, b := newAgg(10, 4, 500), newAgg(10, 4, 600)
	ga, gb := g.group(t, "p", a), g.group(t, "q", b)
	g.read(t, "p", ga, a.piece(0, true))
	g.read(t, "q", gb, b.piece(0, true))
	if _, _, err := g.shards(b.signed, proofOf(600)); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(g.opened, []seacast.GroupID{ga, gb}) || g.Live(ga) || !g.Offerable(gb) {
		t.Fatalf("published during a's check, with b's next: opened %v, a live %v, b offerable %v", g.opened, g.Live(ga), g.Offerable(gb))
	}
	g.answer(t, errors.New("bad signature"))
	if len(g.opened) != 2 || !slices.Equal(g.blamed, []peer.ID{"p"}) || len(g.f.checks) != 0 {
		t.Errorf("a's check ended after the publish: opened %v, blamed %v, %d checks", g.opened, g.blamed, len(g.f.checks))
	}
}

// TestDecode: the 64 chunks make the proof, which the client checks; a decode fails for a chunk of
// another length, a proof the client refuses, and an aggregate with no header held.
func TestDecode(t *testing.T) {
	g := newGated()
	a := newAgg(10, 3, 1000)
	_, shards, err := g.shards(a.signed, proofOf(1000))
	if err != nil {
		t.Fatal(err)
	}
	gr := shards[0].Group
	held := func(cs []seacast.Chunk) []seacast.IndexedChunk {
		var h []seacast.IndexedChunk
		for _, c := range cs {
			h = append(h, seacast.IndexedChunk{Index: c.Index, Chunk: c})
		}
		return h
	}
	var got []byte
	g.f.final = func(id AggregateID, signed, proof []byte) error {
		if id != a.id || !bytes.Equal(signed, a.signed) {
			return errors.New("another aggregate")
		}
		got = proof
		return nil
	}
	res := g.Decode(gr, held(shards))()
	agg, _ := res.Payload.(Aggregate)
	if res.Status != seacast.DecodeDone || agg.ID != a.id || !bytes.Equal(agg.Header, a.signed) ||
		!bytes.Equal(agg.Proof, proofOf(1000)) || !bytes.Equal(got, agg.Proof) {
		t.Fatalf("decode: %v, %v, a proof of %d bytes", res.Status, agg.ID, len(agg.Proof))
	}

	// Chunk 63 one byte longer: its branch is the tree's, and only the lengths tell.
	long := slices.Clone(shards)
	pc := a.chunk(63)
	pc.Chunk = append(slices.Clone(pc.Chunk), 0)
	long[63].Data = pc.Bytes()
	for _, tc := range []struct {
		name  string
		held  []seacast.IndexedChunk
		final error
	}{
		{"a chunk of another length", held(long), nil},
		{"63 chunks", held(shards[:63]), nil},
		{"a proof the client refuses", held(shards), errors.New("stark_verify_aggregates")},
	} {
		g.f.final = func(AggregateID, []byte, []byte) error { return tc.final }
		if res := g.Decode(gr, tc.held)(); res.Status != seacast.DecodeFailed {
			t.Errorf("%s: %v", tc.name, res.Status)
		}
	}
	h := newGated()
	hg := h.group(t, "p", a)
	if res := h.Decode(hg, held(shards))(); res.Status != seacast.DecodeFailed {
		t.Errorf("no header held: %v", res.Status)
	}
	if !g.DecodeAtK(gr) {
		t.Error("not decoded at the threshold")
	}
	if _, ok := g.DecodeLater(gr); ok {
		t.Error("a later decode set")
	}
}

// TestPublishTracked: Publish refuses an aggregate whose header a peer sent and that passed its
// checks (ErrAlreadyTracked), and publishes one the type tracks without its header: known by its
// id alone, or while a peer's header of it is under check.
func TestPublishTracked(t *testing.T) {
	g := newGated()
	a, b, c := newAgg(10, 3, 1000), newAgg(10, 4, 900), newAgg(10, 5, 800)
	ga := g.group(t, "p", a)
	g.read(t, "p", ga, a.piece(0, true))
	g.answer(t, nil)
	if _, shards, err := g.shards(a.signed, proofOf(1000)); !errors.Is(err, ErrAlreadyTracked) || shards != nil {
		t.Errorf("an aggregate whose header a peer sent: %d chunks, %v; want ErrAlreadyTracked", len(shards), err)
	}
	g.group(t, "q", b)
	if _, _, err := g.shards(b.signed, proofOf(900)); err != nil {
		t.Errorf("an aggregate known by its id: %v", err)
	}
	gc := g.group(t, "r", c)
	g.read(t, "r", gc, c.piece(0, true))
	if _, _, err := g.shards(c.signed, proofOf(800)); err != nil {
		t.Errorf("an aggregate whose header is under check: %v", err)
	}
}
