package interop

import (
	"bytes"
	"math/rand/v2"
	"testing"

	"github.com/sukunrt/go-waggle/woof"

	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/bindings/waggle/eip8529"
)

// TestWireAgrees writes random AggregateIDs, metadata and AggregatePieces with package eip8529 and
// the binding and with go-waggle's woof package: each gives the same bytes as the other, compressed
// or not, and each reads what the other wrote.
func TestWireAgrees(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	fill := func(b []byte) {
		for i := range b {
			b[i] = byte(r.Uint32())
		}
	}
	for n := range 500 {
		id := eip8529.AggregateID{Slot: r.Uint64(), Aggregator: r.Uint64()}
		fill(id.HeaderRoot[:])
		tid := woof.AggregateID{Slot: id.Slot, AggregatorIndex: id.Aggregator, HeaderRoot: woof.Root(id.HeaderRoot)}
		if !bytes.Equal(id.Bytes(), tid.Marshal()) {
			t.Fatalf("id %d: %x, theirs %x", n, id.Bytes(), tid.Marshal())
		}
		if got, err := woof.UnmarshalAggregateID(id.Bytes()); err != nil || got != tid {
			t.Fatalf("id %d read by theirs: %+v, %v", n, got, err)
		}
		if got, err := eip8529.ParseID(tid.Marshal()); err != nil || got != id {
			t.Fatalf("id %d read by ours: %+v, %v", n, got, err)
		}

		md := waggle.Metadata{Have: r.Uint64(), Request: r.Uint64()}
		tmd := woof.ProofChunkMetadata{Have: md.Have, Request: md.Request}
		if !bytes.Equal(md.Bytes(), tmd.Marshal()) {
			t.Fatalf("metadata %d: %x, theirs %x", n, md.Bytes(), tmd.Marshal())
		}
		if got, err := woof.UnmarshalProofChunkMetadata(md.Bytes()); err != nil || got != tmd {
			t.Fatalf("metadata %d read by theirs: %+v, %v", n, got, err)
		}
		if got, err := waggle.ParseMetadata(tmd.Marshal()); err != nil || got != md {
			t.Fatalf("metadata %d read by ours: %+v, %v", n, got, err)
		}

		var p eip8529.Piece
		if n%3 != 0 {
			p.Header = make([]byte, 1+r.IntN(eip8529.MaxHeaderSize))
			fill(p.Header)
		}
		p.Chunk.Index = uint8(r.IntN(eip8529.TotalChunks))
		p.Chunk.Chunk = make([]byte, r.IntN(eip8529.MaxChunkSize+1))
		fill(p.Chunk.Chunk)
		tp := woof.AggregatePiece{SignedHeader: p.Header,
			Chunk: woof.ProofChunk{Index: p.Chunk.Index, Chunk: p.Chunk.Chunk}}
		for i := range p.Chunk.Branch {
			fill(p.Chunk.Branch[i][:])
			tp.Chunk.InclusionProof[i] = woof.Root(p.Chunk.Branch[i])
		}
		if !bytes.Equal(p.Bytes(), tp.Marshal()) {
			t.Fatalf("piece %d: our %d bytes differ from their %d", n, len(p.Bytes()), len(tp.Marshal()))
		}
		ours, theirs := eip8529.EncodePieces(p), woof.EncodePieces(tp)
		if !bytes.Equal(ours, theirs) {
			t.Fatalf("piece %d compressed: our %d bytes differ from their %d", n, len(ours), len(theirs))
		}
		if got, err := woof.DecodePieces(ours); err != nil || !samePiece(p, got) {
			t.Fatalf("piece %d read by theirs: %v", n, err)
		}
		if got, err := eip8529.DecodePieces(theirs); err != nil || !samePiece(got, tp) {
			t.Fatalf("piece %d read by ours: %v", n, err)
		}
	}
}

// samePiece reports whether our p and their tp are one AggregatePiece.
func samePiece(p eip8529.Piece, tp woof.AggregatePiece) bool {
	if !bytes.Equal(p.Header, tp.SignedHeader) || p.Chunk.Index != tp.Chunk.Index || !bytes.Equal(p.Chunk.Chunk, tp.Chunk.Chunk) {
		return false
	}
	for i := range p.Chunk.Branch {
		if p.Chunk.Branch[i] != eip8529.Root(tp.Chunk.InclusionProof[i]) {
			return false
		}
	}
	return true
}

// TestChunksAgree chunks random proofs with package eip8529 and with the woof package: the chunks,
// proof_chunks_root and every chunk's branch are the same, each side's branches check against the
// other's root, and each side rebuilds the proof from the other's chunks.
func TestChunksAgree(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	lengths := []int{0, 1, 63, 64, 65, 100, 4096, 300_000, 368_640, eip8529.MaxChunkSize * eip8529.TotalChunks}
	for range 40 {
		lengths = append(lengths, r.IntN(eip8529.MaxChunkSize*eip8529.TotalChunks+1))
	}
	for _, n := range lengths {
		proof := make([]byte, n)
		for i := range proof {
			proof[i] = byte(r.Uint32())
		}
		chunks, tchunks := eip8529.Chunks(proof), woof.ComputeProofChunks(proof)
		for i := range chunks {
			if !bytes.Equal(chunks[i], tchunks[i]) {
				t.Fatalf("a proof of %d bytes: chunk %d is %d bytes, theirs %d", n, i, len(chunks[i]), len(tchunks[i]))
			}
		}
		tree := eip8529.NewTree(&chunks)
		root, troot := tree.Root(), woof.ComputeProofChunksRoot(proof)
		if root != eip8529.Root(troot) || root != eip8529.ProofChunksRoot(proof) {
			t.Fatalf("a proof of %d bytes: root %x, theirs %x", n, root, troot)
		}
		tpieces, troot2 := woof.ProofChunks(proof)
		if troot2 != troot {
			t.Fatalf("a proof of %d bytes: their two roots differ", n)
		}
		for i := range chunks {
			b := tree.Branch(i)
			tc := tpieces[i]
			for k := range b {
				if b[k] != eip8529.Root(tc.InclusionProof[k]) {
					t.Fatalf("a proof of %d bytes: chunk %d's branch differs at depth %d", n, i, k)
				}
			}
			if !woof.VerifyProofChunkInclusionProof(woof.ProofChunk{Index: uint8(i), Chunk: chunks[i], InclusionProof: tc.InclusionProof}, troot) {
				t.Fatalf("a proof of %d bytes: theirs refuse our chunk %d", n, i)
			}
			var tb eip8529.Branch
			for k := range tb {
				tb[k] = eip8529.Root(tc.InclusionProof[k])
			}
			if !eip8529.VerifyBranch(i, tc.Chunk, &tb, root) {
				t.Fatalf("a proof of %d bytes: we refuse their chunk %d", n, i)
			}
		}
		if got, ok := eip8529.Join(&tchunks); !ok || !bytes.Equal(got, proof) {
			t.Fatalf("a proof of %d bytes: ours rebuild %d bytes from their chunks", n, len(got))
		}
		if got, ok := woof.ReconstructProof(&chunks); !ok || !bytes.Equal(got, proof) {
			t.Fatalf("a proof of %d bytes: theirs rebuild %d bytes from our chunks", n, len(got))
		}
	}
}
