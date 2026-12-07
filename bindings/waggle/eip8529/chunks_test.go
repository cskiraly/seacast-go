package eip8529

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"testing"
)

// proofOf is the proof of n bytes of gattaca-com/pq-silver's woof.rs tests: byte i is
// (i*31 + i/251) mod 256.
func proofOf(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*31 + i/251)
	}
	return b
}

// TestChunks: the chunks are ceil(n/64) bytes until the proof ends, then empty, and together they
// are the proof; Join gives it back. The lengths are woof.rs's known answers.
func TestChunks(t *testing.T) {
	for _, n := range []int{0, 1, 63, 64, 65, 100, 4096, 300_000, MaxProofSize} {
		proof := proofOf(n)
		chunks := Chunks(proof)
		var joined []byte
		for i, c := range chunks {
			if len(c) != ChunkLen(n, i) {
				t.Fatalf("n %d: chunk %d of %d bytes, ChunkLen %d", n, i, len(c), ChunkLen(n, i))
			}
			if len(c) > MaxChunkSize {
				t.Fatalf("n %d: chunk %d of %d bytes, over the bound", n, i, len(c))
			}
			joined = append(joined, c...)
		}
		if !bytes.Equal(joined, proof) {
			t.Errorf("n %d: the chunks don't make the proof", n)
		}
		if got, ok := Join(&chunks); !ok || !bytes.Equal(got, proof) {
			t.Errorf("n %d: Join gave %d bytes, %v", n, len(got), ok)
		}
	}
	for _, c := range []struct{ n, i, want int }{{100, 49, 2}, {100, 50, 0}, {65, 31, 2}, {65, 32, 1}, {65, 33, 0}} {
		if got := ChunkLen(c.n, c.i); got != c.want {
			t.Errorf("ChunkLen(%d, %d) = %d, want %d", c.n, c.i, got, c.want)
		}
	}
	// A chunk's slice can't reach into the next one's bytes.
	proof := proofOf(640)
	chunks := Chunks(proof)
	_ = append(chunks[0], 0xff)
	if proof[10] == 0xff {
		t.Error("appending to chunk 0 wrote over chunk 1")
	}
}

// TestJoinLengths: Join refuses chunks whose lengths compute_proof_chunks gives no proof of their
// total length, and a total over MAX_STARK_PROOF_SIZE. Chunks that are another length's chunking
// join (chunk 49 emptied is a proof of 98 bytes): their branches are what tell them apart.
func TestJoinLengths(t *testing.T) {
	chunks := Chunks(proofOf(100)) // 2 bytes each to chunk 49, then none
	for _, c := range []struct {
		name string
		edit func(*[TotalChunks][]byte)
		join bool
	}{
		{"chunk 0 a byte longer", func(c *[TotalChunks][]byte) { c[0] = append([]byte{1}, c[0]...) }, false},
		{"chunk 48 empty", func(c *[TotalChunks][]byte) { c[48] = nil }, false},
		{"chunk 51 a byte, chunk 50 empty", func(c *[TotalChunks][]byte) { c[51] = []byte{1} }, false},
		{"chunks 49 and 50 swapped", func(c *[TotalChunks][]byte) { c[49], c[50] = c[50], c[49] }, false},
		{"chunk 49 empty: a proof of 98 bytes", func(c *[TotalChunks][]byte) { c[49] = nil }, true},
		{"chunk 50 a byte: a proof of 101 bytes", func(c *[TotalChunks][]byte) { c[50] = []byte{1} }, true},
	} {
		cs := chunks
		c.edit(&cs)
		if _, ok := Join(&cs); ok != c.join {
			t.Errorf("%s: joined %t, want %t", c.name, ok, c.join)
		}
	}
	var big [TotalChunks][]byte
	for i := range big {
		big[i] = make([]byte, MaxChunkSize)
	}
	if _, ok := Join(&big); !ok {
		t.Error("a proof of MAX_STARK_PROOF_SIZE didn't join")
	}
	big[63] = make([]byte, MaxChunkSize+1)
	if _, ok := Join(&big); ok {
		t.Error("a proof over MAX_STARK_PROOF_SIZE joined")
	}
}

// TestRoot: proof_chunks_root against woof.rs's known answers, which Silver computed apart from its
// code (Python's hashlib, pairwise over the 64 leaves).
func TestRoot(t *testing.T) {
	for _, c := range []struct {
		n    int
		root string
	}{
		{0, "35603b6278eb5d320c99eeb68354d448493e1ab9857cb0bddb9f7fa72250a3a8"},
		{100, "fec91ff59477649fd439113123869b5b1e52d3f54dcfd5a068f01eb6123fae15"},
		{300_000, "608e7c9fcc32203e8be37d3a0b185f69f08c3a1c0fe6f895f4564c1f0396c071"},
	} {
		root := ProofChunksRoot(proofOf(c.n))
		if got := hex.EncodeToString(root[:]); got != c.root {
			t.Errorf("n %d: root %s, want %s", c.n, got, c.root)
		}
	}
}

// TestBranch: each chunk's branch leads to the root; another index, chunk, sibling or root doesn't.
func TestBranch(t *testing.T) {
	proof := proofOf(5000)
	chunks := Chunks(proof)
	tree := NewTree(&chunks)
	root := tree.Root()
	for i, c := range chunks {
		b := tree.Branch(i)
		if !VerifyBranch(i, c, &b, root) {
			t.Fatalf("chunk %d's branch doesn't lead to the root", i)
		}
		if VerifyBranch(i^1, c, &b, root) || VerifyBranch(i^32, c, &b, root) {
			t.Errorf("chunk %d's branch leads to the root from index %d or %d", i, i^1, i^32)
		}
		if len(c) > 0 && VerifyBranch(i, c[1:], &b, root) {
			t.Errorf("chunk %d less its first byte passes", i)
		}
		for level := range b {
			bad := b
			bad[level][0] ^= 1
			if VerifyBranch(i, c, &bad, root) {
				t.Errorf("chunk %d passes with sibling %d changed", i, level)
			}
		}
		if VerifyBranch(i, c, &b, Root{}) {
			t.Errorf("chunk %d's branch leads to a zero root", i)
		}
	}
	// is_valid_merkle_branch reads the index's low 6 bits: the bound is the caller's.
	b := tree.Branch(9)
	if !VerifyBranch(9+TotalChunks, chunks[9], &b, root) {
		t.Error("index 73 isn't read as 9")
	}
	if tree.Leaf(9) != Root(sha256.Sum256(chunks[9])) {
		t.Error("leaf 9 isn't chunk 9's SHA-256")
	}
}
