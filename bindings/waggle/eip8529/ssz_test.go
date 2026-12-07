package eip8529

import (
	"bytes"
	"encoding/binary"
	"errors"
	"runtime"
	"testing"

	"github.com/golang/snappy"

	"github.com/cskiraly/seacast-go/wire"
)

// TestSizes: EIP-8529's sizes, as gattaca-com/pq-silver's woof.rs has them: an id of 48 bytes, a
// chunk of at most 16,384, a piece of at most 23,276.
func TestSizes(t *testing.T) {
	if IDLen != 48 || MaxChunkSize != 16_384 || MaxPieceLen != 23_276 {
		t.Errorf("IDLen %d, MaxChunkSize %d, MaxPieceLen %d; want 48, 16384, 23276", IDLen, MaxChunkSize, MaxPieceLen)
	}
}

// TestID: an AggregateID is its slot and aggregator, little-endian, then its root. One of another
// length is malformed, a REJECT.
func TestID(t *testing.T) {
	id := AggregateID{Slot: 0x0102, Aggregator: 7, HeaderRoot: Root{0xaa, 31: 0xbb}}
	b := id.Bytes()
	want := append([]byte{2, 1, 0, 0, 0, 0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0, 0xaa}, make([]byte, 30)...)
	want = append(want, 0xbb)
	if !bytes.Equal(b, want) {
		t.Fatalf("id %x, want %x", b, want)
	}
	if got, err := ParseID(b); err != nil || got != id {
		t.Errorf("read back %+v, %v", got, err)
	}
	for _, n := range []int{0, 47, 49} {
		if _, err := ParseID(make([]byte, n)); !errors.Is(err, ErrMalformed) || !errors.Is(err, wire.ErrViolation) {
			t.Errorf("an id of %d bytes: %v, want malformed, a violation", n, err)
		}
	}
}

// TestPiece: woof.rs's known answers. A piece of chunk 9 with no header opens with the offsets 8 and
// 8, the index and the offset 197; with the header "header" it opens with 8, 18 and the list's one
// offset, 4. Each reads back; a list whose first offset is 8 (two headers) doesn't.
func TestPiece(t *testing.T) {
	proof := proofOf(5000)
	chunks := Chunks(proof)
	tree := NewTree(&chunks)
	c := ProofChunk{Index: 9, Chunk: chunks[9], Branch: tree.Branch(9)}
	b := Piece{Chunk: c}.Bytes()
	if !bytes.Equal(b[:13], []byte{8, 0, 0, 0, 8, 0, 0, 0, 9, 197, 0, 0, 0}) {
		t.Errorf("a piece with no header opens %v", b[:13])
	}
	if !bytes.Equal(b[8+chunkFixed:], chunks[9]) {
		t.Error("a piece with no header doesn't end with the chunk")
	}
	p, err := ParsePiece(b)
	if err != nil || p.Header != nil || p.Chunk.Index != 9 || !bytes.Equal(p.Chunk.Chunk, chunks[9]) || p.Chunk.Branch != c.Branch {
		t.Fatalf("read back %+v, %v", p, err)
	}
	if !VerifyBranch(int(p.Chunk.Index), p.Chunk.Chunk, &p.Chunk.Branch, tree.Root()) {
		t.Error("the chunk read back doesn't lead to the root")
	}
	b = Piece{Header: []byte("header"), Chunk: c}.Bytes()
	if !bytes.Equal(b[:12], []byte{8, 0, 0, 0, 18, 0, 0, 0, 4, 0, 0, 0}) {
		t.Errorf("a piece with a header opens %v", b[:12])
	}
	if p, err := ParsePiece(b); err != nil || string(p.Header) != "header" || !bytes.Equal(p.Chunk.Chunk, chunks[9]) {
		t.Errorf("read back %+v, %v", p, err)
	}
	b[8] = 8
	if _, err := ParsePiece(b); !errors.Is(err, ErrMalformed) {
		t.Errorf("a list of two headers: %v, want malformed", err)
	}
	// The read header and chunk can't reach past their own bytes.
	p, _ = ParsePiece(Piece{Header: []byte("header"), Chunk: c}.Bytes())
	_ = append(p.Header, 0xff)
	if p.Chunk.Index != 9 {
		t.Error("appending to the header wrote over the chunk")
	}
}

// TestPieceShape: each limit of the shape, at its edge and past it.
func TestPieceShape(t *testing.T) {
	big := Piece{Header: make([]byte, MaxHeaderSize), Chunk: ProofChunk{Index: 63, Chunk: make([]byte, MaxChunkSize)}}
	if b := big.Bytes(); len(b) != MaxPieceLen {
		t.Errorf("the largest piece is %d bytes, want %d", len(b), MaxPieceLen)
	} else if _, err := ParsePiece(b); err != nil {
		t.Errorf("the largest piece: %v", err)
	}
	ok := Piece{Header: []byte("h"), Chunk: ProofChunk{Index: 1, Chunk: []byte("chunk")}}.Bytes()
	for _, c := range []struct {
		name string
		b    []byte
	}{
		{"a header over the bound", Piece{Header: make([]byte, MaxHeaderSize+1), Chunk: ProofChunk{}}.Bytes()},
		{"a chunk over the bound", Piece{Chunk: ProofChunk{Chunk: make([]byte, MaxChunkSize+1)}}.Bytes()},
		{"no bytes", nil},
		{"the fixed part cut", ok[:7]},
		{"a header list's offset not 8", set(ok, 0, 12)},
		{"the chunk's offset before the list", set(ok, 4, 4)},
		{"the chunk's offset past the end", set(ok, 4, uint32(len(ok)+1))},
		{"a header list of an empty header", set(set(ok, 4, 12), 8, 4)},
		{"a header list whose offset is 0", set(ok, 8, 0)},
		{"a header list of 3 bytes", set(ok, 4, 11)},
		{"a ProofChunk cut", ok[:len(ok)-len("chunk")-1]},
		{"a ProofChunk whose chunk's offset isn't 197", set(ok, 8+5+1, 196)},
	} {
		if _, err := ParsePiece(c.b); !errors.Is(err, ErrMalformed) {
			t.Errorf("%s: %v, want malformed", c.name, err)
		}
	}
	// The index is read as it is: its bound is a check of what arrives.
	if p, err := ParsePiece(Piece{Chunk: ProofChunk{Index: 64}}.Bytes()); err != nil || p.Chunk.Index != 64 {
		t.Errorf("chunk 64: %+v, %v; want it read", p, err)
	}
}

// set is b with the little-endian uint32 at i set to v, in a copy.
func set(b []byte, i int, v uint32) []byte {
	b = bytes.Clone(b)
	binary.LittleEndian.PutUint32(b[i:], v)
	return b
}

// TestPieces: a message's pieces are a piece compressed as a Snappy block, and the limits on them
// are checked before anything is decompressed.
func TestPieces(t *testing.T) {
	p := Piece{Header: []byte("header"), Chunk: ProofChunk{Index: 3, Chunk: proofOf(1000)}}
	got, err := DecodePieces(EncodePieces(p))
	if err != nil || !bytes.Equal(got.Header, p.Header) || !bytes.Equal(got.Chunk.Chunk, p.Chunk.Chunk) || got.Chunk.Index != 3 {
		t.Fatalf("read back %+v, %v", got, err)
	}
	// A Snappy header that says more than max_piece_length: refused without decompressing, here with
	// nothing after the header to decompress.
	over := binary.AppendUvarint(nil, MaxPieceLen+1)
	if _, err := DecodePieces(over); !errors.Is(err, ErrMalformed) {
		t.Errorf("a Snappy header of max_piece_length + 1: %v, want malformed", err)
	}
	// Pieces longer than max_compressed_len of their length.
	long := append(EncodePieces(p), make([]byte, MaxCompressedLen(len(p.Bytes())))...)
	if _, err := DecodePieces(long); !errors.Is(err, ErrMalformed) {
		t.Errorf("pieces over max_compressed_len: %v, want malformed", err)
	}
	if _, err := DecodePieces(nil); !errors.Is(err, ErrMalformed) {
		t.Errorf("no pieces: %v, want malformed", err)
	}
	if _, err := DecodePieces(snappy.Encode(nil, []byte("not a piece"))); !errors.Is(err, ErrMalformed) {
		t.Errorf("a Snappy block that isn't a piece: %v, want malformed", err)
	}
	if MaxMessageLen != MaxCompressedLen(MaxPieceLen)+1024 {
		t.Errorf("MaxMessageLen %d, want max_compressed_len(max_piece_length) + 1024", MaxMessageLen)
	}
	// A Snappy block that decompresses, longer than max_compressed_len of its length: each byte a
	// literal of its own, two bytes for one.
	raw := p.Bytes()
	ones := binary.AppendUvarint(nil, uint64(len(raw)))
	for _, c := range raw {
		ones = append(ones, 0, c) // the tag of a literal of one byte, then the byte
	}
	if d, err := snappy.Decode(nil, ones); err != nil || !bytes.Equal(d, raw) {
		t.Fatalf("the block of one-byte literals doesn't decompress: %v", err)
	}
	if _, err := DecodePieces(ones); !errors.Is(err, ErrMalformed) {
		t.Errorf("a valid block of %d bytes for %d: %v, want malformed", len(ones), len(raw), err)
	}
}

// TestPiecesLengthFirst: a Snappy header that says more than max_piece_length is refused before the
// node allocates what it says.
func TestPiecesLengthFirst(t *testing.T) {
	claim := binary.AppendUvarint(nil, 64<<20)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := DecodePieces(claim)
	runtime.ReadMemStats(&after)
	if !errors.Is(err, ErrMalformed) || after.TotalAlloc-before.TotalAlloc > 1<<20 {
		t.Errorf("a Snappy header of 64 MiB: %v, %d bytes allocated", err, after.TotalAlloc-before.TotalAlloc)
	}
}

// signedHeader is a SignedAggregateHeader of slot and aggregator with root as its proof_chunks_root,
// for a committee of n validators who all attested, and a signature of the right size.
func signedHeader(slot, aggregator uint64, root Root, n int) []byte {
	b := binary.LittleEndian.AppendUint32(nil, signedFixed)
	b = append(b, bytes.Repeat([]byte{0x5a}, SignatureSize)...)
	b = binary.LittleEndian.AppendUint64(b, aggregator)
	b = binary.LittleEndian.AppendUint32(b, headerFixed)
	b = append(b, root[:]...)
	b = binary.LittleEndian.AppendUint32(b, attestationFixed)
	b = binary.LittleEndian.AppendUint64(b, slot)
	b = append(b, make([]byte, dataLen-8)...)
	b = append(b, 1, 0) // committee 0
	bits := make([]byte, n/8+1)
	for i := range n {
		bits[i/8] |= 1 << (i % 8)
	}
	bits[n/8] |= 1 << (n % 8) // the delimiter
	return append(b, bits...)
}

// TestHeader: a header for a committee of 2,048 validators is 2,843 bytes, as EIP-8529 says, and
// reads back; each break of its layout is malformed, a REJECT.
func TestHeader(t *testing.T) {
	root := Root{1, 31: 2}
	b := signedHeader(77, 5, root, 2048)
	if len(b) != 2843 {
		t.Fatalf("a header for 2,048 validators of %d bytes, want 2,843", len(b))
	}
	h, err := ParseHeader(b)
	if err != nil || h.Slot != 77 || h.Aggregator != 5 || h.ProofChunksRoot != root || !bytes.Equal(h.Message, b[signedFixed:]) {
		t.Fatalf("read %+v, %v", h, err)
	}
	if _, err := ParseHeader(signedHeader(1, 1, root, 0)); err != nil {
		t.Errorf("a header with no attester's bit (the bit list only its delimiter): %v; the layout is the client's to judge", err)
	}
	set := func(off int, v uint32) []byte {
		c := bytes.Clone(b)
		binary.LittleEndian.PutUint32(c[off:], v)
		return c
	}
	for _, tc := range []struct {
		name string
		b    []byte
	}{
		{"over MAX_SIGNED_AGGREGATE_HEADER_SIZE", signedHeader(1, 1, root, 8*(MaxHeaderSize-2843+257))},
		{"shorter than its fixed part", b[:signedFixed-1]},
		{"its message elsewhere", set(0, signedFixed+1)},
		{"a message shorter than its fixed part", b[:signedFixed+headerFixed-1]},
		{"its Attestation elsewhere", set(signedFixed+8, headerFixed-1)},
		{"an Attestation shorter than its fixed part", b[:signedFixed+headerFixed+attestationFixed-1]},
		{"its aggregation_bits elsewhere", set(signedFixed+headerFixed, attestationFixed+1)},
		{"no aggregation_bits", b[:signedFixed+headerFixed+attestationFixed]},
		{"aggregation_bits whose last byte is 0", append(bytes.Clone(b), 0)},
	} {
		if _, err := ParseHeader(tc.b); !errors.Is(err, ErrMalformed) {
			t.Errorf("%s (%d bytes): %v, want malformed", tc.name, len(tc.b), err)
		}
	}
	if max := signedHeader(1, 1, root, 8*(MaxHeaderSize-2843+256)); len(max) != MaxHeaderSize {
		t.Errorf("the largest header built is %d bytes, want %d", len(max), MaxHeaderSize)
	} else if _, err := ParseHeader(max); err != nil {
		t.Errorf("a header of MAX_SIGNED_AGGREGATE_HEADER_SIZE bytes: %v", err)
	}
}
