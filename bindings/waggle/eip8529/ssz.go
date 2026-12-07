package eip8529

import (
	"encoding/binary"
	"fmt"

	"github.com/golang/snappy"

	"github.com/cskiraly/seacast-go/wire"
)

const (
	// IDLen is the length of an AggregateID, SSZ serialized: a message's objectID.
	IDLen = 8 + 8 + 32
	// MaxHeaderSize is MAX_SIGNED_AGGREGATE_HEADER_SIZE.
	MaxHeaderSize = 6683
	// chunkFixed is ProofChunk's fixed part: its index, the offset of its chunk, and its branch.
	chunkFixed = 1 + 4 + 32*Depth
	// pieceFixed is AggregatePiece's fixed part: the offsets of its two fields.
	pieceFixed = 4 + 4
	// MaxPieceLen is max_piece_length: an AggregatePiece with a header of MaxHeaderSize bytes and a
	// chunk of MaxChunkSize bytes.
	MaxPieceLen = pieceFixed + 4 + MaxHeaderSize + chunkFixed + MaxChunkSize
)

// ErrMalformed is a message whose objectID or pieces don't have the shape EIP-8529 gives them, or
// exceed its limits: the EIP's malformed message, a REJECT (wire.ErrViolation).
var ErrMalformed = fmt.Errorf("%w: eip8529: malformed", wire.ErrViolation)

// AggregateID is a message's objectID: the aggregate's slot (aggregate.data.slot), its aggregator,
// and the hash_tree_root of its AggregateHeader.
type AggregateID struct {
	Slot       uint64
	Aggregator uint64
	HeaderRoot Root
}

// Bytes is id, SSZ serialized.
func (id AggregateID) Bytes() []byte {
	b := make([]byte, IDLen)
	binary.LittleEndian.PutUint64(b, id.Slot)
	binary.LittleEndian.PutUint64(b[8:], id.Aggregator)
	copy(b[16:], id.HeaderRoot[:])
	return b
}

// ParseID reads an AggregateID.
func ParseID(b []byte) (AggregateID, error) {
	if len(b) != IDLen {
		return AggregateID{}, fmt.Errorf("%w: an objectID of %d bytes", ErrMalformed, len(b))
	}
	id := AggregateID{Slot: binary.LittleEndian.Uint64(b), Aggregator: binary.LittleEndian.Uint64(b[8:])}
	copy(id.HeaderRoot[:], b[16:])
	return id, nil
}

// ProofChunk is a chunk of the proof with its index and chunk_inclusion_proof. The index is as read:
// its bound is a check of what arrives, not of the shape.
type ProofChunk struct {
	Index  uint8
	Chunk  []byte
	Branch Branch
}

// Piece is an AggregatePiece: a chunk, and the aggregate's SignedAggregateHeader in its SSZ form, or
// none.
type Piece struct {
	Header []byte
	Chunk  ProofChunk
}

// Bytes is p, SSZ serialized: the offsets of the header list and of the chunk, the list (the offset
// of its one element, then the header), and the chunk (its index, the offset of its bytes, its
// branch, its bytes).
func (p Piece) Bytes() []byte {
	list := 0
	if len(p.Header) != 0 {
		list = 4 + len(p.Header)
	}
	b := make([]byte, 0, pieceFixed+list+chunkFixed+len(p.Chunk.Chunk))
	b = binary.LittleEndian.AppendUint32(b, pieceFixed)
	b = binary.LittleEndian.AppendUint32(b, uint32(pieceFixed+list))
	if list != 0 {
		b = binary.LittleEndian.AppendUint32(b, 4)
		b = append(b, p.Header...)
	}
	return p.Chunk.append(b)
}

// Bytes is c, SSZ serialized: its index, the offset of its bytes, its branch, its bytes. It is a
// chunk's data in the node's store.
func (c ProofChunk) Bytes() []byte { return c.append(make([]byte, 0, chunkFixed+len(c.Chunk))) }

func (c ProofChunk) append(b []byte) []byte {
	b = append(b, c.Index)
	b = binary.LittleEndian.AppendUint32(b, chunkFixed)
	for _, s := range c.Branch {
		b = append(b, s[:]...)
	}
	return append(b, c.Chunk...)
}

// ParseChunk reads a ProofChunk with a chunk of at most MaxChunkSize bytes, which shares b's bytes.
func ParseChunk(b []byte) (ProofChunk, error) {
	if len(b) < chunkFixed || binary.LittleEndian.Uint32(b[1:]) != chunkFixed {
		return ProofChunk{}, fmt.Errorf("%w: a ProofChunk whose chunk isn't where its fixed part ends", ErrMalformed)
	}
	if len(b)-chunkFixed > MaxChunkSize {
		return ProofChunk{}, fmt.Errorf("%w: a ProofChunk with a chunk of %d bytes", ErrMalformed, len(b)-chunkFixed)
	}
	c := ProofChunk{Index: b[0], Chunk: b[chunkFixed:len(b):len(b)]}
	for i := range c.Branch {
		copy(c.Branch[i][:], b[5+32*i:])
	}
	return c, nil
}

// ParsePiece reads an AggregatePiece: a header list of at most one header, of at most MaxHeaderSize
// bytes, and a chunk of at most MaxChunkSize bytes. The header and the chunk share b's bytes.
func ParsePiece(b []byte) (Piece, error) {
	malformed := func(what string) (Piece, error) {
		return Piece{}, fmt.Errorf("%w: an AggregatePiece with %s", ErrMalformed, what)
	}
	if len(b) < pieceFixed || binary.LittleEndian.Uint32(b) != pieceFixed {
		return malformed("no header list where its fixed part ends")
	}
	chunkAt := binary.LittleEndian.Uint32(b[4:])
	if chunkAt < pieceFixed || uint64(chunkAt) > uint64(len(b)) {
		return malformed("its chunk's offset out of bounds")
	}
	var p Piece
	switch list := b[pieceFixed:chunkAt]; {
	case len(list) == 0:
	case len(list) < 4 || binary.LittleEndian.Uint32(list) != 4:
		return malformed("a header list that isn't one header") // the first offset counts the elements
	case len(list) == 4 || len(list)-4 > MaxHeaderSize:
		return malformed(fmt.Sprintf("a header of %d bytes", len(list)-4))
	default:
		p.Header = list[4:len(list):len(list)]
	}
	c, err := ParseChunk(b[chunkAt:])
	if err != nil {
		return Piece{}, err
	}
	p.Chunk = c
	return p, nil
}

const (
	// SignatureSize is XMSS_SIGNATURE_SIZE: a leanXMSS signature is a ByteVector of it, fixed in
	// size, so a container holds it with no offset.
	SignatureSize = 2404
	// committeeBitsLen is a CommitteeBits, a Bitvector[MAX_COMMITTEES_PER_SLOT_PQ] of 16 bits.
	committeeBitsLen = 16 / 8
	// dataLen is an AttestationData: slot, index, beacon_block_root, source and target.
	dataLen = 8 + 8 + 32 + 40 + 40
	// signedFixed is SignedAggregateHeader's fixed part: the offset of its message, its signature.
	signedFixed = 4 + SignatureSize
	// headerFixed is AggregateHeader's: aggregator_index, the offset of aggregate, proof_chunks_root.
	headerFixed = 8 + 4 + 32
	// attestationFixed is Attestation's: the offset of aggregation_bits, data, committee_bits.
	attestationFixed = 4 + dataLen + committeeBitsLen
)

// Header is a SignedAggregateHeader as ParseHeader reads it.
type Header struct {
	// Message is its AggregateHeader, SSZ serialized: what Checks.HeaderRoot hashes. It shares the
	// bytes ParseHeader read.
	Message         []byte
	Slot            uint64 // aggregate.data.slot
	Aggregator      uint64 // aggregator_index
	ProofChunksRoot Root   // proof_chunks_root
}

// ParseHeader reads a SignedAggregateHeader of at most MaxHeaderSize bytes: the offset of its
// AggregateHeader, the signature, then the AggregateHeader (aggregator_index, the offset of its
// Attestation, proof_chunks_root, the Attestation). The Attestation is the PQ fork's progressive
// container, written as a container of its active fields: the offset of aggregation_bits, the
// AttestationData, committee_bits, then aggregation_bits, a bit list that ends with its delimiter.
func ParseHeader(signed []byte) (Header, error) {
	malformed := func(what string) (Header, error) {
		return Header{}, fmt.Errorf("%w: a SignedAggregateHeader with %s", ErrMalformed, what)
	}
	switch {
	case len(signed) > MaxHeaderSize:
		return malformed(fmt.Sprintf("%d bytes", len(signed)))
	case len(signed) < signedFixed || binary.LittleEndian.Uint32(signed) != signedFixed:
		return malformed("no AggregateHeader where its fixed part ends")
	}
	m := signed[signedFixed:len(signed):len(signed)]
	if len(m) < headerFixed || binary.LittleEndian.Uint32(m[8:]) != headerFixed {
		return malformed("no Attestation where the AggregateHeader's fixed part ends")
	}
	a := m[headerFixed:]
	if len(a) < attestationFixed || binary.LittleEndian.Uint32(a) != attestationFixed {
		return malformed("no aggregation_bits where the Attestation's fixed part ends")
	}
	if bits := a[attestationFixed:]; len(bits) == 0 || bits[len(bits)-1] == 0 {
		return malformed("aggregation_bits without the delimiter bit")
	}
	h := Header{Message: m, Aggregator: binary.LittleEndian.Uint64(m), Slot: binary.LittleEndian.Uint64(a[4:])}
	copy(h.ProofChunksRoot[:], m[12:])
	return h, nil
}

// MaxCompressedLen is max_compressed_len, gossipsub's worst case of Snappy compression of n bytes.
func MaxCompressedLen(n int) int { return 32 + n + n/6 }

// MaxMessageLen is the limit of an encoded Waggle message on the topic, its framing included.
const MaxMessageLen = 32 + MaxPieceLen + MaxPieceLen/6 + 1024

// EncodePieces is a message's pieces: p, SSZ serialized and compressed as a Snappy block.
func EncodePieces(p Piece) []byte { return snappy.Encode(nil, p.Bytes()) }

// DecodePieces reads a message's pieces. The uncompressed length in the Snappy header is checked
// against MaxPieceLen before anything is decompressed, and the pieces' length against
// MaxCompressedLen of it.
func DecodePieces(b []byte) (Piece, error) {
	n, err := snappy.DecodedLen(b)
	switch {
	case err != nil:
		return Piece{}, fmt.Errorf("%w: pieces with no Snappy header: %v", ErrMalformed, err)
	case n > MaxPieceLen:
		return Piece{}, fmt.Errorf("%w: pieces of %d bytes uncompressed, over max_piece_length", ErrMalformed, n)
	case len(b) > MaxCompressedLen(n):
		return Piece{}, fmt.Errorf("%w: pieces of %d bytes for %d uncompressed", ErrMalformed, len(b), n)
	}
	raw, err := snappy.Decode(make([]byte, n), b)
	if err != nil {
		return Piece{}, fmt.Errorf("%w: pieces that don't decompress: %v", ErrMalformed, err)
	}
	return ParsePiece(raw)
}
