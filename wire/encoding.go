package wire

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/golang/snappy"
)

// SEACAST's message encoding (seacast-bindings.md §1, v0.12.0). An encoded message is one byte
// naming its kind, then the message's SSZ, which the two chunk kinds compress with snappy's block
// format. The libp2p stream binding writes an encoded message after its length (§2.2:
// AppendFrame, ReadFrame), and the Waggle binding carries one in an ObjectPieces (§3). The gossipsub
// binding doesn't use this encoding: it carries the messages in gossipsub's own fields (§4).

// Kind is an encoded message's first byte (§1.1).
type Kind uint8

const (
	KindJoin         Kind = 0x01
	KindGraft        Kind = 0x02
	KindPrune        Kind = 0x03
	KindHave         Kind = 0x04 // a holding or an offer
	KindWant         Kind = 0x05
	KindPayloadChunk Kind = 0x06 // seacast-lite.md §2's Chunk, compressed
	KindCellChunk    Kind = 0x07 // CellChunk, compressed
	KindEvidence     Kind = 0x08 // reserved: no object type defines evidence in this version ([D6])
)

// The sizes the bounds are made of (§1.2, §1.4).
const (
	// DescriptorLen is the payload's SegmentDescriptor, which its chunk carries under design A
	// (seacast-lite.md §1), the design this encoding implements.
	DescriptorLen = 51
	// PayloadContextLen is what the payload's chunk carries before its group: the slot (uint64) and
	// the beacon block root. The core passes it through as Chunk.Context.
	PayloadContextLen = 8 + 32
	MaxProofSteps     = 14        // the payload's proof: List[Bytes32, 14]
	MaxSegmentSize    = 32 * 1024 // the payload's data: ByteList[MAX_SEGMENT_SIZE]
	BytesPerCell      = 2048
	KZGProofLen       = 48
	// HeaderFixedLen is the fixed part of a cell's PartialDataColumnHeader: the commitments'
	// offset, the SignedBeaconBlockHeader (208) and the inclusion proof (4 × 32). Each commitment
	// adds KZGCommitmentLen.
	HeaderFixedLen     = 4 + 208 + 4*32
	KZGCommitmentLen   = 48
	MaxBlobCommitments = 4096 // MAX_BLOB_COMMITMENTS_PER_BLOCK

	joinLen      = 1 + 4 + 1 + 8 + 1 + 2
	graftLen     = 1 + 2 + 2 + 1 + 1
	pruneLen     = 1 + 2 + 2 + 1
	haveFixed    = GroupIDLen + 1 + 4
	wantFixed    = GroupIDLen + 1 + 1 + 4
	payloadFixed = PayloadContextLen + 32 + DescriptorLen + 4 + 4 + 4
	cellFixed    = GroupIDLen + 4 + BytesPerCell + KZGProofLen + 4
	maxHeaderLen = HeaderFixedLen + MaxBlobCommitments*KZGCommitmentLen
	maxCellBody  = cellFixed + 4 + maxHeaderLen
)

// MaxBody is a kind's bound on its body, uncompressed (§1.4): 17, 7 and 6 for JOIN, GRAFT and
// PRUNE, 1 064 and 1 065 for HAVE and WANT, 33 351 for the payload's chunk under design A and
// 199 091 for a cell's. It is 0 for a kind with no body defined.
func MaxBody(k Kind) int {
	switch k {
	case KindJoin:
		return joinLen
	case KindGraft:
		return graftLen
	case KindPrune:
		return pruneLen
	case KindHave:
		return haveFixed + MaxHaveBytes
	case KindWant:
		return wantFixed + MaxHaveBytes
	case KindPayloadChunk:
		return payloadFixed + MaxProofSteps*32 + MaxSegmentSize
	case KindCellChunk:
		return maxCellBody
	}
	return 0
}

func compressed(k Kind) bool { return k == KindPayloadChunk || k == KindCellChunk }

// maxWireBody is a kind's bound on its body as written: a chunk kind's may be its bound's snappy
// worst case, 32 + n + n/6 (§1.4).
func maxWireBody(k Kind) int {
	n := MaxBody(k)
	if compressed(k) {
		return 32 + n + n/6
	}
	return n
}

// MaxFrameLen is the longest len(kind || body) that a known kind allows: a cell's, at its snappy
// worst case (maxWireBody). A frame of an unknown kind is held to it too (§1.1, §1.4).
const MaxFrameLen = 1 + 32 + maxCellBody + maxCellBody/6

var (
	// ErrUnknownKind is a message of a kind this version doesn't define, or of the reserved
	// EVIDENCE: it is skipped without penalty (§1.1).
	ErrUnknownKind = errors.New("seacast: unknown kind")
	// ErrViolation is a body that doesn't decode, one over its kind's bound, or a frame that can't
	// fit its kind's bound: the sender is penalised and the stream closed (§1.1).
	ErrViolation = errors.New("seacast: violation")
)

func violation(format string, a ...any) error {
	return fmt.Errorf("%w: %s", ErrViolation, fmt.Sprintf(format, a...))
}

// The flags' bits (§1.2's Bitvector[8], bit 0 the least significant). The others are zero when
// sent and ignored when read.
const (
	haveOffer    = 1 << 0
	haveClaimAll = 1 << 1
	haveComplete = 1 << 2
	wantStanding = 1 << 0
	wantProbe    = 1 << 1
)

// Encode is m's encoded message, kind || body (§1.1). It fails for a message the encoding can't
// carry: EVIDENCE, an enum out of range, a field past its type's bound, or a chunk of an object
// type that has no chunk kind.
func Encode(m Message) ([]byte, error) { return AppendEncoded(nil, m) }

// AppendEncoded appends m's encoded message to dst.
func AppendEncoded(dst []byte, m Message) ([]byte, error) {
	switch m := m.(type) {
	case Join:
		if m.Interest > InterestDeclared || m.Duty > DutyForward {
			return dst, fmt.Errorf("seacast: JOIN's interest %d or duty %d out of range", m.Interest, m.Duty)
		}
		dst = append(dst, byte(KindJoin), byte(m.ObjectType))
		dst = append(dst, m.ForkDigest[:]...)
		dst = append(dst, byte(m.Interest))
		dst = binary.LittleEndian.AppendUint64(dst, m.CustodyCount)
		dst = append(dst, byte(m.Duty))
		return binary.LittleEndian.AppendUint16(dst, m.Colours), nil
	case Graft:
		if m.Direction > DirectionBoth {
			return dst, fmt.Errorf("seacast: GRAFT's direction %d out of range", m.Direction)
		}
		dst = appendRelation(append(dst, byte(KindGraft)), m.ObjectType, m.Family, m.Colour, m.Direction)
		return append(dst, boolByte(m.Answer)), nil
	case Prune:
		if m.Direction > DirectionBoth {
			return dst, fmt.Errorf("seacast: PRUNE's direction %d out of range", m.Direction)
		}
		return appendRelation(append(dst, byte(KindPrune)), m.ObjectType, m.Family, m.Colour, m.Direction), nil
	case Have:
		bits := m.Bits.Trim()
		if !m.Group.Valid() || len(bits) > MaxHaveBytes {
			return dst, errors.New("seacast: HAVE's group or bitmap out of bounds")
		}
		var f byte
		if m.Offer {
			f |= haveOffer
		}
		if m.ClaimAll {
			f |= haveClaimAll
		}
		if m.Complete {
			f |= haveComplete
		}
		dst = append(append(dst, byte(KindHave)), m.Group...)
		dst = binary.LittleEndian.AppendUint32(append(dst, f), haveFixed)
		return append(dst, bits...), nil
	case Want:
		bits := m.Bits.Trim()
		if !m.Group.Valid() || len(bits) > MaxHaveBytes {
			return dst, errors.New("seacast: WANT's group or bitmap out of bounds")
		}
		var f byte
		if m.Standing {
			f |= wantStanding
		}
		if m.Probe {
			f |= wantProbe
		}
		dst = append(append(dst, byte(KindWant)), m.Group...)
		dst = binary.LittleEndian.AppendUint32(append(dst, f, m.Hops), wantFixed)
		return append(dst, bits...), nil
	case Chunk:
		k, ssz, err := chunkSSZ(m)
		if err != nil {
			return dst, err
		}
		return append(append(dst, byte(k)), snappy.Encode(nil, ssz)...), nil
	case Evidence:
		return dst, errors.New("seacast: EVIDENCE has no encoding in this version ([D6])")
	}
	return dst, fmt.Errorf("seacast: %T is not a message", m)
}

func appendRelation(dst []byte, t TypeID, f FamilyID, c Colour, d Direction) []byte {
	dst = binary.LittleEndian.AppendUint16(append(dst, byte(t)), uint16(f))
	return append(binary.LittleEndian.AppendUint16(dst, uint16(c)), byte(d))
}

func boolByte(b bool) byte {
	if b {
		return 1
	}
	return 0
}

// chunkSSZ is a chunk's kind and its SSZ, uncompressed.
//   - The payload's (0x06) is seacast-lite.md §2's Chunk under design A: Context (the slot and the
//     beacon block root), the group's key, Header (the descriptor), the index, the proof (Proof,
//     its steps of 32 bytes in order) and Data. Its group is GroupId(0, key, 0) (§1.2).
//   - A cell's (0x07) is CellChunk: the group, the index, the cell (Data), the KZG proof (Proof),
//     and the header list: empty, or Header, one PartialDataColumnHeader's SSZ.
func chunkSSZ(c Chunk) (Kind, []byte, error) {
	if !c.Group.Valid() {
		return 0, nil, errors.New("seacast: a chunk's group is not a GroupId")
	}
	switch c.Group.Type() {
	case TypePayload:
		switch {
		case c.Group.Index() != 0:
			return 0, nil, errors.New("seacast: the payload's group has index 0")
		case len(c.Context) != PayloadContextLen || len(c.Header) != DescriptorLen:
			return 0, nil, errors.New("seacast: the payload's chunk needs its slot, block root and descriptor")
		case len(c.Proof)%32 != 0 || len(c.Proof) > MaxProofSteps*32 || len(c.Data) > MaxSegmentSize:
			return 0, nil, errors.New("seacast: the payload's proof or data out of bounds")
		}
		key := c.Group.Key()
		b := make([]byte, 0, payloadFixed+len(c.Proof)+len(c.Data))
		b = append(append(append(b, c.Context...), key[:]...), c.Header...)
		b = binary.LittleEndian.AppendUint32(b, c.Index)
		b = binary.LittleEndian.AppendUint32(b, payloadFixed)
		b = binary.LittleEndian.AppendUint32(b, uint32(payloadFixed+len(c.Proof)))
		return KindPayloadChunk, append(append(b, c.Proof...), c.Data...), nil
	case TypeColumn, TypeRow:
		switch {
		case len(c.Data) != BytesPerCell || len(c.Proof) != KZGProofLen:
			return 0, nil, errors.New("seacast: a cell is 2 048 bytes and its proof 48")
		case len(c.Header) > 0 && !validHeader(c.Header):
			return 0, nil, errors.New("seacast: a cell's header is not a PartialDataColumnHeader")
		}
		b := make([]byte, 0, cellFixed+4+len(c.Header))
		b = binary.LittleEndian.AppendUint32(append(b, c.Group...), c.Index)
		b = append(append(b, c.Data...), c.Proof...)
		b = binary.LittleEndian.AppendUint32(b, cellFixed)
		if len(c.Header) > 0 {
			b = append(binary.LittleEndian.AppendUint32(b, 4), c.Header...)
		}
		return KindCellChunk, b, nil
	}
	return 0, nil, fmt.Errorf("seacast: object type %d has no chunk kind", c.Group.Type())
}

// validHeader says whether h has a PartialDataColumnHeader's shape: the fixed part, with the
// commitments' offset at its end, then whole commitments, at most MaxBlobCommitments. Its
// contents are the object type's to check.
func validHeader(h []byte) bool {
	if len(h) < HeaderFixedLen || binary.LittleEndian.Uint32(h) != HeaderFixedLen {
		return false
	}
	n := len(h) - HeaderFixedLen
	return n%KZGCommitmentLen == 0 && n/KZGCommitmentLen <= MaxBlobCommitments
}

// Decode reads one encoded message, kind || body.
func Decode(b []byte) (Message, error) {
	if len(b) == 0 {
		return nil, violation("an encoded message without its kind")
	}
	return DecodeBody(Kind(b[0]), b[1:])
}

// DecodeBody reads the body of a message of kind k, as written (a chunk's compressed). The message
// keeps no reference to body. An unknown kind and EVIDENCE give ErrUnknownKind; a body that doesn't
// decode, or is over its kind's bound, gives ErrViolation. Reserved flag bits are ignored. A TypeID
// is not checked here: a message naming a type the node doesn't run is ignored where it is handled.
func DecodeBody(k Kind, body []byte) (Message, error) {
	if MaxBody(k) == 0 {
		return nil, ErrUnknownKind
	}
	if len(body) > maxWireBody(k) {
		return nil, violation("kind %#x: body of %d bytes over %d", k, len(body), maxWireBody(k))
	}
	switch k {
	case KindJoin:
		if len(body) != joinLen {
			return nil, violation("JOIN of %d bytes", len(body))
		}
		j := Join{ObjectType: TypeID(body[0]), Interest: Interest(body[5]),
			CustodyCount: binary.LittleEndian.Uint64(body[6:]), Duty: Duty(body[14]),
			Colours: binary.LittleEndian.Uint16(body[15:])}
		copy(j.ForkDigest[:], body[1:5])
		if j.Interest > InterestDeclared || j.Duty > DutyForward {
			return nil, violation("JOIN's interest %d or duty %d", j.Interest, j.Duty)
		}
		return j, nil
	case KindGraft, KindPrune:
		want := pruneLen
		if k == KindGraft {
			want = graftLen
		}
		if len(body) != want {
			return nil, violation("kind %#x of %d bytes", k, len(body))
		}
		t, f, c, d := TypeID(body[0]), FamilyID(binary.LittleEndian.Uint16(body[1:])),
			Colour(binary.LittleEndian.Uint16(body[3:])), Direction(body[5])
		if d > DirectionBoth {
			return nil, violation("direction %d", d)
		}
		if k == KindPrune {
			return Prune{ObjectType: t, Family: f, Colour: c, Direction: d}, nil
		}
		if body[6] > 1 {
			return nil, violation("GRAFT's answer %d is not a boolean", body[6])
		}
		return Graft{ObjectType: t, Family: f, Colour: c, Direction: d, Answer: body[6] == 1}, nil
	case KindHave:
		if len(body) < haveFixed || binary.LittleEndian.Uint32(body[GroupIDLen+1:]) != haveFixed {
			return nil, violation("HAVE's fixed part")
		}
		f := body[GroupIDLen]
		return Have{Group: GroupID(body[:GroupIDLen]), Bits: Bits(clone(body[haveFixed:])),
			Offer: f&haveOffer != 0, ClaimAll: f&haveClaimAll != 0, Complete: f&haveComplete != 0}, nil
	case KindWant:
		if len(body) < wantFixed || binary.LittleEndian.Uint32(body[GroupIDLen+2:]) != wantFixed {
			return nil, violation("WANT's fixed part")
		}
		f := body[GroupIDLen]
		return Want{Group: GroupID(body[:GroupIDLen]), Bits: Bits(clone(body[wantFixed:])),
			Standing: f&wantStanding != 0, Probe: f&wantProbe != 0, Hops: body[GroupIDLen+1]}, nil
	}
	// A chunk: the decompressed length is checked against the bound before decompressing (§1.3).
	n, err := snappy.DecodedLen(body)
	if err != nil {
		return nil, violation("kind %#x: %v", k, err)
	}
	if n > MaxBody(k) {
		return nil, violation("kind %#x: decompresses to %d bytes, over %d", k, n, MaxBody(k))
	}
	ssz, err := snappy.Decode(nil, body)
	if err != nil {
		return nil, violation("kind %#x: %v", k, err)
	}
	if k == KindPayloadChunk {
		return payloadChunkOf(ssz)
	}
	return cellChunkOf(ssz)
}

func clone(b []byte) []byte { return append([]byte(nil), b...) }

func payloadChunkOf(b []byte) (Message, error) {
	if len(b) < payloadFixed {
		return nil, violation("the payload's chunk of %d bytes", len(b))
	}
	po := binary.LittleEndian.Uint32(b[payloadFixed-8:])
	do := binary.LittleEndian.Uint32(b[payloadFixed-4:])
	switch {
	case po != payloadFixed || do < po || uint64(do) > uint64(len(b)):
		return nil, violation("the payload's chunk: offsets %d, %d", po, do)
	case (do-po)%32 != 0 || (do-po)/32 > MaxProofSteps:
		return nil, violation("the payload's chunk: a proof of %d bytes", do-po)
	case len(b)-int(do) > MaxSegmentSize:
		return nil, violation("the payload's chunk: %d bytes of data", len(b)-int(do))
	}
	var key [32]byte
	copy(key[:], b[PayloadContextLen:])
	return Chunk{
		Group:   NewGroupID(TypePayload, key, 0),
		Index:   binary.LittleEndian.Uint32(b[PayloadContextLen+32+DescriptorLen:]),
		Context: clone(b[:PayloadContextLen]),
		Header:  clone(b[PayloadContextLen+32 : PayloadContextLen+32+DescriptorLen]),
		Proof:   clone(b[po:do]),
		Data:    clone(b[do:]),
	}, nil
}

func cellChunkOf(b []byte) (Message, error) {
	if len(b) < cellFixed || binary.LittleEndian.Uint32(b[cellFixed-4:]) != cellFixed {
		return nil, violation("a cell's chunk: its fixed part")
	}
	c := Chunk{
		Group: GroupID(b[:GroupIDLen]),
		Index: binary.LittleEndian.Uint32(b[GroupIDLen:]),
		Data:  clone(b[GroupIDLen+4 : GroupIDLen+4+BytesPerCell]),
		Proof: clone(b[GroupIDLen+4+BytesPerCell : cellFixed-4]),
	}
	if h := b[cellFixed:]; len(h) > 0 { // a list of one: its element's offset, then the element
		if len(h) < 4 || binary.LittleEndian.Uint32(h) != 4 || !validHeader(h[4:]) {
			return nil, violation("a cell's header list")
		}
		c.Header = clone(h[4:])
	}
	return c, nil
}

// AppendFrame appends m's frame on the libp2p stream binding's stream (§2.2):
// uvarint(len(kind || body)) || kind || body.
func AppendFrame(dst []byte, m Message) ([]byte, error) {
	enc, err := Encode(m)
	if err != nil {
		return dst, err
	}
	return append(binary.AppendUvarint(dst, uint64(len(enc))), enc...), nil
}

// ReadFrame reads one frame from the stream (§2.2) and returns its kind and its body as written.
// It refuses a frame that can't fit its kind's bound before reading the body, and holds a frame of
// an unknown kind to MaxFrameLen, reading past it so that the next frame can be read. The error is
// ErrViolation for a frame refused, and the reader's for a stream that ends: io.EOF before a frame
// starts, io.ErrUnexpectedEOF inside one.
func ReadFrame(r *bufio.Reader) (Kind, []byte, error) {
	n, err := readUvarint(r)
	if err != nil {
		return 0, nil, err
	}
	if n == 0 || n > uint64(MaxFrameLen) {
		return 0, nil, violation("a frame of %d bytes", n)
	}
	kb, err := r.ReadByte()
	if err != nil {
		return 0, nil, eofInside(err)
	}
	k := Kind(kb)
	if MaxBody(k) != 0 && n-1 > uint64(maxWireBody(k)) {
		return 0, nil, violation("kind %#x: a frame of %d bytes", k, n)
	}
	body := make([]byte, n-1)
	if _, err := io.ReadFull(r, body); err != nil {
		return 0, nil, eofInside(err)
	}
	return k, body, nil
}

func eofInside(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

// readUvarint reads libp2p's unsigned varint, which is minimal: a last byte of zero after
// another is not one. A frame's length takes at most 3 bytes (§2.2), so anything longer is refused.
func readUvarint(r *bufio.Reader) (uint64, error) {
	var x uint64
	for i := 0; ; i++ {
		b, err := r.ReadByte()
		if err != nil {
			if i > 0 {
				return 0, eofInside(err)
			}
			return 0, err
		}
		x |= uint64(b&0x7f) << (7 * i)
		if b >= 0x80 && i == 2 {
			return 0, violation("a frame's length of more than 3 bytes") // decided without a fourth
		}
		if b < 0x80 {
			if b == 0 && i > 0 {
				return 0, violation("a frame's length not minimally encoded")
			}
			return x, nil
		}
	}
}

// ChunkID is a chunk's id on a binding with no topics (§1.2's chunk_id, seacast.md §3): 59 bytes.
//   - The payload's chunk: its GroupId, its index (uint32, little-endian), and the first 20 bytes of
//     SHA-256 over its SSZ, uncompressed.
//   - A cell: the GroupId of its column, its row as the index, and the first 20 bytes of SHA-256 over
//     the cell and its proof, so that a cell has one id whichever group carries it, with or
//     without a header.
func ChunkID(c Chunk) (string, error) {
	k, ssz, err := chunkSSZ(c)
	if err != nil {
		return "", err
	}
	g, row := c.Group, c.Index
	var h [sha256.Size]byte
	if k == KindPayloadChunk {
		h = sha256.Sum256(ssz)
	} else {
		var ok bool
		if g, row, ok = IDCell(g, row); !ok {
			return "", errors.New("seacast: a cell's column past a GroupId's index")
		}
		h = sha256.Sum256(append(clone(c.Data), c.Proof...))
	}
	id := binary.LittleEndian.AppendUint32([]byte(g), row)
	return string(append(id, h[:20]...)), nil
}

// IDCell is the cell that names index i of g in its chunk's id (ChunkID): its own, but a row's cell
// is named in its column, whose GroupId is the cell's index in the row and whose index is the row's.
// A row's copy of a cell and its column's twin so share one id cell. ok is false for a row's index
// past a GroupId's.
func IDCell(g GroupID, i uint32) (GroupID, uint32, bool) {
	if g.Type() != TypeRow {
		return g, i, true
	}
	if i > 0xffff {
		return "", 0, false
	}
	return NewGroupID(TypeColumn, g.Key(), uint16(i)), uint32(g.Index()), true
}
