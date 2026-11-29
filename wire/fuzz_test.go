package wire_test

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/golang/snappy"

	"github.com/cskiraly/seacast-go/wire"
)

// seeds is one message of each kind the node sends.
func seeds() []wire.Message {
	g := wire.NewGroupID(wire.TypePayload, [32]byte{0x5e}, 0)
	var bits wire.Bits
	bits.Set(0)
	bits.Set(9)
	return []wire.Message{
		wire.Join{ObjectType: wire.TypePayload, ForkDigest: [4]byte{1, 2, 3, 4}, Duty: wire.DutyForward, Colours: 1},
		wire.Graft{ObjectType: wire.TypePayload, Family: 3, Colour: 1, Direction: wire.DirectionBoth, Answer: true},
		wire.Prune{ObjectType: wire.TypePayload, Family: 3, Direction: wire.DirectionIn},
		wire.Have{Group: g, Bits: bits, Offer: true},
		wire.Want{Group: g, Bits: bits, Standing: true, Hops: 2},
		wire.Chunk{Group: g, Index: 1, Context: make([]byte, wire.PayloadContextLen),
			Header: make([]byte, wire.DescriptorLen), Data: []byte("a chunk's data")},
		cell(),
	}
}

// cell is a column's cell chunk, with no header.
func cell() wire.Chunk {
	return wire.Chunk{Group: wire.NewGroupID(wire.TypeColumn, [32]byte{0xce}, 3), Index: 1,
		Data: make([]byte, wire.BytesPerCell), Proof: make([]byte, wire.KZGProofLen)}
}

// payloadNamedCell is the body of a cell chunk whose group names the payload type, which has no
// cells.
func payloadNamedCell(t testing.TB) []byte {
	enc, err := wire.Encode(cell())
	if err != nil {
		t.Fatal(err)
	}
	ssz, err := snappy.Decode(nil, enc[1:])
	if err != nil {
		t.Fatal(err)
	}
	ssz[0] = byte(wire.TypePayload)
	return snappy.Encode(nil, ssz)
}

// FuzzDecode checks that Decode never panics, and that an encoding is a fixed point after one
// round: whatever Decode takes, Encode takes back, and decoding and encoding that again gives the
// same bytes.
func FuzzDecode(f *testing.F) {
	for _, m := range seeds() {
		b, err := wire.Encode(m)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Add([]byte{0x09, 0x01})                  // an unknown kind
	f.Add([]byte{byte(wire.KindHave), 0x00})   // a body too short
	f.Add([]byte{byte(wire.KindPayloadChunk)}) // a chunk with no body
	f.Add(append([]byte{byte(wire.KindCellChunk)}, payloadNamedCell(f)...))
	f.Fuzz(func(t *testing.T, b []byte) {
		m, err := wire.Decode(b)
		if err != nil {
			if !errors.Is(err, wire.ErrViolation) && !errors.Is(err, wire.ErrUnknownKind) {
				t.Fatalf("an error of no class: %v", err)
			}
			return
		}
		once, err := wire.Encode(m)
		if err != nil {
			t.Fatalf("decoded %T, which does not encode: %v", m, err)
		}
		m2, err := wire.Decode(once)
		if err != nil {
			t.Fatalf("its encoding does not decode: %v", err)
		}
		twice, err := wire.Encode(m2)
		if err != nil || !bytes.Equal(once, twice) {
			t.Fatalf("not a fixed point: %x, then %x (%v)", once, twice, err)
		}
	})
}

// FuzzReadFrame checks that ReadFrame never panics, and that every frame it takes is within
// MaxFrameLen, with the frame's bytes after the kind as its body.
func FuzzReadFrame(f *testing.F) {
	for _, m := range seeds() {
		b, err := wire.AppendFrame(nil, m)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Add([]byte{0x80, 0x80, 0x80})                                     // a length too long
	f.Add([]byte{0x81, 0x00, 0x09})                                     // a length not minimal
	f.Add(append(binary.AppendUvarint(nil, wire.MaxFrameLen+1), 0x09))  // over MaxFrameLen
	f.Add(append(binary.AppendUvarint(nil, 4), 0x09, 0x01, 0x02, 0x03)) // an unknown kind
	f.Fuzz(func(t *testing.T, b []byte) {
		k, body, err := wire.ReadFrame(bufio.NewReader(bytes.NewReader(b)))
		if err != nil {
			return
		}
		n, w := binary.Uvarint(b)
		if w <= 0 || n > wire.MaxFrameLen || n != uint64(1+len(body)) {
			t.Fatalf("a frame of %d bytes (prefix %d bytes) taken, body %d bytes", n, w, len(body))
		}
		if b[w] != byte(k) || !bytes.Equal(b[w+1:w+int(n)], body) {
			t.Fatalf("kind or body not the frame's")
		}
	})
}
