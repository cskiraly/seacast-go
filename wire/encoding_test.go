package wire

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/golang/snappy"
	"github.com/multiformats/go-varint"
)

// The known answers here are written from seacast-bindings.md §1 and §2.2 (v0.12.0), byte by byte,
// and not from the encoder.

func key(b byte) (k [32]byte) {
	for i := range k {
		k[i] = b
	}
	return k
}

func hexBytes(parts ...[]byte) []byte { return bytes.Join(parts, nil) }

func le32(v uint32) []byte { return binary.LittleEndian.AppendUint32(nil, v) }

func rep(b byte, n int) []byte { return bytes.Repeat([]byte{b}, n) }

// TestEncodingBytes is one message of each kind without a chunk, against its bytes.
func TestEncodingBytes(t *testing.T) {
	var bitsHave, bitsWant Bits
	bitsHave.Set(0)
	bitsHave.Set(9)
	bitsWant.Set(3)
	k11, k22 := key(0x11), key(0x22)
	cases := []struct {
		name string
		m    Message
		want []byte
	}{
		{"JOIN", Join{ObjectType: TypePayload, ForkDigest: [4]byte{0xaa, 0xbb, 0xcc, 0xdd}, Interest: InterestAll,
			CustodyCount: 0x0102030405060708, Duty: DutyForward, Colours: 3},
			[]byte{0x01, 0x00, 0xaa, 0xbb, 0xcc, 0xdd, 0x00, 0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01, 0x01, 0x03, 0x00}},
		{"GRAFT", Graft{ObjectType: TypeColumn, Family: 0x0102, Colour: 5, Direction: DirectionIn, Answer: true},
			[]byte{0x02, 0x01, 0x02, 0x01, 0x05, 0x00, 0x01, 0x01}},
		{"PRUNE", Prune{ObjectType: TypeRow, Family: 7, Colour: 0x0100, Direction: DirectionBoth},
			[]byte{0x03, 0x02, 0x07, 0x00, 0x00, 0x01, 0x02}},
		{"HAVE", Have{Group: NewGroupID(TypePayload, k11, 0), Bits: bitsHave, ClaimAll: true, Complete: true},
			hexBytes([]byte{0x04, 0x00}, rep(0x11, 32), []byte{0x00, 0x00, 0x06, 0x28, 0x00, 0x00, 0x00, 0x01, 0x02})},
		{"offer", Have{Group: NewGroupID(TypePayload, k11, 0), Bits: bitsHave, Offer: true},
			hexBytes([]byte{0x04, 0x00}, rep(0x11, 32), []byte{0x00, 0x00, 0x01, 0x28, 0x00, 0x00, 0x00, 0x01, 0x02})},
		{"WANT", Want{Group: NewGroupID(TypeColumn, k22, 5), Bits: bitsWant, Standing: true, Probe: true, Hops: 2},
			hexBytes([]byte{0x05, 0x01}, rep(0x22, 32), []byte{0x05, 0x00, 0x03, 0x02, 0x29, 0x00, 0x00, 0x00, 0x08})},
	}
	for _, c := range cases {
		got, err := Encode(c.m)
		if err != nil || !bytes.Equal(got, c.want) {
			t.Fatalf("%s: %x, %v; want %x", c.name, got, err, c.want)
		}
		back, err := Decode(got)
		if err != nil || !reflect.DeepEqual(back, c.m) {
			t.Fatalf("%s: decoded %+v, %v; want %+v", c.name, back, err, c.m)
		}
	}
}

func frameLen(t *testing.T, m Message) int {
	t.Helper()
	f, err := AppendFrame(nil, m)
	if err != nil {
		t.Fatal(err)
	}
	return len(f)
}

// TestEncodingSizes is §1.5's table, on the stream: the body, its kind byte and its length.
func TestEncodingSizes(t *testing.T) {
	g := NewGroupID(TypePayload, key(1), 0)
	for m, want := range map[Message]int{
		Join{}:  19,
		Graft{}: 9,
		Prune{}: 8,
	} {
		if n := frameLen(t, m); n != want {
			t.Fatalf("%T: %d bytes, want %d", m, n, want)
		}
	}
	for _, b := range []int{0, 1, 86, 87, 1024} { // HAVE: 42 + b; 43 + b from b = 87
		var bits Bits
		if b > 0 {
			bits.Set(uint32(b*8 - 1))
		}
		want := 42 + b
		if b >= 87 {
			want = 43 + b
		}
		if n := frameLen(t, Have{Group: g, Bits: bits}); n != want {
			t.Fatalf("HAVE of %d bitmap bytes: %d, want %d", b, n, want)
		}
	}
	for _, i := range []uint32{0, 679, 680, 8191} { // WANT, one index: 44 + i/8; 45 + i/8 from 680
		var bits Bits
		bits.Set(i)
		want := 44 + int(i/8)
		if i >= 680 {
			want = 45 + int(i/8)
		}
		if n := frameLen(t, Want{Group: g, Bits: bits}); n != want {
			t.Fatalf("WANT of index %d: %d, want %d", i, n, want)
		}
	}
	// Chunks, before compression: the SSZ's length, then the stream's size of that body.
	stream := func(l int) int { return len(binary.AppendUvarint(nil, uint64(1+l))) + 1 + l }
	for _, s := range []int{0, 1, 14} {
		for _, d := range []int{0, 100, MaxSegmentSize} {
			_, ssz, err := chunkSSZ(payloadChunk(1, s, d))
			if err != nil || len(ssz) != 135+32*s+d {
				t.Fatalf("payload, %d steps, %d data: %d bytes, %v; want %d", s, d, len(ssz), err, 135+32*s+d)
			}
		}
	}
	if s := stream(135); s != 138 {
		t.Fatalf("the payload's chunk, no step and no data, on the stream: %d, want 138", s)
	}
	_, ssz, _ := chunkSSZ(cell(NewGroupID(TypeColumn, key(2), 3), 4, nil))
	_, ssz48, _ := chunkSSZ(cell(NewGroupID(TypeColumn, key(2), 3), 4, header(48)))
	if stream(len(ssz)) != 2142 || stream(len(ssz48)) != 4790 {
		t.Fatalf("a cell on the stream: %d, with a 48-blob header %d; want 2142, 4790", stream(len(ssz)), stream(len(ssz48)))
	}
}

// payloadChunk is a payload chunk of group key k with s proof steps and d bytes of data.
func payloadChunk(k byte, s, d int) Chunk {
	return Chunk{Group: NewGroupID(TypePayload, key(k), 0), Index: 3, Context: rep(0xc0, PayloadContextLen),
		Header: rep(0xd0, DescriptorLen), Proof: rep(0xe0, 32*s), Data: rep(0xf0, d)}
}

// header is a PartialDataColumnHeader of n commitments: the offset 340, then 336 bytes of block
// header and inclusion proof, then the commitments.
func header(n int) []byte {
	return hexBytes(le32(340), rep(0xa0, 336), rep(0xb0, 48*n))
}

func cell(g GroupID, index uint32, h []byte) Chunk {
	return Chunk{Group: g, Index: index, Data: rep(0x5a, BytesPerCell), Proof: rep(0x6b, KZGProofLen), Header: h}
}

// TestEncodingChunks: the chunks' SSZ against bytes written from the types, compression, and the
// round trip.
func TestEncodingChunks(t *testing.T) {
	p := payloadChunk(7, 2, 5)
	want := hexBytes(rep(0xc0, 40), rep(7, 32), rep(0xd0, 51), le32(3), le32(135), le32(135+64), rep(0xe0, 64), rep(0xf0, 5))
	enc, err := Encode(p)
	if err != nil || enc[0] != 0x06 {
		t.Fatalf("the payload's chunk: %v, kind %#x", err, enc[0])
	}
	if got, err := snappy.Decode(nil, enc[1:]); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("the payload's chunk: %x, %v; want %x", got, err, want)
	}
	if back, err := Decode(enc); err != nil || !reflect.DeepEqual(back, p) {
		t.Fatalf("the payload's chunk back: %+v, %v", back, err)
	}

	g := NewGroupID(TypeColumn, key(9), 0x0102)
	for _, h := range [][]byte{nil, header(0), header(2)} {
		c := cell(g, 0x01020304, h)
		want := hexBytes([]byte{0x01}, rep(9, 32), []byte{0x02, 0x01}, []byte{0x04, 0x03, 0x02, 0x01},
			rep(0x5a, 2048), rep(0x6b, 48), le32(2139))
		if h != nil {
			want = hexBytes(want, le32(4), h)
		}
		enc, err := Encode(c)
		if err != nil || enc[0] != 0x07 {
			t.Fatalf("a cell: %v", err)
		}
		if got, err := snappy.Decode(nil, enc[1:]); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("a cell with %d header bytes: %v, %d bytes, want %d", len(h), err, len(got), len(want))
		}
		if back, err := Decode(enc); err != nil || !reflect.DeepEqual(back, c) {
			t.Fatalf("a cell back: %v", err)
		}
	}
	if ce, _ := Encode(cell(g, 0, nil)); len(ce) >= 2048 {
		t.Fatalf("a cell of repeated bytes compressed to %d bytes", len(ce))
	}
	for name, c := range map[string]Chunk{
		"payload index":   {Group: NewGroupID(TypePayload, key(1), 1), Context: rep(0, 40), Header: rep(0, 51)},
		"no context":      {Group: NewGroupID(TypePayload, key(1), 0), Header: rep(0, 51)},
		"15 steps":        payloadChunk(1, 15, 0),
		"data over":       payloadChunk(1, 0, MaxSegmentSize+1),
		"short cell":      {Group: g, Data: rep(0, 2047), Proof: rep(0, 48)},
		"bad header":      cell(g, 0, header(1)[:300]),
		"unknown type":    {Group: NewGroupID(9, key(1), 0)},
		"not a GroupId":   {Group: "x"},
		"4097 commitment": cell(g, 0, header(4097)),
	} {
		if _, err := Encode(c); err == nil {
			t.Fatalf("%s: encoded", name)
		}
	}
	if _, err := Encode(Evidence{}); err == nil {
		t.Fatal("EVIDENCE encoded")
	}
}

// TestEncodingBounds is §1.4: each kind's bound, a body at it decoding and one over it a violation.
func TestEncodingBounds(t *testing.T) {
	for k, want := range map[Kind]int{0x01: 17, 0x02: 7, 0x03: 6, 0x04: 1064, 0x05: 1065, 0x06: 33351, 0x07: 199091,
		0x00: 0, 0x08: 0, 0x09: 0} {
		if MaxBody(k) != want {
			t.Fatalf("kind %#x: bound %d, want %d", k, MaxBody(k), want)
		}
	}
	if MaxFrameLen != 232305 { // 1 + 32 + 199 091 + 199 091 / 6
		t.Fatalf("MaxFrameLen %d", MaxFrameLen)
	}
	g := string(NewGroupID(TypePayload, key(1), 0))
	have := func(b int) []byte { return hexBytes([]byte(g), []byte{0}, le32(40), rep(0xff, b)) }
	want := func(b int) []byte { return hexBytes([]byte(g), []byte{0, 0}, le32(41), rep(0xff, b)) }
	ok := func(name string, k Kind, body []byte) {
		t.Helper()
		if _, err := DecodeBody(k, body); err != nil {
			t.Fatalf("%s (%d bytes): %v", name, len(body), err)
		}
	}
	bad := func(name string, k Kind, body []byte) {
		t.Helper()
		if _, err := DecodeBody(k, body); !errors.Is(err, ErrViolation) {
			t.Fatalf("%s: %v, want a violation", name, err)
		}
	}
	ok("HAVE at the bound", KindHave, have(1024))
	bad("HAVE over", KindHave, have(1025))
	ok("WANT at the bound", KindWant, want(1024))
	bad("WANT over", KindWant, want(1025))
	payload := func(s, d int) []byte {
		_, ssz, _ := chunkSSZ(payloadChunk(1, 0, 0))
		ssz = append(ssz[:131], le32(uint32(135+32*s))...)
		return snappy.Encode(nil, hexBytes(ssz, rep(1, 32*s), rep(2, d)))
	}
	ok("the payload's chunk at the bound", KindPayloadChunk, payload(14, MaxSegmentSize))
	bad("15 steps", KindPayloadChunk, payload(15, 0))
	bad("data over", KindPayloadChunk, payload(0, MaxSegmentSize+1))
	cellBody := func(h []byte) []byte {
		_, ssz, _ := chunkSSZ(cell(NewGroupID(TypeColumn, key(1), 0), 0, nil))
		return snappy.Encode(nil, hexBytes(ssz, le32(4), h))
	}
	ok("a cell at the bound", KindCellChunk, cellBody(header(4096)))
	bad("4097 commitments", KindCellChunk, cellBody(header(4097)))
}

// TestEncodingViolations is §1.1 and §1.2: what doesn't decode, enums out of range, and flag bits
// that are ignored.
func TestEncodingViolations(t *testing.T) {
	join, _ := Encode(Join{})
	graft, _ := Encode(Graft{})
	prune, _ := Encode(Prune{})
	g := string(NewGroupID(TypePayload, key(1), 0))
	set := func(b []byte, i int, v byte) []byte { b = clone(b); b[i] = v; return b }
	_, pssz, _ := chunkSSZ(payloadChunk(1, 1, 4))
	_, cssz, _ := chunkSSZ(cell(NewGroupID(TypeRow, key(1), 0), 0, header(1)))
	cases := map[string][]byte{
		"empty":                {},
		"JOIN short":           join[:17],
		"JOIN long":            append(clone(join), 0),
		"JOIN interest 3":      set(join, 6, 3),
		"JOIN duty 2":          set(join, 15, 2),
		"GRAFT direction 3":    set(graft, 6, 3),
		"GRAFT answer 2":       set(graft, 7, 2),
		"PRUNE direction 3":    set(prune, 6, 3),
		"PRUNE long":           append(clone(prune), 0),
		"HAVE short":           hexBytes([]byte{0x04}, []byte(g), []byte{0}, []byte{40, 0, 0}),
		"HAVE offset":          hexBytes([]byte{0x04}, []byte(g), []byte{0}, le32(41), []byte{1}),
		"WANT offset":          hexBytes([]byte{0x05}, []byte(g), []byte{0, 0}, le32(40), []byte{1}),
		"not snappy":           {0x06, 0xff, 0xff, 0xff, 0xff, 0xff},
		"payload proof offset": hexBytes([]byte{0x06}, snappy.Encode(nil, hexBytes(pssz[:127], le32(135-32), pssz[131:]))),
		"payload data offset":  hexBytes([]byte{0x06}, snappy.Encode(nil, hexBytes(pssz[:131], le32(134), pssz[135:]))),
		"payload part step":    hexBytes([]byte{0x06}, snappy.Encode(nil, hexBytes(pssz[:131], le32(135+31), pssz[135:]))),
		"payload data past":    hexBytes([]byte{0x06}, snappy.Encode(nil, hexBytes(pssz[:131], le32(uint32(len(pssz)+1)), pssz[135:]))),
		"payload short":        hexBytes([]byte{0x06}, snappy.Encode(nil, pssz[:134])),
		"cell header offset":   hexBytes([]byte{0x07}, snappy.Encode(nil, hexBytes(cssz[:2135], le32(2140), cssz[2139:]))),
		"cell list offset":     hexBytes([]byte{0x07}, snappy.Encode(nil, hexBytes(cssz[:2139], le32(8), cssz[2143:]))),
		"cell header shape":    hexBytes([]byte{0x07}, snappy.Encode(nil, hexBytes(cssz[:2143], le32(341), cssz[2147:]))),
		"cell header length":   hexBytes([]byte{0x07}, snappy.Encode(nil, append(clone(cssz), 0))),
		"cell over by snappy":  hexBytes([]byte{0x07}, snappy.Encode(nil, rep(0, MaxBody(KindCellChunk)+1))),
	}
	for name, b := range cases {
		if m, err := Decode(b); !errors.Is(err, ErrViolation) {
			t.Fatalf("%s: %+v, %v; want a violation", name, m, err)
		}
	}
	for _, k := range []byte{0x00, 0x08, 0x09, 0xff} {
		if _, err := Decode([]byte{k, 1, 2, 3}); !errors.Is(err, ErrUnknownKind) {
			t.Fatalf("kind %#x: %v, want unknown", k, err)
		}
	}
	// Reserved flag bits are ignored when read, and zero when sent.
	have := hexBytes([]byte{0x04}, []byte(g), []byte{0xf9}, le32(40), []byte{1})
	m, err := Decode(have)
	if h, ok := m.(Have); err != nil || !ok || !h.Offer || h.ClaimAll || h.Complete {
		t.Fatalf("HAVE with flags 0xf9: %+v, %v", m, err)
	}
	if back, _ := Encode(m); back[36] != 0x01 {
		t.Fatalf("HAVE's flags sent as %#x", back[36])
	}
	want := hexBytes([]byte{0x05}, []byte(g), []byte{0xfe, 7}, le32(41), []byte{1})
	m, err = Decode(want)
	if w, ok := m.(Want); err != nil || !ok || w.Standing || !w.Probe || w.Hops != 7 {
		t.Fatalf("WANT with flags 0xfe: %+v, %v", m, err)
	}
	if back, _ := Encode(m); back[36] != 0x02 {
		t.Fatalf("WANT's flags sent as %#x", back[36])
	}
}

// TestEncodingDecompressBound: a chunk whose snappy block states a length over its kind's bound is
// refused before anything that size is allocated (§1.3).
func TestEncodingDecompressBound(t *testing.T) {
	body := binary.AppendUvarint(nil, 1<<28) // 256 MiB stated, then a literal of 4 bytes
	body = append(body, 3<<2, 1, 2, 3, 4)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := DecodeBody(KindPayloadChunk, body)
	runtime.ReadMemStats(&after)
	if !errors.Is(err, ErrViolation) || !strings.Contains(err.Error(), "decompresses to") {
		t.Fatalf("%v, want the bound's violation", err)
	}
	if a := after.TotalAlloc - before.TotalAlloc; a > 1<<20 {
		t.Fatalf("%d bytes allocated", a)
	}
}

// TestEncodingFrames is §2.2's frame: the length as libp2p's unsigned varint, at most 3 bytes; a
// frame refused before its body; a frame of an unknown kind skipped.
func TestEncodingFrames(t *testing.T) {
	var bits Bits
	bits.Set(700)
	msgs := []Message{
		Join{ObjectType: TypePayload, Interest: InterestAll, Duty: DutyForward},
		Have{Group: NewGroupID(TypePayload, key(3), 0), Bits: bits, Offer: true},
		payloadChunk(3, 14, MaxSegmentSize),
		Want{Group: NewGroupID(TypePayload, key(3), 0), Bits: bits, Hops: 1},
	}
	var stream []byte
	for i, m := range msgs {
		var err error
		if stream, err = AppendFrame(stream, m); err != nil {
			t.Fatal(err)
		}
		if i == 1 { // an unknown kind between two known
			stream = append(stream, 4, 0x09, 1, 2, 3)
		}
	}
	r := bufio.NewReader(bytes.NewReader(stream))
	var got []Message
	for {
		k, body, err := ReadFrame(r)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		m, err := DecodeBody(k, body)
		if errors.Is(err, ErrUnknownKind) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, m)
	}
	if !reflect.DeepEqual(got, msgs) {
		t.Fatalf("read %d messages back, want %d, equal", len(got), len(msgs))
	}

	// The length: the same bytes as go-varint's, and read back.
	for _, v := range []uint64{1, 127, 128, 16383, 16384, 232305, 1<<21 - 1} {
		b := binary.AppendUvarint(nil, v)
		if !bytes.Equal(b, varint.ToUvarint(v)) {
			t.Fatalf("%d: %x, go-varint %x", v, b, varint.ToUvarint(v))
		}
		if x, err := readUvarint(bufio.NewReader(bytes.NewReader(b))); err != nil || x != v {
			t.Fatalf("%d read as %d, %v", v, x, err)
		}
	}
	refused := map[string][]byte{
		"length 0":            {0x00},
		"not minimal":         {0x81, 0x00, 0x09}, // 1, not minimally: the frame would read
		"4 bytes":             {0x80, 0x80, 0x80, 0x01},
		"3 continuing bytes":  {0x80, 0x80, 0x80},                              // refused before a fourth is read
		"over MaxFrameLen":    append(binary.AppendUvarint(nil, 232306), 0x09), // nothing after: refused unread
		"JOIN over its bound": {19, 0x01},
		"HAVE over its bound": append(binary.AppendUvarint(nil, 1066), 0x04),
	}
	for name, b := range refused {
		if _, _, err := ReadFrame(bufio.NewReader(bytes.NewReader(b))); !errors.Is(err, ErrViolation) {
			t.Fatalf("%s: %v, want a violation", name, err)
		}
	}
	// A frame of an unknown kind at MaxFrameLen is read, and skipped.
	big := append(binary.AppendUvarint(nil, 232305), 0x09)
	big = append(big, make([]byte, 232304)...)
	if k, body, err := ReadFrame(bufio.NewReader(bytes.NewReader(big))); err != nil || k != 0x09 || len(body) != 232304 {
		t.Fatalf("an unknown kind at MaxFrameLen: %v", err)
	}
	for name, c := range map[string]struct {
		b    []byte
		want error
	}{
		"nothing":       {nil, io.EOF},
		"in the length": {[]byte{0x80}, io.ErrUnexpectedEOF},
		"in the kind":   {[]byte{0x05}, io.ErrUnexpectedEOF},
		"in the body":   {[]byte{0x05, 0x01, 0x00}, io.ErrUnexpectedEOF},
	} {
		if _, _, err := ReadFrame(bufio.NewReader(bytes.NewReader(c.b))); err != c.want {
			t.Fatalf("a stream that ends %s: %v, want %v", name, err, c.want)
		}
	}
}

// TestChunkID is §1.2's chunk_id: 59 bytes; a cell's the same through its column and its row, with
// a header or without.
func TestChunkID(t *testing.T) {
	p := payloadChunk(4, 1, 10)
	ssz := hexBytes(rep(0xc0, 40), rep(4, 32), rep(0xd0, 51), le32(3), le32(135), le32(167), rep(0xe0, 32), rep(0xf0, 10))
	h := sha256.Sum256(ssz)
	want := hexBytes([]byte(NewGroupID(TypePayload, key(4), 0)), le32(3), h[:20])
	id, err := ChunkID(p)
	if err != nil || id != string(want) || len(id) != 59 {
		t.Fatalf("the payload's chunk id %x, %v; want %x", id, err, want)
	}
	p.Data[0] ^= 1
	if other, _ := ChunkID(p); other == id {
		t.Fatal("two bodies, one id")
	}

	root := key(5)
	h = sha256.Sum256(hexBytes(rep(0x5a, 2048), rep(0x6b, 48)))
	want = hexBytes([]byte(NewGroupID(TypeColumn, root, 7)), le32(3), h[:20])
	for name, c := range map[string]Chunk{
		"column":             cell(NewGroupID(TypeColumn, root, 7), 3, nil),
		"column with header": cell(NewGroupID(TypeColumn, root, 7), 3, header(2)),
		"row":                cell(NewGroupID(TypeRow, root, 3), 7, nil),
		"row with header":    cell(NewGroupID(TypeRow, root, 3), 7, header(1)),
	} {
		if id, err := ChunkID(c); err != nil || id != string(want) {
			t.Fatalf("a cell in its %s: %x, %v; want %x", name, id, err, want)
		}
	}
	if _, err := ChunkID(cell(NewGroupID(TypeRow, root, 3), 1<<16, nil)); err == nil {
		t.Fatal("a column past a GroupId's index made an id")
	}
}
