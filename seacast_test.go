package seacast

import (
	"bytes"
	"slices"
	"testing"
)

// TestGroupID is seacast-bindings.md §1.2's GroupId: type, key, index (uint16, little-endian), 35 bytes; the
// payload's group is GroupId(0, key, 0).
func TestGroupID(t *testing.T) {
	var key [32]byte
	for i := range key {
		key[i] = byte(i + 1)
	}
	g := NewGroupID(TypeColumn, key, 0x0102)
	if !g.Valid() || len(g) != 35 {
		t.Fatalf("length %d, want 35", len(g))
	}
	want := append(append([]byte{1}, key[:]...), 0x02, 0x01)
	if !bytes.Equal([]byte(g), want) {
		t.Fatalf("bytes %x, want %x", []byte(g), want)
	}
	if g.Type() != TypeColumn || g.Key() != key || g.Index() != 0x0102 {
		t.Fatalf("fields (%d, %x, %d)", g.Type(), g.Key(), g.Index())
	}
	p := NewGroupID(TypePayload, key, 0)
	if string(p) != "\x00"+string(key[:])+"\x00\x00" {
		t.Fatalf("the payload's GroupId(0, key, 0): %x", []byte(p))
	}
	if GroupID("short").Valid() {
		t.Fatalf("a short id taken as valid")
	}
}

// TestBits is seacast-bindings.md §1.2's Bitmap: index i is bit i % 8 of byte i / 8, least significant bit
// first, trailing zero bytes dropped on the wire.
func TestBits(t *testing.T) {
	var b Bits
	for _, i := range []uint32{0, 3, 9, 15} {
		b.Set(i)
	}
	if !bytes.Equal(b, []byte{0x09, 0x82}) {
		t.Fatalf("bytes %x, want 0982", []byte(b))
	}
	if !b.Has(9) || b.Has(8) || b.Has(100) || b.Count() != 4 {
		t.Fatalf("Has or Count wrong: %x", []byte(b))
	}
	if got := b.Indices(); !slices.Equal(got, []uint32{0, 3, 9, 15}) {
		t.Fatalf("Indices %v", got)
	}
	padded := Bits{0x01, 0x00, 0x00}
	if !bytes.Equal(padded.Trim(), []byte{0x01}) || len(Bits{0, 0}.Trim()) != 0 {
		t.Fatalf("Trim keeps a trailing zero byte")
	}
}

// TestMessagesAreSeven is §2's list: the seven messages implement Message, and the enums carry
// seacast-bindings.md §1.2's numbers.
func TestMessagesAreSeven(t *testing.T) {
	msgs := Frame{Join{}, Graft{}, Prune{}, Have{}, Want{}, Chunk{}, Evidence{}}
	if len(msgs) != 7 {
		t.Fatalf("%d messages", len(msgs))
	}
	if InterestAll != 0 || InterestDerived != 1 || InterestDeclared != 2 {
		t.Fatalf("InterestKind: ALL 0, DERIVED 1, DECLARED 2")
	}
	if DutyNone != 0 || DutyForward != 1 {
		t.Fatalf("Duty: NONE 0, FORWARD 1")
	}
	if DirectionOut != 0 || DirectionIn != 1 || DirectionBoth != 2 {
		t.Fatalf("Direction: OUT 0, IN 1, BOTH 2")
	}
	if TypePayload != 0 || TypeColumn != 1 || TypeRow != 2 {
		t.Fatalf("TypeId: the payload 0, columns 1, rows 2")
	}
}
