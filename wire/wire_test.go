package wire_test

import (
	"errors"
	"testing"

	"github.com/cskiraly/seacast-go/wire"
)

// TestEncodeRefusesPointers checks Message's contract: a pointer to a message satisfies the
// interface, but Encode refuses it.
func TestEncodeRefusesPointers(t *testing.T) {
	for _, m := range seeds() {
		var p wire.Message
		switch m := m.(type) {
		case wire.Join:
			p = &m
		case wire.Graft:
			p = &m
		case wire.Prune:
			p = &m
		case wire.Have:
			p = &m
		case wire.Want:
			p = &m
		case wire.Chunk:
			p = &m
		}
		if _, err := wire.Encode(p); err == nil {
			t.Errorf("%T encoded", p)
		}
		if _, err := wire.Encode(m); err != nil {
			t.Errorf("%T: %v", m, err)
		}
	}
}

// TestCellChunkType checks that a cell chunk names a type with cells: a column's decodes, and the
// same chunk naming the payload is a violation.
func TestCellChunkType(t *testing.T) {
	enc, err := wire.Encode(cell())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wire.DecodeBody(wire.KindCellChunk, enc[1:]); err != nil {
		t.Errorf("a column's cell: %v", err)
	}
	if _, err := wire.DecodeBody(wire.KindCellChunk, payloadNamedCell(t)); !errors.Is(err, wire.ErrViolation) {
		t.Errorf("a cell naming the payload: %v, want ErrViolation", err)
	}
}
