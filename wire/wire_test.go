package wire_test

import (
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
