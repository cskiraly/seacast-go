package seacast

import (
	"math"
	"slices"
	"testing"
)

// queued is one entry of a queue for rarest: its holders and kind.
type queued struct {
	holders int
	kind    entryKind
}

type entries []queued

func (e entries) rarest() int {
	return rarest(len(e), func(i int) (int, entryKind) { return e[i].holders, e[i].kind })
}

// TestRarest is §7.2's rarest: the fewest holders first, the earliest on a tie, never past an entryStop, and an
// entrySkip never chosen.
func TestRarest(t *testing.T) {
	c := func(h int) queued { return queued{h, entryCandidate} }
	skip := func(h int) queued { return queued{h, entrySkip} }
	stop := queued{0, entryStop}
	for _, tc := range []struct {
		name string
		q    entries
		want int
	}{
		{"empty", entries{}, -1},
		{"a control-only head", entries{stop, c(0)}, -1},
		{"the fewest holders", entries{c(3), c(1), c(2)}, 1},
		{"the earliest on a tie", entries{c(2), c(1), c(1)}, 1},
		{"the head when it is the rarest", entries{c(0), c(1)}, 0},
		{"nothing past a stop", entries{c(3), stop, c(0)}, 0},
		{"a skip is not chosen", entries{c(3), skip(0), c(2)}, 2},
		{"a skip does not stop", entries{skip(0), c(5)}, 1},
		{"only skips", entries{skip(0), skip(1)}, -1},
	} {
		if got := tc.q.rarest(); got != tc.want {
			t.Errorf("%s: Rarest = %d, want %d", tc.name, got, tc.want)
		}
	}
}

func bitsOf(idx ...uint32) Bits {
	var b Bits
	for _, i := range idx {
		b.Set(i)
	}
	return b
}

// TestProjected is §7.2's projected: what the peer claims, plus fanIn for each chunk sent and not claimed,
// against need.
func TestProjected(t *testing.T) {
	for _, tc := range []struct {
		name        string
		has, sent   Bits
		need, fanIn int
		want        bool
	}{
		{"no need projects nothing", bitsOf(0, 1, 2), nil, 0, 2, false},
		{"claimed alone reaches need", bitsOf(0, 1, 2), nil, 3, 2, true},
		{"claimed alone one short", bitsOf(0, 1), nil, 3, 2, false},
		{"a sent chunk counts fanIn", bitsOf(0, 1), bitsOf(2), 4, 2, true},
		{"a sent chunk one short", bitsOf(0), bitsOf(2), 4, 2, false},
		{"a sent chunk claimed counts once", bitsOf(0, 1), bitsOf(1), 3, 2, false},
		{"fan-in one", bitsOf(0), bitsOf(1, 2), 3, 1, true},
		{"fan-in one counts each sent chunk once", bitsOf(0), bitsOf(1, 2), 4, 1, false},
		{"the largest fan-in, two sent", nil, bitsOf(0, 1), 1, math.MaxInt, true},
		{"the largest need", bitsOf(0), bitsOf(1, 2), math.MaxInt, math.MaxInt, true},
		{"the largest need, one short", nil, bitsOf(0), math.MaxInt, math.MaxInt - 1, false},
		{"no fan-in", bitsOf(0), bitsOf(1), 2, 0, false},
		{"a negative fan-in takes a sent chunk away", bitsOf(0, 1), bitsOf(2), 2, -1, false},
		{"a negative fan-in, enough claimed", bitsOf(0, 1, 2), bitsOf(3), 2, -1, true},
		{"a negative fan-in, two sent", bitsOf(0, 1, 2, 3, 4), bitsOf(5, 6), 3, -1, true},
		{"a negative fan-in, two sent, one too many", bitsOf(0, 1, 2, 3), bitsOf(5, 6), 3, -1, false},
		{"a negative fan-in, nothing sent", bitsOf(0, 1), nil, 2, -5, true},
		{"a negative fan-in, short", bitsOf(0), nil, 2, -1, false},
		{"the smallest fan-in", bitsOf(0, 1), bitsOf(2), 1, math.MinInt, false},
		{"nothing known", nil, nil, 1, 2, false},
	} {
		if got := projected(tc.has, tc.sent, tc.need, tc.fanIn); got != tc.want {
			t.Errorf("%s: Projected = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestOwedOffer is one group's part of §7.2's with_owed: what is owed less what was pushed, what the peer
// claims and what the entry carries, and its arguments are left as they were.
func TestOwedOffer(t *testing.T) {
	owed, pushed, has, carried := bitsOf(0, 1, 2, 3, 4, 9), bitsOf(1), bitsOf(2, 7), []uint32{3, 8}
	owed0, pushed0, has0, carried0 := slices.Clone(owed), slices.Clone(pushed), slices.Clone(has), slices.Clone(carried)
	got := owedOffer(owed, pushed, has, carried)
	if want := []uint32{0, 4, 9}; !slices.Equal(got.Indices(), want) {
		t.Errorf("OwedOffer = %v, want %v", got.Indices(), want)
	}
	if !slices.Equal(owed, owed0) || !slices.Equal(pushed, pushed0) || !slices.Equal(has, has0) || !slices.Equal(carried, carried0) {
		t.Errorf("OwedOffer changed its arguments: owed %v pushed %v has %v carried %v", owed.Indices(), pushed.Indices(), has.Indices(), carried)
	}
	got = owedOffer(owed, nil, nil, nil)
	if !slices.Equal(got.Indices(), owed.Indices()) {
		t.Errorf("OwedOffer with nothing to take out = %v, want %v", got.Indices(), owed.Indices())
	}
	got.Set(5)
	got.Clear(0)
	if !slices.Equal(owed, owed0) {
		t.Errorf("OwedOffer with nothing to take out shares owed's storage: owed %v after its result changed", owed.Indices())
	}
	if got := owedOffer(nil, pushed, has, []uint32{1}); got.Count() != 0 {
		t.Errorf("OwedOffer with nothing owed = %v, want none", got.Indices())
	}
}
