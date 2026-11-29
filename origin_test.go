package seacast

import (
	"slices"
	"testing"
)

// TestOrigin: the lead once per peer, naming what is acknowledged and its chunk; an
// acknowledgement once per chunk, offered to the pool's peers not planned to be pushed it; the
// plan and the holding kept apart from the caller's slices.
func TestOrigin(t *testing.T) {
	var o Origin[string]
	targets := []string{"a"}
	o.Plan(0, targets)
	targets[0] = "z" // the caller's slice changes after the plan
	o.Plan(1, []string{"b", "c"})
	pool := []string{"a", "b", "c", "d"}
	check := func(what string, got []uint32, want ...uint32) {
		t.Helper()
		if !slices.Equal(got, want) {
			t.Fatalf("%s: %v, want %v", what, got, want)
		}
	}

	b, ok := o.Lead("a", 0)
	if !ok {
		t.Fatalf("a's first lead refused")
	}
	check("a's lead, nothing acknowledged", b.Indices(), 0)
	if _, ok := o.Lead("a", 2); ok {
		t.Fatalf("a led twice")
	}

	offer, newly := o.Ack(0, pool)
	if !newly || !slices.Equal(offer, []string{"b", "c", "d"}) {
		t.Fatalf("chunk 0's acknowledgement: %v %v, want b c d, newly", offer, newly)
	}
	if offer, newly := o.Ack(0, pool); newly || offer != nil {
		t.Fatalf("chunk 0 acknowledged again: %v %v", offer, newly)
	}
	offer, _ = o.Ack(1, pool)
	if !slices.Equal(offer, []string{"a", "d"}) {
		t.Fatalf("chunk 1's offers %v, want a d", offer)
	}
	offer, _ = o.Ack(5, pool)
	if !slices.Equal(offer, pool) {
		t.Fatalf("chunk 5, planned to nobody: offers %v, want the whole pool", offer)
	}
	check("acknowledged", o.Acked().Indices(), 0, 1, 5)

	b, ok = o.Lead("b", 3) // 3 shares chunk 0's byte: the lead's bitmap is its own
	if !ok {
		t.Fatalf("b's first lead refused")
	}
	check("b's lead, after three acknowledgements", b.Indices(), 0, 1, 3, 5)
	check("acknowledged, after b's lead", o.Acked().Indices(), 0, 1, 5)

	a := o.Acked()
	a.Set(7)
	check("acknowledged, after the caller set 7 in its copy", o.Acked().Indices(), 0, 1, 5)

	for _, c := range []struct {
		bits []uint32
		n    int
		want bool
	}{{nil, 4, false}, {[]uint32{0, 1, 2}, 4, false}, {[]uint32{0, 1, 2, 3}, 4, true}, {[]uint32{0}, 0, false}} {
		var bits Bits
		for _, i := range c.bits {
			bits.Set(i)
		}
		if all, done := originClaims(bits, c.n); all != c.want || done != c.want {
			t.Fatalf("claims of %v over %d: %v %v, want both %v", c.bits, c.n, all, done, c.want)
		}
	}
}

// TestOriginClaims: both claims once the bits name every index below n, neither before, nor while
// n is unknown (0); a bit at or beyond n counts for nothing.
func TestOriginClaims(t *testing.T) {
	of := func(idx ...uint32) Bits {
		var b Bits
		for _, i := range idx {
			b.Set(i)
		}
		return b
	}
	for _, c := range []struct {
		bits Bits
		n    int
		want bool
	}{
		{of(0, 1, 2, 3), 4, true},
		{of(0, 1, 2, 3, 9), 4, true},
		{of(0, 1, 2, 9), 4, false},
		{of(0, 1, 2), 4, false},
		{nil, 4, false},
		{of(0, 1, 2, 3), 0, false},
	} {
		if all, complete := originClaims(c.bits, c.n); all != c.want || complete != c.want {
			t.Errorf("OriginClaims(%v, %d) = %v, %v; want %v, %v", c.bits.Indices(), c.n, all, complete, c.want, c.want)
		}
	}
}

// TestOriginDropBeyond: drop_beyond at n takes the acknowledgements and the plans at or beyond n, n
// itself among them, and keeps those below it.
func TestOriginDropBeyond(t *testing.T) {
	var o Origin[int]
	for _, i := range []uint32{1, 3, 4, 9} {
		o.Plan(i, []int{7})
	}
	for _, i := range []uint32{0, 1, 4, 9} {
		o.Ack(i, nil)
	}
	o.DropBeyond(4)
	if got := o.Acked().Indices(); len(got) != 2 || got[0] != 0 || got[1] != 1 {
		t.Fatalf("acknowledged after DropBeyond(4): %v, want [0 1]", got)
	}
	for _, i := range []uint32{4, 9} {
		if offer, newly := o.Ack(i, []int{7}); !newly || len(offer) != 1 {
			t.Fatalf("index %d again after DropBeyond(4): offer %v, newly %v; want [7] (its plan gone), true", i, offer, newly)
		}
	}
	if offer, newly := o.Ack(3, []int{7}); !newly || len(offer) != 0 {
		t.Fatalf("index 3 (planned to 7, below 4): offer %v, newly %v; want [] (its plan kept), true", offer, newly)
	}
	if offer, _ := o.Ack(2, []int{7}); len(offer) != 1 {
		t.Fatalf("index 2 (never planned): offer %v, want [7]", offer)
	}
	if _, newly := o.Ack(1, []int{7}); newly {
		t.Fatal("index 1 kept: acknowledged again as new")
	}
}
