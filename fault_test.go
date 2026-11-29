package seacast

import "testing"

// TestValidHave holds valid_have to its bounds (seacast-lite.md §8.2): the index count once
// known, at each side of it and past its byte; the length, at MaxHaveBytes and past it; trailing
// zero bytes, which trimming drops; and the group id's length.
func TestValidHave(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{1}, 0)
	set := func(is ...uint32) Bits {
		var b Bits
		for _, i := range is {
			b.Set(i)
		}
		return b
	}
	long := make(Bits, MaxHaveBytes+1)
	long[MaxHaveBytes] = 1
	full := make(Bits, MaxHaveBytes)
	full[MaxHaveBytes-1] = 0x80
	for _, c := range []struct {
		name string
		h    Have
		n    int
		want bool
	}{
		{"empty", Have{Group: g}, 8, true},
		{"empty, count unknown", Have{Group: g}, 0, true},
		{"7 of 8", Have{Group: g, Bits: set(0, 7)}, 8, true},
		{"8 of 8", Have{Group: g, Bits: set(0, 8)}, 8, false},
		{"9 of 10", Have{Group: g, Bits: set(9)}, 10, true},
		{"10 of 10", Have{Group: g, Bits: set(10)}, 10, false},
		{"15 of 10", Have{Group: g, Bits: set(15)}, 10, false},
		{"8191, count unknown", Have{Group: g, Bits: set(8191)}, 0, true},
		{"1024 bytes, count unknown", Have{Group: g, Bits: full}, 0, true},
		{"1025 bytes, count unknown", Have{Group: g, Bits: long}, 0, false},
		{"trailing zero bytes past the count", Have{Group: g, Bits: Bits{0x81, 0, 0}}, 8, true},
		{"a short group id", Have{Group: g[:GroupIDLen-1], Bits: set(1)}, 8, false},
	} {
		if got := validHave(c.h, c.n); got != c.want {
			t.Errorf("%s: ValidHave %v, want %v", c.name, got, c.want)
		}
	}
}
