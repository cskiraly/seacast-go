package eip8529

import (
	"math"
	"testing"
	"time"
)

// TestWindow: an aggregate of slot X is tracked from X's start less the disparity to the disparity
// after the end of slot X+2, both edges included, and a slot too far ahead to place is not.
func TestWindow(t *testing.T) {
	genesis := time.Unix(1_700_000_000, 0)
	now := genesis
	c := Clock{Genesis: genesis, Slot: 12 * time.Second, Disparity: 500 * time.Millisecond, Now: func() time.Time { return now }}
	const x = 10
	start := genesis.Add(x * 12 * time.Second)
	for _, tc := range []struct {
		name string
		at   time.Time
		in   bool
	}{
		{"before the start less the disparity", start.Add(-500*time.Millisecond - time.Nanosecond), false},
		{"at the start less the disparity", start.Add(-500 * time.Millisecond), true},
		{"at the start", start, true},
		{"at the end of slot X+2", start.Add(36 * time.Second), true},
		{"at the disparity after the end of slot X+2", start.Add(36*time.Second + 500*time.Millisecond), true},
		{"after it", start.Add(36*time.Second + 500*time.Millisecond + time.Nanosecond), false},
	} {
		now = tc.at
		if got := c.InWindow(x); got != tc.in {
			t.Errorf("%s: in the window %v, want %v", tc.name, got, tc.in)
		}
	}
	now = start
	for _, slot := range []uint64{math.MaxUint64, math.MaxUint64 / 2, uint64(math.MaxInt64 / int64(12*time.Second))} {
		if c.InWindow(slot) {
			t.Errorf("slot %d, too far ahead to place, in the window", slot)
		}
	}
	if (Clock{Now: c.Now}).InWindow(0) {
		t.Error("a clock with no slot length placed a slot")
	}
}
