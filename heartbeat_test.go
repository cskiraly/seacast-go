package seacast

import (
	"fmt"
	"slices"
	"testing"
)

// TestOverIHaveLimits: over when the frames pass maxMessages, or the asks reach maxLength.
func TestOverIHaveLimits(t *testing.T) {
	for _, c := range []struct {
		frames, asked int
		over          bool
	}{{0, 0, false}, {3, 6, false}, {4, 6, true}, {3, 7, true}, {4, 7, true}} {
		if got := OverIHaveLimits(c.frames, c.asked, 3, 7); got != c.over {
			t.Errorf("frames %d, asked %d: over %v, want %v", c.frames, c.asked, got, c.over)
		}
	}
}

// TestIHaveLimits: each peer's frames and asks count apart, and Over reads each against its own
// limit (one frame and three asks here, so that the two limits are reached at different counts).
func TestIHaveLimits(t *testing.T) {
	var l IHaveLimits[string]
	if l.Over("a", 1, 3) {
		t.Fatalf("over with nothing counted")
	}
	l.Frame("a")
	if l.Over("a", 1, 3) {
		t.Fatalf("over at one frame of one")
	}
	l.Frame("a")
	if !l.Over("a", 1, 3) || l.Over("b", 1, 3) {
		t.Fatalf("over at two frames of one: a %v, b %v; want a alone", l.Over("a", 1, 3), l.Over("b", 1, 3))
	}
	l.Ask("b")
	l.Ask("b")
	if l.Over("b", 1, 3) {
		t.Fatalf("over at two asks of three")
	}
	l.Ask("b")
	if !l.Over("b", 1, 3) {
		t.Fatalf("not over at three asks of three")
	}
}

// TestHeldBack: a chunk is held once, in the order first held; the heartbeat starts the limits
// again before it retries what was held back, in that order, and then clears it.
func TestHeldBack(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{7}, 0)
	h2 := NewGroupID(TypePayload, [32]byte{8}, 0)
	var h HeldBack
	h.Hold(g, 2)
	h.Hold(h2, 0)
	h.Hold(g, 1)
	h.Hold(g, 2)
	if !h.Holds(g, 2) || !h.Holds(h2, 0) || h.Holds(g, 0) || h.Holds(h2, 2) {
		t.Fatalf("holds g/2 %v, h/0 %v, g/0 %v, h/2 %v; want the first two", h.Holds(g, 2), h.Holds(h2, 0), h.Holds(g, 0),
			h.Holds(h2, 2))
	}
	var l IHaveLimits[string]
	l.Frame("a")
	l.Frame("a")
	l.Ask("b")
	l.Ask("b")
	var log []string
	HeartbeatLimits(&l, &h, func(x GroupID, i uint32) {
		log = append(log, fmt.Sprintf("%v %d", x == g, i))
		if l.Over("a", 1, 2) || l.Over("b", 1, 2) {
			t.Fatalf("the limits not started again before the retry")
		}
	})
	if want := []string{"true 2", "false 0", "true 1"}; !slices.Equal(log, want) {
		t.Fatalf("retried %q, want %q", log, want)
	}
	if h.Holds(g, 2) || h.Holds(h2, 0) || h.Holds(g, 1) {
		t.Fatalf("still held back after the heartbeat")
	}
	log = nil
	HeartbeatLimits(&l, &h, func(x GroupID, i uint32) { log = append(log, fmt.Sprintf("%v %d", x == g, i)) })
	if log != nil {
		t.Fatalf("retried %q at the next heartbeat, want nothing", log)
	}
	h.Hold(g, 2)
	if !h.Holds(g, 2) {
		t.Fatalf("not held again after the heartbeat")
	}
}

// TestHeldBackForgetGroup: a group forgotten before the heartbeat leaves held_back, the other groups'
// chunks staying in their order; Indices reads a group's in the order held.
func TestHeldBackForgetGroup(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{7}, 0)
	h2 := NewGroupID(TypePayload, [32]byte{8}, 0)
	var h HeldBack
	h.Hold(g, 2)
	h.Hold(h2, 5)
	h.Hold(g, 1)
	h.Hold(h2, 3)
	if got := h.Indices(g); !slices.Equal(got, []uint32{2, 1}) {
		t.Fatalf("g's indices %v, want [2 1]", got)
	}
	h.ForgetGroup(g)
	if h.Holds(g, 2) || h.Holds(g, 1) || len(h.Indices(g)) != 0 {
		t.Fatalf("g still held back: %v", h.Indices(g))
	}
	var log []string
	HeartbeatLimits(&IHaveLimits[string]{}, &h, func(x GroupID, i uint32) { log = append(log, fmt.Sprintf("%v %d", x == h2, i)) })
	if want := []string{"true 5", "true 3"}; !slices.Equal(log, want) {
		t.Fatalf("retried %q, want %q", log, want)
	}
}
