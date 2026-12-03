package seacast

import (
	"slices"
	"strings"
	"testing"
	"time"
)

// The ask cap (Config.AskCap): a coded group's new asks stop at K + AskCapH chunks held or asked
// less than a window ago, the retry is not capped, and what the cap held back is asked once there
// is room, at a chunk's arrival or at the heartbeat.

// capRig is a node with the ask cap at h, or without it for h < 0, over a group of 8 indices that
// decodes from 4, and the counts of the rules it applies.
func capRig(t *testing.T, h int, cfg Config, peers ...string) (*nodeRig, map[string]int) {
	counts := map[string]int{}
	cfg.AskCap, cfg.AskCapH = h >= 0, h
	cfg.Counted = func(c Counter) { counts[CounterName(c)]++ }
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(64, nil) }, peers...)
	r.count, r.threshold = 8, 4
	return r, counts
}

// asked is the indices of g asked of p, in the order queued, from what the writer holds for p,
// which it writes.
func (r *nodeRig) asked(p string, g GroupID) []string {
	var out []string
	for _, e := range r.drain(p, map[GroupID]string{g: "g"}) {
		for _, f := range strings.Fields(e) {
			if s, ok := strings.CutPrefix(f, "ask:g/"); ok {
				out = append(out, s)
			}
		}
	}
	return out
}

func allBits(n uint32) Bits {
	var b Bits
	for i := range n {
		b.Set(i)
	}
	return b
}

// TestAskCapHoldsBack: an offer of all 8 indices draws K + h asks; the next is held back, and the
// rest with it. Off, or for a group that is not coded, every index is asked.
func TestAskCapHoldsBack(t *testing.T) {
	g := rigGroup(1)
	for _, tc := range []struct {
		name      string
		h         int
		threshold int
		want      []string
	}{
		{"h0", 0, 4, []string{"0", "1", "2", "3"}},
		{"h2", 2, 4, []string{"0", "1", "2", "3", "4", "5"}},
		{"off", -1, 4, []string{"0", "1", "2", "3", "4", "5", "6", "7"}},
		{"not coded", 0, 8, []string{"0", "1", "2", "3", "4", "5", "6", "7"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, counts := capRig(t, tc.h, askRigCfg(), "B")
			r.threshold = tc.threshold
			r.n.Known(r.now, g)
			r.frame("B", Have{Group: g, Bits: allBits(8), Offer: true})
			if got := r.asked("B", g); !slices.Equal(got, tc.want) {
				t.Errorf("asked %v, want %v", got, tc.want)
			}
			if held := 8 - len(tc.want); counts["AskCapHeld"] != held {
				t.Errorf("AskCapHeld %d, want %d", counts["AskCapHeld"], held)
			}
		})
	}
}

// TestAskCapCountsHeldChunks: a chunk held takes a place of the cap as an ask open does.
func TestAskCapCountsHeldChunks(t *testing.T) {
	g := rigGroup(1)
	r, _ := capRig(t, 0, askRigCfg(), "B", "C")
	r.n.Known(r.now, g)
	r.frame("C", rigChunk(g, 7))
	r.drain("C", nil)
	r.frame("B", Have{Group: g, Bits: allBits(8), Offer: true})
	if got, want := r.asked("B", g), []string{"0", "1", "2"}; !slices.Equal(got, want) {
		t.Errorf("asked %v, want %v", got, want)
	}
}

// TestAskCapRetryNotCapped: the retry of an index after its window asks another announcer although
// the cap is full: it replaces an ask that did not come.
func TestAskCapRetryNotCapped(t *testing.T) {
	g := rigGroup(1)
	r, counts := capRig(t, 0, askRigCfg(), "B", "C", "D")
	r.n.Known(r.now, g)
	t0 := r.now
	r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
	r.now = t0.Add(150 * time.Millisecond)
	r.frame("B", Have{Group: g, Bits: bitsOf(1, 2, 3), Offer: true})
	r.frame("D", rigChunk(g, 5)) // held 1 + open 4: full
	r.frame("C", Have{Group: g, Bits: allBits(8), Offer: true})
	if got := r.asked("C", g); len(got) != 0 {
		t.Fatalf("asked C for %v with the cap full", got)
	}
	// 4, 6 and 7 are held back; 0 to 3 are in flight, MayAsk's to refuse, and 5 is held.
	heldBefore := counts["AskCapHeld"]
	if heldBefore != 3 {
		t.Errorf("AskCapHeld %d, want 3", heldBefore)
	}
	// Index 0's window has closed; 1, 2 and 3 are open and 5 is held: still full.
	r.now = t0.Add(r.n.cfg.Window + r.n.cfg.RetrySlack + time.Millisecond)
	r.n.now = r.now
	if r.n.askCapRoom(g) {
		t.Fatal("the cap has room at the retry")
	}
	r.n.retry(g, 0)
	if got, want := r.asked("C", g), []string{"0"}; !slices.Equal(got, want) {
		t.Errorf("the retry asked C for %v, want %v", got, want)
	}
	if counts["AskCapHeld"] != heldBefore {
		t.Errorf("the retry was held back: AskCapHeld %d, was %d", counts["AskCapHeld"], heldBefore)
	}
}

// TestAskCapRefillOnArrival: a chunk that arrives after the window of the asks closed frees their
// places, and the asks held back go out, in the order held, until the cap is full again.
func TestAskCapRefillOnArrival(t *testing.T) {
	g := rigGroup(1)
	r, counts := capRig(t, 0, askRigCfg(), "B")
	r.n.Known(r.now, g)
	t0 := r.now
	r.frame("B", Have{Group: g, Bits: allBits(8), Offer: true})
	if got := r.asked("B", g); len(got) != 4 {
		t.Fatalf("asked %v, want 4 indices", got)
	}
	r.now = t0.Add(r.n.cfg.Window + 10*time.Millisecond) // the windows closed; the retries are not due
	r.frame("B", rigChunk(g, 0))
	if got, want := r.asked("B", g), []string{"4", "5", "6"}; !slices.Equal(got, want) {
		t.Errorf("the refill asked %v, want %v", got, want)
	}
	if counts["AskCapRefill"] != 3 {
		t.Errorf("AskCapRefill %d, want 3", counts["AskCapRefill"])
	}
}

// TestAskCapRefillAtHeartbeat: with no chunk arriving, the heartbeat takes up what the cap held
// back once the windows closed.
func TestAskCapRefillAtHeartbeat(t *testing.T) {
	g := rigGroup(1)
	r, counts := capRig(t, 0, askRigCfg(), "B")
	r.n.Known(r.now, g)
	t0 := r.now
	r.frame("B", Have{Group: g, Bits: allBits(8), Offer: true})
	r.asked("B", g)
	r.n.Heartbeat(t0.Add(10*time.Millisecond), BeatLimits)
	if got := r.asked("B", g); len(got) != 0 {
		t.Fatalf("the heartbeat asked %v with the cap full", got)
	}
	r.n.Heartbeat(t0.Add(r.n.cfg.Window+10*time.Millisecond), BeatLimits)
	if got, want := r.asked("B", g), []string{"4", "5", "6", "7"}; !slices.Equal(got, want) {
		t.Errorf("the heartbeat asked %v, want %v", got, want)
	}
	if counts["AskCapRefill"] != 4 {
		t.Errorf("AskCapRefill %d, want 4", counts["AskCapRefill"])
	}
}

// TestAskCapHeldBackByLimits: an index the IHAVE limits held back is a new ask at the heartbeat,
// and the cap holds it back as well.
func TestAskCapHeldBackByLimits(t *testing.T) {
	g := rigGroup(1)
	cfg := askRigCfg()
	cfg.IHaveLimits, cfg.MaxIHaveMessages, cfg.MaxIHaveLength = true, 10, 2
	r, counts := capRig(t, 0, cfg, "B")
	r.n.Known(r.now, g)
	r.frame("B", Have{Group: g, Bits: allBits(8), Offer: true})
	if got, want := r.asked("B", g), []string{"0", "1"}; !slices.Equal(got, want) {
		t.Fatalf("asked %v, want %v", got, want)
	}
	r.n.Heartbeat(r.now.Add(10*time.Millisecond), BeatLimits)
	if got, want := r.asked("B", g), []string{"2", "3"}; !slices.Equal(got, want) {
		t.Errorf("the heartbeat asked %v, want %v", got, want)
	}
	if counts["AskCapHeld"] != 4 {
		t.Errorf("AskCapHeld %d, want 4", counts["AskCapHeld"])
	}
}

// TestAskCapPassesOverHeld: an index the IHAVE limits held back whose chunk came meanwhile is not
// the cap's to hold back at the heartbeat.
func TestAskCapPassesOverHeld(t *testing.T) {
	g := rigGroup(1)
	cfg := askRigCfg()
	cfg.IHaveLimits, cfg.MaxIHaveMessages, cfg.MaxIHaveLength = true, 10, 2
	r, counts := capRig(t, 0, cfg, "B", "C")
	r.n.Known(r.now, g)
	r.frame("B", Have{Group: g, Bits: allBits(8), Offer: true})
	r.asked("B", g)
	r.frame("C", rigChunk(g, 5))
	r.n.Heartbeat(r.now.Add(10*time.Millisecond), BeatLimits)
	if got, want := r.asked("B", g), []string{"2"}; !slices.Equal(got, want) {
		t.Errorf("the heartbeat asked %v, want %v", got, want)
	}
	if counts["AskCapHeld"] != 4 { // 3, 4, 6 and 7
		t.Errorf("AskCapHeld %d, want 4", counts["AskCapHeld"])
	}
}
