package seacast

import (
	"slices"
	"testing"
	"time"
)

// One ask per peer per group (Config.OneAskPerPeer): at most one ask of a group open at each peer,
// from the ask until its chunk comes from that peer or its window runs. An offer draws one ask and
// holds back the rest; a retry goes to an announcer with no ask of the group open, or waits for
// one to come free; a peer comes free at its chunk's arrival or at its ask's retry, and the
// group's waiting retries go first, then its held-back indices.

// oneRig is capRig with one ask per peer on.
func oneRig(t *testing.T, h int, peers ...string) (*nodeRig, map[string]int) {
	cfg := askRigCfg()
	cfg.OneAskPerPeer = true
	return capRig(t, h, cfg, peers...)
}

// TestOneAskOffer: an offer of all 8 indices draws one ask and holds back the other 7. Off, every
// index is asked and the node notes nothing.
func TestOneAskOffer(t *testing.T) {
	g := rigGroup(1)
	for _, tc := range []struct {
		name string
		on   bool
		want []string
		held int
	}{
		{"on", true, []string{"0"}, 7},
		{"off", false, []string{"0", "1", "2", "3", "4", "5", "6", "7"}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := askRigCfg()
			cfg.OneAskPerPeer = tc.on
			r, counts := capRig(t, -1, cfg, "B")
			r.n.Known(r.now, g)
			r.frame("B", Have{Group: g, Bits: allBits(8), Offer: true})
			if got := r.asked("B", g); !slices.Equal(got, tc.want) {
				t.Errorf("asked %v, want %v", got, tc.want)
			}
			if counts["OneAskHeld"] != tc.held {
				t.Errorf("OneAskHeld %d, want %d", counts["OneAskHeld"], tc.held)
			}
			if !tc.on && (r.n.oneOpen != nil || len(r.n.capped) != 0) {
				t.Errorf("off, the node noted %v and held back %v", r.n.oneOpen, r.n.capped)
			}
		})
	}
}

// TestOneAskOfferers: a second offerer is asked for the first index drawn that may be asked, past
// the one in flight at the first; an index in flight is not held back, before or after.
func TestOneAskOfferers(t *testing.T) {
	g := rigGroup(1)
	r, counts := oneRig(t, -1, "B", "C", "D")
	r.n.Known(r.now, g)
	r.frame("D", Have{Group: g, Bits: bitsOf(3), Offer: true})
	r.frame("B", Have{Group: g, Bits: allBits(8), Offer: true})
	r.frame("C", Have{Group: g, Bits: allBits(8), Offer: true})
	for p, want := range map[string][]string{"D": {"3"}, "B": {"0"}, "C": {"1"}} {
		if got := r.asked(p, g); !slices.Equal(got, want) {
			t.Errorf("asked %s for %v, want %v", p, got, want)
		}
	}
	if counts["OneAskHeld"] != 11 { // B's 1, 2 and 4 to 7, C's 2 and 4 to 7; 0 and 3 were in flight
		t.Errorf("OneAskHeld %d, want 11", counts["OneAskHeld"])
	}
	if got, want := r.n.capped, []cappedGroup{{g, []uint32{1, 2, 4, 5, 6, 7}}}; !slices.EqualFunc(got, want,
		func(a, b cappedGroup) bool { return a.g == b.g && slices.Equal(a.idx, b.idx) }) {
		t.Errorf("held back %v, want %v", got, want)
	}
}

// TestOneAskFreedOnArrival: a chunk the peer pushed leaves its ask open; the chunk asked frees it,
// and the next index held back is asked of it.
func TestOneAskFreedOnArrival(t *testing.T) {
	g := rigGroup(1)
	r, counts := oneRig(t, -1, "B")
	r.n.Known(r.now, g)
	r.frame("B", Have{Group: g, Bits: allBits(8), Offer: true})
	r.asked("B", g)
	r.frame("B", rigChunk(g, 7))
	if got := r.asked("B", g); len(got) != 0 {
		t.Fatalf("asked %v with the ask of 0 open", got)
	}
	r.frame("B", rigChunk(g, 0))
	if got, want := r.asked("B", g), []string{"1"}; !slices.Equal(got, want) {
		t.Errorf("asked %v, want %v", got, want)
	}
	if counts["OneAskFreed"] != 1 {
		t.Errorf("OneAskFreed %d, want 1", counts["OneAskFreed"])
	}
	if counts["OneAskHeld"] != 7 {
		t.Errorf("OneAskHeld %d, want 7: a later try counts nothing", counts["OneAskHeld"])
	}
}

// TestOneAskWindowFrees: at the retry of an ask whose chunk did not come, the index goes to an
// announcer not yet tried, and the peer whose window ran is free for the next index held back.
func TestOneAskWindowFrees(t *testing.T) {
	g := rigGroup(1)
	r, counts := oneRig(t, -1, "B", "C")
	r.n.Known(r.now, g)
	r.frame("B", Have{Group: g, Bits: allBits(8), Offer: true})
	r.asked("B", g)
	r.now = r.now.Add(10 * time.Millisecond)
	r.frame("C", Have{Group: g, Bits: bitsOf(0), Offer: true})
	if got := r.asked("C", g); len(got) != 0 {
		t.Fatalf("asked C for %v with 0 in flight", got)
	}
	r.advance(r.n.cfg.Window + r.n.cfg.RetrySlack) // the retry of 0
	if got, want := r.asked("C", g), []string{"0"}; !slices.Equal(got, want) {
		t.Errorf("the retry asked C for %v, want %v", got, want)
	}
	if got, want := r.asked("B", g), []string{"1"}; !slices.Equal(got, want) {
		t.Errorf("asked B for %v, want %v", got, want)
	}
	if counts["OneAskFreed"] != 1 {
		t.Errorf("OneAskFreed %d, want 1", counts["OneAskFreed"])
	}
}

// TestOneAskRetryWaits: a retry that finds every announcer with an ask of the group open waits, and
// goes to the first to come free: at its chunk's arrival, uncapped as a retry is, or at the
// heartbeat once its window has run.
func TestOneAskRetryWaits(t *testing.T) {
	g := rigGroup(1)
	for _, tc := range []struct {
		name      string
		h, k      int
		heartbeat bool
		freed     int
	}{
		{"arrival", -1, 4, false, 1},
		{"arrival, cap full", 0, 2, false, 1},
		{"heartbeat", -1, 4, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, counts := oneRig(t, tc.h, "B", "C")
			r.threshold = tc.k
			r.n.Known(r.now, g)
			t0 := r.now
			r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
			r.asked("B", g)
			r.now = t0.Add(100 * time.Millisecond)
			r.frame("C", Have{Group: g, Bits: bitsOf(0, 2), Offer: true})
			if got, want := r.asked("C", g), []string{"2"}; !slices.Equal(got, want) {
				t.Fatalf("asked C for %v, want %v", got, want)
			}
			r.now = t0.Add(210 * time.Millisecond) // B's ask of 0 has run its window
			r.frame("B", Have{Group: g, Bits: bitsOf(1), Offer: true})
			if got, want := r.asked("B", g), []string{"1"}; !slices.Equal(got, want) {
				t.Fatalf("asked B for %v, want %v", got, want)
			}
			r.advance(t0.Add(r.n.cfg.Window + r.n.cfg.RetrySlack + time.Millisecond).Sub(r.now)) // the retry of 0
			if got := append(r.asked("B", g), r.asked("C", g)...); len(got) != 0 {
				t.Fatalf("the retry asked %v with B and C busy", got)
			}
			if counts["OneAskHeld"] != 1 || counts["RetryDeferred"] == 0 {
				t.Errorf("OneAskHeld %d, want 1; RetryDeferred %d", counts["OneAskHeld"], counts["RetryDeferred"])
			}
			if n := r.retryTimers(); n != 3 {
				t.Errorf("%d retry timers armed, want 3, one per ask: a retry waiting has none", n)
			}
			if tc.heartbeat {
				r.now = t0.Add(310 * time.Millisecond) // C's ask of 2 has run its window
				r.n.Heartbeat(r.now, BeatLimits)
			} else {
				r.now = t0.Add(260 * time.Millisecond)
				r.n.now = r.now
				if tc.h >= 0 && r.n.askCapRoom(g) {
					t.Fatal("the cap has room")
				}
				r.frame("C", rigChunk(g, 2))
			}
			if got, want := r.asked("C", g), []string{"0"}; !slices.Equal(got, want) {
				t.Errorf("asked C for %v, want %v", got, want)
			}
			if got := r.asked("B", g); len(got) != 0 {
				t.Errorf("asked B for %v with its ask of 1 open", got)
			}
			if counts["OneAskFreed"] != tc.freed {
				t.Errorf("OneAskFreed %d, want %d", counts["OneAskFreed"], tc.freed)
			}
			if len(r.n.oneWait) != 0 {
				t.Errorf("still waiting: %v", r.n.oneWait)
			}
		})
	}
}

func (r *nodeRig) retryTimers() int {
	n := 0
	for _, k := range r.timers {
		if k == TimerRetry {
			n++
		}
	}
	return n
}

// TestOneAskWaitingFirst: when a peer comes free, the group's waiting retries go before its
// indices held back: at its chunk's arrival, and at another's once its window has run.
func TestOneAskWaitingFirst(t *testing.T) {
	g := rigGroup(1)
	for _, windowRan := range []bool{false, true} {
		r, _ := oneRig(t, -1, "B", "C")
		r.n.Known(r.now, g)
		r.frame("B", Have{Group: g, Bits: allBits(8), Offer: true})
		r.asked("B", g)
		r.n.holdIndex(&r.n.oneWait, g, 5) // a retry of 5 waiting
		if windowRan {
			r.now = r.now.Add(r.n.cfg.Window) // B's ask of 0 has run its window; its retry is not due
			r.frame("C", rigChunk(g, 7))
		} else {
			r.frame("B", rigChunk(g, 0))
		}
		if got, want := r.asked("B", g), []string{"5"}; !slices.Equal(got, want) {
			t.Errorf("window ran %v: asked %v, want %v", windowRan, got, want)
		}
	}
}

// TestOneAskOffRetry: off, an ask's retry takes up nothing the ask cap held back.
func TestOneAskOffRetry(t *testing.T) {
	g := rigGroup(1)
	r, counts := capRig(t, 0, askRigCfg(), "B")
	r.n.Known(r.now, g)
	r.frame("B", Have{Group: g, Bits: allBits(8), Offer: true})
	r.asked("B", g)
	r.advance(r.n.cfg.Window + r.n.cfg.RetrySlack)
	for _, i := range r.asked("B", g) {
		if i >= "4" {
			t.Errorf("the retry asked %s, held back", i)
		}
	}
	if counts["AskCapRefill"] != 0 {
		t.Errorf("AskCapRefill %d, want 0", counts["AskCapRefill"])
	}
}

// TestOneAskOutstanding: the retry's and the last resort's announcers pass over a peer with an ask
// of the group open, whatever its index, until its window runs; the last resort's ask is noted.
func TestOneAskOutstanding(t *testing.T) {
	g := rigGroup(1)
	for _, on := range []bool{true, false} {
		cfg := askRigCfg()
		cfg.OneAskPerPeer = on
		r, _ := capRig(t, -1, cfg, "B")
		r.n.Known(r.now, g)
		r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
		r.asked("B", g)
		env := nodeRetryEnv[string]{n: r.n, parked: true}
		if got := env.Outstanding("B", g, 1); got != on {
			t.Errorf("on %v: outstanding %v with the ask of 0 open", on, got)
		}
		r.now = r.now.Add(r.n.cfg.Window)
		r.n.now = r.now
		if env.Outstanding("B", g, 1) {
			t.Errorf("on %v: outstanding once the window has run", on)
		}
		if !env.Enqueue("B", g, 1) {
			t.Fatalf("on %v: the queue refused the ask", on)
		}
		if got := r.n.askOpen("B", g); got != on {
			t.Errorf("on %v: the last resort's ask open %v", on, got)
		}
	}
}

// TestOneAskForget: a link's close drops its peer's open asks; an expiry drops the group's open asks
// and its waiting retries.
func TestOneAskForget(t *testing.T) {
	g, h := rigGroup(1), rigGroup(2)
	r, _ := oneRig(t, -1, "B", "C")
	r.n.Known(r.now, g)
	r.n.Known(r.now, h)
	r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true}, Have{Group: h, Bits: bitsOf(0), Offer: true})
	r.frame("C", Have{Group: g, Bits: bitsOf(1), Offer: true})
	r.n.holdIndex(&r.n.oneWait, g, 5)
	r.n.holdIndex(&r.n.oneWait, h, 5)
	r.n.LinkDown(r.now, Link{end: r.n.ends["B"]})
	if r.n.askOpen("B", g) || r.n.askOpen("B", h) || !r.n.askOpen("C", g) {
		t.Errorf("after B's close: open %v", r.n.oneOpen)
	}
	r.n.Expire(r.now, g)
	if r.n.askOpen("C", g) {
		t.Errorf("after g's expiry: open %v", r.n.oneOpen)
	}
	if len(r.n.oneWait) != 1 || r.n.oneWait[0].g != h {
		t.Errorf("after g's expiry: waiting %v", r.n.oneWait)
	}
}
