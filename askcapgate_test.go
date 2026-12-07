package seacast

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestAskCapAtGate: with K = 2 and the ask cap on, B offers indices 0 to 3 of a group while its gate
// is shut, and the gate's opening asks 0 and 1 of B and holds back 2 and 3 for the cap's take-up.
// That holds for the gate's ledger (the installed
// block commits g) and for a dropped tie (the block commits row, under the same root, and not g: C's
// tie to g goes, and the gate's retry asks each of its indices). Once the asks' windows have closed
// with no chunk, the heartbeat asks B for 2 and 3, the cap's refill.
func TestAskCapAtGate(t *testing.T) {
	var key [32]byte
	key[0] = 1
	g, row := NewGroupID(TypePayload, key, 0), NewGroupID(TypeRow, key, 1)
	for _, tc := range []struct {
		name      string
		committed GroupID
		tie       bool
	}{{"ledger", g, false}, {"dropped tie", row, true}} {
		t.Run(tc.name, func(t *testing.T) {
			r, counts, whys := startRig(t, 0, Config{AskCap: true})
			r.threshold = 2
			r.gateShut = true
			r.frame("B", Have{Group: g, Bits: bitsOf(0, 1, 2, 3), Offer: true})
			if tc.tie {
				for i := range uint32(4) {
					c := rigChunk(g, i)
					if adm, _ := r.n.Admit(r.now, r.n.ends["C"], c, r.ChunkID(c)); adm != AdmitTiedOnly {
						t.Fatalf("C's chunk %d of g with its gate shut: %v, want tied only", i, adm)
					}
				}
			}
			if got := r.asked("B", g); len(got) != 0 {
				t.Fatalf("asked B for %v with the gate shut", got)
			}
			r.gateShut = false
			r.n.BlockInstalled(r.now, key, tc.committed)
			r.written()
			if got := r.asked("B", g); !slices.Equal(got, []string{"0", "1"}) || counts["AskCapHeld"] != 2 ||
				!slices.Equal(*whys, []AskWhy{AskWhyGate, AskWhyGate}) {
				t.Fatalf("the gate's opening asked B for %v with reasons %v, AskCapHeld %d; want 0 and 1 for the gate, and 2",
					got, *whys, counts["AskCapHeld"])
			}
			if len(r.n.capped) != 1 || r.n.capped[0].g != g || !slices.Equal(r.n.capped[0].idx, []uint32{2, 3}) {
				t.Fatalf("held back %s, want 2 and 3 of g", heldBack(r.n.capped))
			}
			r.n.Heartbeat(r.now.Add(r.n.cfg.Window+10*time.Millisecond), BeatLimits)
			if got := r.asked("B", g); !slices.Equal(got, []string{"2", "3"}) || counts["AskCapRefill"] != 2 ||
				len(r.n.capped) != 0 {
				t.Fatalf("the heartbeat once the windows closed asked B for %v, AskCapRefill %d, held back %s; want 2 and 3, 2, and none",
					got, counts["AskCapRefill"], heldBack(r.n.capped))
			}
		})
	}
}

// TestAskCapAtGateRetry: the cap holds a first ask at the gate, not a retry, and holds nothing of a
// group the retry passes over. With K = 2 and the cap on:
//   - retry: the node asked X for index 0 two windows ago (no chunk came) and for 1 and 2 just now,
//     which fills the cap. B offers 0 to 3 while the gate is shut. The gate's opening asks B for 0, a
//     retry, as seacast-rs's may_ask lets an index asked before through; 1 and 2 have asks in
//     flight; 3, a first ask, is held back.
//   - expired: with the cap full the same way, C's copy of index 3 is tied while the gate is shut,
//     and B offers 3. The group expires once the gate is open: drop_stale_waits drops C's tie, and
//     its retry of 3, of a group expired, asks neither B nor C and counts no hold.
func TestAskCapAtGateRetry(t *testing.T) {
	var key [32]byte
	key[0] = 1
	g := NewGroupID(TypePayload, key, 0)
	setup := func(t *testing.T) (*nodeRig, map[string]int, *[]AskWhy) {
		r, counts, whys := startRig(t, 0, Config{AskCap: true})
		r.threshold = 2
		w := r.n.cfg.Window
		r.n.asks.MayAsk(g, 0, "X", r.now.Add(-2*w), w)
		r.n.asks.MayAsk(g, 1, "X", r.now, w)
		r.n.asks.MayAsk(g, 2, "X", r.now, w)
		return r, counts, whys
	}
	t.Run("retry", func(t *testing.T) {
		r, counts, whys := setup(t)
		r.gateShut = true
		r.frame("B", Have{Group: g, Bits: bitsOf(0, 1, 2, 3), Offer: true})
		if got := r.asked("B", g); len(got) != 0 {
			t.Fatalf("asked B for %v with the gate shut", got)
		}
		r.gateShut = false
		r.n.BlockInstalled(r.now, key, g)
		r.written()
		if got := r.asked("B", g); !slices.Equal(got, []string{"0"}) || counts["AskCapHeld"] != 1 ||
			!slices.Equal(*whys, []AskWhy{AskWhyGate}) {
			t.Errorf("the gate's opening asked B for %v with reasons %v, AskCapHeld %d; want 0 for the gate, and 1",
				got, *whys, counts["AskCapHeld"])
		}
		if len(r.n.capped) != 1 || r.n.capped[0].g != g || !slices.Equal(r.n.capped[0].idx, []uint32{3}) {
			t.Errorf("held back %s, want 3 of g", heldBack(r.n.capped))
		}
	})
	t.Run("expired", func(t *testing.T) {
		r, counts, _ := setup(t)
		r.gateShut = true
		c := rigChunk(g, 3)
		if adm, _ := r.n.Admit(r.now, r.n.ends["C"], c, r.ChunkID(c)); adm != AdmitTiedOnly {
			t.Fatalf("C's chunk 3 of g with its gate shut: %v, want tied only", adm)
		}
		r.frame("B", Have{Group: g, Bits: bitsOf(3), Offer: true})
		r.gateShut = false
		r.n.Expire(r.now, g)
		r.written()
		if b, c := r.asked("B", g), r.asked("C", g); len(b) != 0 || len(c) != 0 || counts["AskCapHeld"] != 0 {
			t.Errorf("the tie's retry of an expired group asked B for %v and C for %v, AskCapHeld %d; want nothing, and 0",
				b, c, counts["AskCapHeld"])
		}
	})
}

// TestAskCapAtGateFull: with the cap full, the gate holds a first ask back before the retry looks
// for an announcer, so that the ask takes neither route past the cap: with OneAskPerPeer and B's ask
// of g open, the wait for B to come free (OneAskHeld); with B parked for g, the last resort. With
// K = 2 and the cap on, the node asked X for 1 and 2 just now, and B offers 3 while the gate is
// shut. The gate's opening asks nothing and holds 3 back for the refill.
func TestAskCapAtGateFull(t *testing.T) {
	var key [32]byte
	key[0] = 1
	g := NewGroupID(TypePayload, key, 0)
	for _, tc := range []struct {
		name  string
		cfg   Config
		block func(r *nodeRig)
		route string // the counter of the route past the cap
	}{
		{"busy", Config{AskCap: true, OneAskPerPeer: true}, func(r *nodeRig) {
			r.n.oneOpen = map[peerGroup[string]]openAsk{{"B", g}: {i: 1, at: r.now}}
		}, "OneAskHeld"},
		{"parked", Config{AskCap: true, LastResort: true}, func(r *nodeRig) {
			r.n.promises.Park("B", g, r.now.Add(time.Minute))
		}, "LastResort"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, counts, _ := startRig(t, 0, tc.cfg)
			r.threshold = 2
			w := r.n.cfg.Window
			r.n.asks.MayAsk(g, 1, "X", r.now, w)
			r.n.asks.MayAsk(g, 2, "X", r.now, w)
			r.gateShut = true
			r.frame("B", Have{Group: g, Bits: bitsOf(3), Offer: true})
			tc.block(r)
			r.gateShut = false
			r.n.BlockInstalled(r.now, key, g)
			r.written()
			if got := r.asked("B", g); len(got) != 0 || counts["AskCapHeld"] != 1 || counts[tc.route] != 0 {
				t.Errorf("the gate's opening asked B for %v, AskCapHeld %d, %s %d; want nothing, 1, and 0",
					got, counts["AskCapHeld"], tc.route, counts[tc.route])
			}
			if len(r.n.capped) != 1 || r.n.capped[0].g != g || !slices.Equal(r.n.capped[0].idx, []uint32{3}) {
				t.Errorf("held back %s, want 3 of g", heldBack(r.n.capped))
			}
		})
	}
}

// heldBack prints the cap's held-back indices, by group number.
func heldBack(cs []cappedGroup) string {
	var b strings.Builder
	for k, c := range cs {
		fmt.Fprintf(&b, "group %d: %v; ", k, c.idx)
	}
	return b.String()
}
