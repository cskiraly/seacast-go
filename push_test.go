package seacast

import (
	"slices"
	"testing"
	"time"
)

// The forward and choose_push, case by case from seacast-lite.md §5.2 and §5.3 and seacast.md
// §4.4: the budget that covers everyone; fewest known first, the union of holding and pushes,
// ties by the rank and then the peer; the proof guard; the lower-half draw; the forward's holders,
// sender, interest and completion; and the offer's bitmap.

var (
	pGroup = NewGroupID(TypePayload, [32]byte{2}, 0)
	pNow   = time.Unix(1000, 0)
)

func pHave(peers peerHoldings[string], p string, is ...uint32) *PeerHolding {
	e := peers.Entry(p, pGroup)
	for _, i := range is {
		e.Bits.Set(i)
	}
	return e
}

func pPush(pushed pushes[string], p string, ago time.Duration, is ...uint32) {
	e, _ := pushed.Entry(p, pGroup)
	for _, i := range is {
		e.Bits.Set(i)
	}
	e.First = pNow.Add(-ago)
}

func pRank(r map[string]uint64) func(string) uint64 { return func(p string) uint64 { return r[p] } }

func noDraw(t *testing.T) func(int) int {
	return func(int) int { t.Fatal("a draw where none is due"); return 0 }
}

func TestChoosePushAll(t *testing.T) {
	peers, pushed := peerHoldings[string]{}, pushes[string]{}
	pPush(pushed, "m", time.Second, 0, 1) // the guard would demote it
	var demoted []string
	c := PushChoice[string]{Rank: pRank(nil), Intn: noDraw(t), Now: pNow, GuardGrace: 100 * time.Millisecond,
		GuardPushes: 2, Demoted: func(p string) { demoted = append(demoted, p) }}
	cands := []string{"x", "m", "a"}
	if got := choosePush(peers, pushed, pGroup, cands, 3, false, c); !slices.Equal(got, cands) || len(demoted) != 0 {
		t.Fatalf("got %v, demoted %v; want the candidates as given and no guard", got, demoted)
	}
}

func TestChoosePushFewest(t *testing.T) {
	peers, pushed := peerHoldings[string]{}, pushes[string]{}
	pHave(peers, "a", 0, 1, 2, 3)
	pHave(peers, "b", 0, 1)
	pHave(peers, "c", 0)
	pPush(pushed, "c", 0, 0) // already in c's holding: the union stays 1
	pPush(pushed, "d", 0, 1, 2, 3)
	if k := knownTo(peers, pushed, "c", pGroup); k != 1 {
		t.Fatalf("c known %d, want 1", k)
	}
	c := PushChoice[string]{Rank: pRank(map[string]uint64{"f": 9, "h": 5, "e": 5}), Intn: noDraw(t)}
	got := choosePush(peers, pushed, pGroup, []string{"a", "b", "c", "d", "e", "f", "h"}, 2, true, c)
	if want := []string{"f", "h", "e", "c", "b", "d", "a"}; !slices.Equal(got, want) {
		t.Fatalf("order %v, want %v: fewest first, then the larger rank, then the larger peer", got, want)
	}
}

func TestChoosePushGuard(t *testing.T) {
	peers, pushed := peerHoldings[string]{}, pushes[string]{}
	pPush(pushed, "m", 300*time.Millisecond, 0, 1) // mute: no holding at all
	pPush(pushed, "h", 300*time.Millisecond, 0, 1)
	pHave(peers, "h", 2)
	pHave(peers, "x", 0, 1, 2)
	pHave(peers, "y", 0, 1, 2, 3)
	pPush(pushed, "w", 50*time.Millisecond, 0, 1) // within the grace
	pPush(pushed, "s", 300*time.Millisecond, 0)   // below the pushes
	var demoted []string
	c := PushChoice[string]{Rank: pRank(map[string]uint64{"h": 2, "x": 1}), Intn: noDraw(t), Now: pNow,
		GuardGrace: 200 * time.Millisecond, GuardPushes: 2, Demoted: func(p string) { demoted = append(demoted, p) }}
	cands := []string{"m", "h", "x", "y"}
	for range 2 {
		if got := choosePush(peers, pushed, pGroup, cands, 2, true, c); !slices.Equal(got, []string{"h", "x", "y", "m"}) {
			t.Fatalf("order %v, want h, x, y, then m, demoted", got)
		}
	}
	if !slices.Equal(demoted, []string{"m"}) || !pushed.Of("m", pGroup).Demoted {
		t.Fatalf("demoted %v, want m, once and marked", demoted)
	}
	for _, p := range []string{"h", "w", "s"} {
		if guardFails(peers, pushed, p, pGroup, c) {
			t.Fatalf("%s demoted: a holding, the grace or the pushes should keep it", p)
		}
	}
	c.GuardGrace = 0
	if got := choosePush(peers, pushed, pGroup, cands, 2, true, c); got[0] != "m" {
		t.Fatalf("order %v without the guard, want m first (2 known)", got)
	}
}

func TestChoosePushLowerHalf(t *testing.T) {
	peers, pushed := peerHoldings[string]{}, pushes[string]{}
	pPush(pushed, "u", 0, 0) // an under-reporter: what we pushed it, nothing more
	for p, n := range map[string]uint32{"a": 2, "b": 3, "c": 6, "d": 7, "e": 8} {
		h := pHave(peers, p)
		for i := range n {
			h.Bits.Set(i)
		}
	}
	pPush(pushed, "z", 300*time.Millisecond, 0, 1) // demoted, with 2 known
	var args []int
	draws := []int{2, 1}
	c := PushChoice[string]{Rank: pRank(nil), Now: pNow, GuardGrace: 200 * time.Millisecond, GuardPushes: 2,
		Intn: func(n int) int {
			args = append(args, n)
			if len(draws) == 0 {
				return 0
			}
			d := min(draws[0], n-1) // kept in range, so a wrong pool fails the test rather than panics
			draws = draws[1:]
			return d
		}}
	// Ranked: u 1, a 2, b 3, c 6, d 7, e 8, then z. The median of the six not demoted is b's 3, so
	// the pool is u, a, b. The first draw takes place 2 of 3 (b, swapping u to the back); the second
	// place 1 of the 2 left (a, u): u.
	got := choosePush(peers, pushed, pGroup, []string{"e", "z", "d", "c", "b", "a", "u"}, 2, false, c)
	if want := []string{"b", "u", "a", "c", "d", "e", "z"}; !slices.Equal(got, want) || !slices.Equal(args, []int{3, 2}) {
		t.Fatalf("order %v, draws over %v; want %v over 3, 2", got, args, want)
	}
}

func TestForward(t *testing.T) {
	peers, pushed := peerHoldings[string]{}, pushes[string]{}
	pHave(peers, "s", 4) // the sender, which told us first
	pHave(peers, "h", 4) // another holder
	pHave(peers, "c").Complete = true
	pushers := []string{"s", "h", "x", "y", "n", "c", "q"}
	wants := func(p string) bool { return p != "n" }
	c := PushChoice[string]{Rank: pRank(map[string]uint64{"x": 2, "y": 1}), Intn: func(int) int { return 0 }}
	for _, tc := range []struct {
		rNode       int
		push, offer []string
	}{
		{3, []string{"x"}, []string{"y"}},      // two holders leave one push
		{2, nil, []string{"x", "y"}},           // none: all offered, in rank order
		{5, []string{"x", "y"}, []string(nil)}, // enough for both: as given
	} {
		push, offer := forward(peers, pushed, pGroup, 4, "q", pushers, tc.rNode, wants, c)
		if !slices.Equal(push, tc.push) || !slices.Equal(offer, tc.offer) {
			t.Fatalf("R_NODE %d: push %v, offer %v; want %v, %v (not q, the sender; not n, no interest; not c, complete)",
				tc.rNode, push, offer, tc.push, tc.offer)
		}
	}
}

func TestOfferBits(t *testing.T) {
	peers, pushed := peerHoldings[string]{}, pushes[string]{}
	pPush(pushed, "p", 0, 1)
	pHave(peers, "p", 2)
	var bits, interest Bits
	for _, i := range []uint32{0, 1, 2, 3} {
		bits.Set(i)
	}
	for _, i := range []uint32{0, 1, 2} {
		interest.Set(i)
	}
	if got := offerBits(peers, pushed, "p", pGroup, bits, &interest).Indices(); !slices.Equal(got, []uint32{0}) {
		t.Fatalf("offered %v, want 0: not pushed, not held, within interest", got)
	}
	if got := offerBits(peers, pushed, "p", pGroup, bits, nil).Indices(); !slices.Equal(got, []uint32{0, 3}) {
		t.Fatalf("offered %v with interest ALL, want 0 and 3", got)
	}
}
