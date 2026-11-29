package seacast

import (
	"fmt"
	"slices"
	"testing"
)

// TestGossipCount: min(eligible, max(D_LAZY, floor(GOSSIP_FACTOR·eligible))).
func TestGossipCount(t *testing.T) {
	for _, c := range []struct {
		eligible, dLazy int
		factor          float64
		want            int
	}{
		{0, 6, 0.25, 0}, {3, 6, 0.25, 3}, {6, 6, 0.25, 6}, {10, 6, 0.25, 6}, {28, 6, 0.25, 7}, {40, 6, 0.25, 10},
		{3, 2, 0.25, 2}, {5, 0, 0.5, 2}, {4, 1, 1, 4},
	} {
		if got := gossipCount(c.eligible, c.dLazy, c.factor); got != c.want {
			t.Errorf("GossipCount(%d, %d, %v) = %d, want %d", c.eligible, c.dLazy, c.factor, got, c.want)
		}
	}
}

// gossipString writes Gossip's result as "group:indices" items, g and h named.
func gossipString(ids []GroupBits, g, h GroupID) string {
	var s []string
	for _, gb := range ids {
		name := "?"
		switch gb.Group {
		case g:
			name = "g"
		case h:
			name = "h"
		}
		s = append(s, fmt.Sprintf("%s:%v", name, gb.Bits.Indices()))
	}
	return fmt.Sprint(s)
}

// TestGossipHistory: the chunks of the windows kept, by group, the current window first; a shift
// starts a window and drops the oldest beyond the count; a group removed leaves every window.
func TestGossipHistory(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{7}, 0)
	h := NewGroupID(TypePayload, [32]byte{8}, 0)
	var x GossipHistory
	if !x.Empty() || x.Gossip() != nil {
		t.Fatalf("a new history: empty %v, gossip %v; want empty, nothing", x.Empty(), x.Gossip())
	}
	x.Put(g, 1)
	x.Put(h, 0)
	x.Put(g, 0)
	for _, c := range []struct {
		step string
		do   func()
		want string
	}{
		{"three put", func() {}, "[g:[0 1] h:[0]]"},
		{"shifted, and h/2 put", func() { x.Shift(3); x.Put(h, 2) }, "[h:[0 2] g:[0 1]]"},
		{"shifted twice more", func() { x.Shift(3); x.Shift(3) }, "[h:[2]]"},
	} {
		c.do()
		if got := gossipString(x.Gossip(), g, h); got != c.want || x.Empty() {
			t.Fatalf("%s: gossip %s, empty %v; want %s, not empty", c.step, got, x.Empty(), c.want)
		}
	}
	x.Shift(3)
	if !x.Empty() || x.Gossip() != nil {
		t.Fatalf("shifted past every chunk: empty %v, gossip %v; want empty, nothing", x.Empty(), x.Gossip())
	}
	x.Put(g, 3)
	x.Shift(3)
	x.Put(h, 4)
	x.Put(g, 5)
	x.RemoveGroup(g)
	if got := gossipString(x.Gossip(), g, h); got != "[h:[4]]" {
		t.Fatalf("g removed: gossip %s, want [h:[4]]", got)
	}
	x.RemoveGroup(h)
	if !x.Empty() {
		t.Fatalf("both removed: not empty")
	}
}

// fakeGossipEnv is a GossipEnv that logs its sample sizes and offers. Its draw takes the last n,
// and it offers every group but skip; peer q's interest is interest, the others' all.
type fakeGossipEnv struct {
	eligible []string
	skip     GroupID
	q        string
	interest *Bits
	samples  []int
	offers   []string
}

func (e *fakeGossipEnv) Eligible() []string { return e.eligible }
func (e *fakeGossipEnv) Sample(ps []string, n int) []string {
	e.samples = append(e.samples, n)
	return ps[len(ps)-n:]
}
func (e *fakeGossipEnv) Gossiped(g GroupID) bool { return g != e.skip }
func (e *fakeGossipEnv) Interest(p string, _ GroupID) *Bits {
	if p == e.q {
		return e.interest
	}
	return nil
}
func (e *fakeGossipEnv) Announce(p string, _ GroupID, b Bits) {
	e.offers = append(e.offers, fmt.Sprintf("%s %v", p, b.Indices()))
}

// TestSendGossip: a group the heartbeat offers goes as an offer less what the peer holds, was
// pushed or lies outside its interest; an empty offer is not sent, nor a group it doesn't offer.
func TestSendGossip(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{7}, 0)
	h := NewGroupID(TypePayload, [32]byte{8}, 0)
	x := NewGroupID(TypePayload, [32]byte{9}, 0)
	peers, pushed := PeerHoldings[string]{}, Pushes[string]{}
	var held, all Bits
	held.Set(0)
	peers.Absorb("q", g, held, false, false, 1)
	peers.Absorb("q", h, held, false, false, 1)
	e, _ := pushed.Entry("q", g)
	e.Bits.Set(1)
	var interest Bits
	for _, i := range []uint32{0, 1, 2, 3} {
		interest.Set(i)
		all.Set(i)
	}
	all.Set(4)
	env := &fakeGossipEnv{skip: x, q: "q", interest: &interest}
	sendGossip(env, peers, pushed, "q", []GroupBits{{g, all}, {h, held}, {x, all}})
	if want := []string{"q [2 3]"}; !slices.Equal(env.offers, want) {
		t.Fatalf("offered %q, want %q", env.offers, want)
	}
	env.offers = nil
	sendGossip(env, peers, pushed, "r", []GroupBits{{g, held}, {x, all}})
	if want := []string{"r [0]"}; !slices.Equal(env.offers, want) {
		t.Fatalf("offered %q to r, want %q", env.offers, want)
	}
}

// TestHeartbeatGossip: the history's chunks go to gossipCount of the eligible, as drawn, and the
// history moves on: kept for two windows here, a chunk is offered at two heartbeats, then not.
func TestHeartbeatGossip(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{7}, 0)
	env := &fakeGossipEnv{eligible: []string{"a", "b", "c", "d", "e"}}
	var x GossipHistory
	x.Put(g, 0)
	for beat, want := range [][]string{{"d [0]", "e [0]"}, {"d [0]", "e [0]"}, nil} {
		env.offers = nil
		heartbeatGossip(env, &x, PeerHoldings[string]{}, Pushes[string]{}, 1, 0.5, 2)
		if !slices.Equal(env.offers, want) {
			t.Fatalf("heartbeat %d: offered %q, want %q", beat+1, env.offers, want)
		}
	}
	if !slices.Equal(env.samples, []int{2, 2, 2}) || !x.Empty() {
		t.Fatalf("samples of %v, history empty %v; want 2 each heartbeat, empty", env.samples, x.Empty())
	}
}
