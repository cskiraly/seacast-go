package seacast

import (
	"fmt"
	"slices"
	"testing"
)

// TestWantsFromMe: a peer wants a chunk unless it claimed the group complete, holds the chunk, was
// pushed it, or the chunk is outside its interest.
func TestWantsFromMe(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{7}, 0)
	peers, pushed := PeerHoldings[string]{}, Pushes[string]{}
	var held, interest Bits
	held.Set(0)
	peers.Absorb("q", g, held, false, false, 1)
	peers.Absorb("x", g, nil, false, true, 1)
	e, _ := pushed.Entry("q", g)
	e.Bits.Set(1)
	for _, i := range []uint32{0, 1, 2} {
		interest.Set(i)
	}
	for _, c := range []struct {
		p        string
		i        uint32
		interest *Bits
		want     bool
	}{
		{"q", 0, &interest, false}, {"q", 1, &interest, false}, {"q", 2, &interest, true}, {"q", 3, &interest, false},
		{"q", 3, nil, true}, {"x", 2, nil, false}, {"r", 0, &interest, true},
	} {
		if got := WantsFromMe(peers, pushed, c.p, g, c.i, c.interest); got != c.want {
			t.Errorf("WantsFromMe(%s, %d, interest %v) = %v, want %v", c.p, c.i, c.interest != nil, got, c.want)
		}
	}
}

// sendsString writes sends as "peer+index" items.
func sendsString(sends []SourceSend[string]) string {
	var s []string
	for _, x := range sends {
		s = append(s, fmt.Sprintf("%s%d", x.Peer, x.Index))
	}
	return fmt.Sprint(s)
}

// TestCopyOrder: the first copy of every chunk in index order, then each later copy of the chunks
// that have one; a chunk with no target has no send.
func TestCopyOrder(t *testing.T) {
	if got := copyOrder[string](nil); got != nil {
		t.Fatalf("no chunks: %v, want none", got)
	}
	got := sendsString(copyOrder([][]string{{"a", "b"}, nil, {"c"}, {"b", "a", "c"}}))
	if want := "[a0 c2 b3 b0 a3 c3]"; got != want {
		t.Fatalf("sends %s, want %s", got, want)
	}
}

// fakeSourceEnv is a SourceEnv over the peers a, b, c and d: a's interest lacks chunk 3; the
// tie-break ranks d over c over b over a; the draw takes the last place left; and each push noted is
// recorded in pushed and logged.
type fakeSourceEnv struct {
	g      GroupID
	pushed Pushes[string]
	notes  []string
}

func (e *fakeSourceEnv) Pool(uint32) []string { return []string{"a", "b", "c", "d"} }
func (e *fakeSourceEnv) Interest(p string) *Bits {
	if p != "a" {
		return nil
	}
	var b Bits
	for _, i := range []uint32{0, 1, 2} {
		b.Set(i)
	}
	return &b
}
func (e *fakeSourceEnv) Choice(uint32) PushChoice[string] {
	return PushChoice[string]{
		Rank: func(p string) uint64 { return map[string]uint64{"a": 1, "b": 2, "c": 3, "d": 4}[p] },
		Intn: func(n int) int { return n - 1 },
	}
}
func (e *fakeSourceEnv) NotePush(p string, i uint32) {
	en, _ := e.pushed.Entry(p, e.g)
	en.Bits.Set(i)
	e.notes = append(e.notes, fmt.Sprintf("%s%d", p, i))
}

// TestSourcePlan: each chunk, in index order, goes to the 2 that ChoosePush ranks first at the
// source among the peers that want it, each choice counting the pushes noted before it; the sends
// go in copyOrder. Peer d claimed the group complete, c holds chunk 1, and a's interest lacks 3:
//   - chunk 0: a, b and c want it, knowing 0, 0 and 1: b and a;
//   - chunk 1: a and b, within the budget, as the pool lists them;
//   - chunk 2: a, b and c, knowing 2, 2 and 1: c and b;
//   - chunk 3: b and c, within the budget.
func TestSourcePlan(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{7}, 0)
	peers := PeerHoldings[string]{}
	var one Bits
	one.Set(1)
	peers.Absorb("c", g, one, false, false, 1)
	peers.Absorb("d", g, nil, false, true, 1)
	env := &fakeSourceEnv{g: g, pushed: Pushes[string]{}}
	targets, sends := sourcePlan(env, peers, env.pushed, g, 4, 2)
	if got, want := fmt.Sprint(targets), "[[b a] [a b] [c b] [b c]]"; got != want {
		t.Fatalf("targets %s, want %s", got, want)
	}
	if got, want := sendsString(sends), "[b0 a1 c2 b3 a0 b1 b2 c3]"; got != want {
		t.Fatalf("sends %s, want %s", got, want)
	}
	if want := []string{"b0", "a0", "a1", "b1", "c2", "b2", "b3", "c3"}; !slices.Equal(env.notes, want) {
		t.Fatalf("pushes noted %q, want %q", env.notes, want)
	}
}
