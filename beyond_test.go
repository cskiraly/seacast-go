package seacast

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

// fakeBeyondEnv is a BeyondEnv that logs the asks unqueued and the promises closed, by tie_test's
// group names, and closes the offers as a binding's close_promises does.
type fakeBeyondEnv struct {
	offers *Offers[string]
	log    []string
}

func beyondName(g GroupID) string { return tieGroupNames[slices.Index(tieGroups, g)] }

func (e *fakeBeyondEnv) Unqueue(g GroupID, i uint32) {
	e.log = append(e.log, fmt.Sprintf("unqueue %s%d", beyondName(g), i))
}
func (e *fakeBeyondEnv) ClosePromises(g GroupID, i uint32) {
	e.log = append(e.log, fmt.Sprintf("close %s%d", beyondName(g), i))
	e.offers.Close(g, i)
}

// TestDropBeyond: p offered A1, A6 and A9, q A3 and B7; the node asked p for A2, q for A8, and p
// for B6 and B10; p is tied for A6, q for A2 and A7. A's count is 6 now: A6 (offered, at the
// count), A8 (asked) and A9 (offered), in index order, each leave the queue, their tries go and
// their promises close, and p's tie to A6 and q's to A7 go. A1, A2, A3 and B's stay. Then B's count
// is 6: B6 (asked, at the count), B7 (offered) and B10 (asked) go, and nothing is left offered of
// B.
func TestDropBeyond(t *testing.T) {
	var offers Offers[string]
	for _, o := range []struct {
		p string
		g GroupID
		i uint32
	}{{"p", tieA, 1}, {"p", tieA, 6}, {"p", tieA, 9}, {"q", tieA, 3}, {"q", tieB, 7}} {
		offers.Add(o.p, o.g, o.i)
	}
	var asks Asks[string]
	now := time.Unix(100, 0)
	asks.MayAsk(tieA, 2, "p", now, time.Second)
	asks.MayAsk(tieA, 8, "q", now, time.Second)
	asks.MayAsk(tieB, 6, "p", now, time.Second)
	asks.MayAsk(tieB, 10, "p", now, time.Second)
	var ties Ties[string]
	tieAll(t, &ties, newFakeTieEnv(), "p A 6", "q A 2", "q A 7")
	env := &fakeBeyondEnv{offers: &offers}
	dropBeyond(env, &offers, &asks, &ties, tieA, 6)
	want := []string{"unqueue A6", "close A6", "unqueue A8", "close A8", "unqueue A9", "close A9"}
	if !slices.Equal(env.log, want) {
		t.Fatalf("A: log %q, want %q", env.log, want)
	}
	if !offers.Offered("p", tieA, 1) || offers.Offered("p", tieA, 6) || offers.Offered("p", tieA, 9) ||
		!offers.Offered("q", tieA, 3) || !offers.Offered("q", tieB, 7) {
		t.Fatalf("A: offers %v; want p's A1, q's A3 and B7 alone", offers.offered)
	}
	_, a2 := asks.Tried(tieA, 2, "p")
	_, a8 := asks.Tried(tieA, 8, "q")
	_, b6 := asks.Tried(tieB, 6, "p")
	if !a2 || a8 || !b6 {
		t.Fatalf("A: tried A2 %v, A8 %v, B6 %v; want true, false, true", a2, a8, b6)
	}
	if ties.Tied("p", tieA, 6) || !ties.Tied("q", tieA, 2) || ties.Tied("q", tieA, 7) {
		t.Fatalf("A: ties %v; want q's A2 alone", ties.tied)
	}
	env.log = nil
	dropBeyond(env, &offers, &asks, &ties, tieB, 6)
	want = []string{"unqueue B6", "close B6", "unqueue B7", "close B7", "unqueue B10", "close B10"}
	if !slices.Equal(env.log, want) {
		t.Fatalf("B: log %q, want %q", env.log, want)
	}
	_, b10 := asks.Tried(tieB, 10, "p")
	if offers.Offered("q", tieB, 7) || b10 || !offers.Offered("p", tieA, 1) {
		t.Fatalf("B: q's B7 %v, tried B10 %v, p's A1 %v; want false, false, true", offers.Offered("q", tieB, 7), b10,
			offers.Offered("p", tieA, 1))
	}
}
