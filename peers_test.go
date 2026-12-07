package seacast

import (
	"slices"
	"testing"
)

// TestPeerHoldings is the peers' holdings and the node's pushes: an entry made once and read back,
// a missing one read as nil without being made, the claimants of one group only, a peer forgotten
// whole, and a heartbeat that ages every entry and drops those at zero (telling which, and what each
// held), and a peer with none left.
func TestPeerHoldings(t *testing.T) {
	var k1, k2 [32]byte
	k2[0] = 1
	g, h := NewGroupID(TypePayload, k1, 0), NewGroupID(TypePayload, k2, 0)

	ph := peerHoldings[string]{}
	if ph.Of("a", g) != nil || len(ph) != 0 {
		t.Fatal("a read made an entry")
	}
	a := ph.Entry("a", g)
	a.Bits.Set(3)
	a.TTL = 2
	if ph.Entry("a", g) != a || !ph.Of("a", g).Bits.Has(3) {
		t.Fatal("a second Entry made another")
	}
	ph.Entry("b", g).ClaimAll = true
	ph.Entry("c", h).ClaimAll = true
	ph.Entry("c", g).TTL = 1
	if got := ph.Claimants(g); !slices.Equal(got, []string{"b"}) {
		t.Fatalf("claimants of g %v, want [b]", got)
	}
	ph.Entry("b", g).TTL = 1
	ph.Entry("b", g).Bits.Set(7)
	ph.Entry("c", h).TTL = 5
	var gone []string
	ph.Age(func(p string, x GroupID, held Bits) {
		if x != g {
			t.Fatalf("%s's entry of another group went", p)
		}
		if want := map[string][]uint32{"b": {7}, "c": nil}[p]; !slices.Equal(held.Indices(), want) {
			t.Fatalf("%s's entry went holding %v, want %v", p, held.Indices(), want)
		}
		if ph.Of(p, x) != nil {
			t.Fatalf("%s's entry was told of before it went", p)
		}
		gone = append(gone, p)
	})
	slices.Sort(gone)
	if !slices.Equal(gone, []string{"b", "c"}) || ph.Of("a", g).TTL != 1 || ph.Of("c", h).TTL != 4 {
		t.Fatalf("aged: gone %v, a's TTL %d, c's of h %d", gone, ph.Of("a", g).TTL, ph.Of("c", h).TTL)
	}
	if ph.Of("c", g) != nil {
		t.Fatal("c's entry of g stayed beside its entry of h")
	}
	if _, ok := ph["b"]; ok {
		t.Fatal("a peer with no entry left stayed")
	}
	ph.Forget("c")
	if ph.Of("c", h) != nil || ph.Of("a", g) == nil {
		t.Fatal("Forget dropped the wrong peer")
	}

	pu := pushes[string]{}
	e, made := pu.Entry("a", g)
	if !made || pu.Of("a", g) != e {
		t.Fatal("a first push entry not made")
	}
	e.TTL = 1
	if _, made := pu.Entry("a", g); made {
		t.Fatal("a second push entry made")
	}
	pu.Age()
	if pu.Of("a", g) != nil || len(pu) != 0 {
		t.Fatal("a push entry at zero stayed")
	}
	pu.Entry("b", h)
	pu.Forget("b")
	if len(pu) != 0 {
		t.Fatal("Forget left a push")
	}
}
