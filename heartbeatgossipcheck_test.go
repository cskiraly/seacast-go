package seacast

import (
	"cmp"
	"math/rand"
	"slices"
	"testing"
)

// gossipEligibleInRef is the heartbeat's gossip check as it was at 6007582 (payload.go), when it built
// the family's out-pushees and in-pushers to ask whether p is among them; the reference that
// TestGossipEligibleMatchesReference compares gossipEligibleIn against.
func gossipEligibleInRef[P cmp.Ordered](n *Node[P], p P, t TypeID, fam FamilyID) bool {
	if !n.joined(p, t) {
		return false
	}
	switch {
	case n.cfg.Relations: // at M = 1, the family's one colour
		return !slices.Contains(n.rel.OutPushees(t, fam, 0), p) && !slices.Contains(n.rel.InPushers(t, fam, 0), p)
	case n.dutyFor(t) == DutyForward:
		return false
	}
	return true
}

// TestGossipEligibleMatchesReference: the gossip check answers as the reference for every peer (linked
// and joined, linked on another type only, and unknown), every family 0 to 3 and two types, over
// random relations: push out, push in, both or neither for each link, family and colour (colour 1
// too, which the check must ignore), with the node's relations on and, in every fourth round, off.
func TestGossipEligibleMatchesReference(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	peers := []string{"B", "C", "D", "E", "Y", "Z"}
	seen := map[bool]int{}
	for round := 0; round < 300; round++ {
		r := custSiteRig(t)
		// Y has a link record on the column type with relations but no JOIN; Z is unknown.
		for _, p := range peers[:5] {
			l := r.n.rel.link(p, TypeColumn)
			for fam := FamilyID(0); fam < 4; fam++ {
				for c := Colour(0); c < 2; c++ {
					switch rng.Intn(4) {
					case 1:
						l.pushOut[relPair{fam, c}] = struct{}{}
					case 2:
						l.pushIn[relPair{fam, c}] = struct{}{}
					case 3:
						l.pushOut[relPair{fam, c}] = struct{}{}
						l.pushIn[relPair{fam, c}] = struct{}{}
					}
				}
			}
		}
		r.n.rel.changed() // the relations changed past the methods that tell the kept lists
		if round%4 == 3 {
			r.n.cfg.Relations = false
		}
		for _, typ := range []TypeID{TypeColumn, TypePayload} {
			for fam := FamilyID(0); fam < 4; fam++ {
				for _, p := range peers {
					got, want := r.n.gossipEligibleIn(p, typ, fam), gossipEligibleInRef(r.n, p, typ, fam)
					if got != want {
						t.Fatalf("round %d (relations %v): gossipEligibleIn(%s, %d, %d) = %v, the reference %v",
							round, r.n.cfg.Relations, p, typ, fam, got, want)
					}
					if r.n.cfg.Relations && typ == TypeColumn && r.n.joined(p, typ) {
						seen[got]++
					}
				}
			}
		}
	}
	// Both answers of the relations' branch, for joined peers, came up.
	if seen[true] == 0 || seen[false] == 0 {
		t.Fatalf("joined peers with relations: %d eligible, %d not; the test must reach both", seen[true], seen[false])
	}
}
