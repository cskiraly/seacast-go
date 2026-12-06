package seacast

import (
	"crypto/sha256"
	"encoding/binary"
	"slices"
	"testing"
)

// The push tie-break by hash (Config.HashRank): choose_push's rank of a peer for chunk i of g is the
// first 8 bytes, big-endian, of SHA-256(g ‖ i, 4 bytes big-endian ‖ the peer's node id), larger
// first, at the source and at a relay, so that peers tied on what they hold are taken in a different
// order for each chunk.

// hashHost is the rig with node ids: a peer's is SHA-256 of its name; U's is unknown.
type hashHost struct{ *nodeRig }

func (h hashHost) NodeID(p string) (NodeID, bool) { return sha256.Sum256([]byte(p)), p != "U" }

func hashRig(t *testing.T, cfg Config, peers ...string) *nodeRig {
	return newNodeRigWith(t, cfg, func(r *nodeRig) Host { return hashHost{r} }, func() Queue { return NewQueue(64, nil) },
		peers...)
}

// wantRank is the rank computed here, apart from the node's code.
func wantRank(g GroupID, i uint32, p string) uint64 {
	id := sha256.Sum256([]byte(p))
	b := append([]byte(g), byte(i>>24), byte(i>>16), byte(i>>8), byte(i))
	sum := sha256.Sum256(append(b, id[:]...))
	return binary.BigEndian.Uint64(sum[:8])
}

// TestHashRank: with HashRank each peer's rank is the hash, for each chunk, and a peer whose id is
// unknown ranks 0; the draws' other parts stay the rig's (Intn 0). Off, the rank is the rig's, 0.
func TestHashRank(t *testing.T) {
	for _, on := range []bool{true, false} {
		r := hashRig(t, Config{Duty: DutyForward, HashRank: on}, "B", "C", "U")
		for _, g := range []GroupID{rigGroup(1), rigGroup(2)} {
			for _, i := range []uint32{0, 1, 300} {
				c := r.n.pushChoice(g, i)
				for _, p := range []string{"B", "C"} {
					want := uint64(0)
					if on {
						want = wantRank(g, i, p)
					}
					if got := c.Rank(p); got != want {
						t.Errorf("HashRank %v: rank of %s for %x/%d is %d, want %d", on, p, g, i, got, want)
					}
					if got := c.Rank(p); got != want {
						t.Errorf("HashRank %v: rank of %s asked again is %d, want %d", on, p, got, want)
					}
				}
				if got := c.Rank("U"); got != 0 {
					t.Errorf("HashRank %v: rank of U, unknown, is %d, want 0", on, got)
				}
				if got := c.Intn(5); got != 0 {
					t.Errorf("HashRank %v: Intn gave %d, want the rig's 0", on, got)
				}
			}
		}
	}
	if wantRank(rigGroup(1), 0, "B") == wantRank(rigGroup(1), 1, "B") || wantRank(rigGroup(1), 0, "B") == wantRank(rigGroup(2), 0, "B") {
		t.Error("the hash does not depend on the chunk")
	}
}

// TestHashRankSource: the source's choice (nodeSourceEnv.Choice) takes the hash.
func TestHashRankSource(t *testing.T) {
	r := hashRig(t, Config{Duty: DutyForward, HashRank: true}, "B", "C")
	g := rigGroup(1)
	c := nodeSourceEnv[string]{n: r.n, g: g}.Choice(3)
	if got, want := c.Rank("B"), wantRank(g, 3, "B"); got != want {
		t.Errorf("the source's rank of B is %d, want %d", got, want)
	}
}

// TestHashRankRelay: a relay at R_NODE 1 takes chunk 0 of each of 8 groups from p and pushes it to
// the one of q, s and t whose hash for the chunk is largest; off, ties go to the larger peer, t,
// every time. The hash spreads the pushes over the peers.
func TestHashRankRelay(t *testing.T) {
	for _, on := range []bool{true, false} {
		r := hashRig(t, Config{Duty: DutyForward, RNode: 1, HashRank: on}, "p", "q", "s", "t")
		seen := map[string]bool{}
		for k := range byte(8) {
			g := rigGroup(10 + k)
			r.frame("p", rigChunk(g, 0))
			var pushed []string
			for _, p := range []string{"p", "q", "s", "t"} {
				if slices.Contains(chunksTo(r, p, g), "g/0") {
					pushed = append(pushed, p)
				}
			}
			want := "t"
			if on {
				want = slices.MaxFunc([]string{"q", "s", "t"}, func(a, b string) int {
					return cmpUint(wantRank(g, 0, a), wantRank(g, 0, b))
				})
			}
			if !slices.Equal(pushed, []string{want}) {
				t.Errorf("HashRank %v: group %d's chunk pushed to %q, want [%s]", on, k, pushed, want)
			}
			seen[want] = true
		}
		if on && len(seen) < 2 {
			t.Errorf("the hash chose %v for every group, want the pushes spread", seen)
		}
	}
}

func cmpUint(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// TestHashRankNeedsNodeIDs: NewNode refuses HashRank on a host without node ids (the plain rig).
func TestHashRankNeedsNodeIDs(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("NewNode took HashRank on a host without NodeIDs")
		}
	}()
	newNodeRig(t, Config{Duty: DutyForward, HashRank: true}, func() Queue { return NewQueue(8, nil) }, "B")
}
