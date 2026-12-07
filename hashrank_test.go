package seacast

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"slices"
	"strings"
	"testing"
)

// The push tie-break by hash (Config.PushTieBreak TieHash): choose_push's rank of a peer for chunk
// i of g is the first 8 bytes, big-endian, of SHA-256(g ‖ i, 4 bytes big-endian ‖ the peer's node
// id), larger first, at the source and at a relay, so that the order of peers tied on what they
// hold may differ from chunk to chunk.

// hashHost is the rig with node ids and a Draws authority of its own: a peer's id is SHA-256 of its
// name, U's is unknown, and lookups counts each peer's id lookups. The authority ranks a peer by
// authRank, which is not 0, so that a node that dropped it for 0 shows; its Intn gives intn's place
// (the rig's 0 when nil). Its other draws are the rig's.
type hashHost struct {
	*nodeRig
	lookups map[string]int
	intn    func(int) int
}

// authRank is the authority's rank of each peer.
var authRank = map[string]uint64{"B": 3, "C": 5, "D": 4, "E": 1, "U": 2, "p": 7, "q": 9, "s": 8, "t": 6}

func (h hashHost) NodeID(p string) (NodeID, bool) {
	h.lookups[p]++
	return sha256.Sum256([]byte(p)), p != "U"
}

func (h hashHost) PushChoice(GroupID, uint32) PushChoice[string] {
	intn := h.intn
	if intn == nil {
		intn = func(int) int { return 0 }
	}
	return PushChoice[string]{Rank: func(p string) uint64 { return authRank[p] }, Intn: intn}
}

// lastPlace is a draw that takes the last place it may.
func lastPlace(k int) int { return k - 1 }

// hashRig is the rig on a hashHost whose authority draws with intn.
func hashRig(t *testing.T, cfg Config, intn func(int) int, peers ...string) (*nodeRig, hashHost) {
	h := hashHost{lookups: map[string]int{}, intn: intn}
	r := newNodeRigWith(t, cfg, func(r *nodeRig) Host { h.nodeRig = r; return h }, func() Queue { return NewQueue(64, nil) },
		peers...)
	return r, h
}

// wantRank is the rank computed here, apart from the node's code.
func wantRank(g GroupID, i uint32, p string) uint64 {
	id := sha256.Sum256([]byte(p))
	b := append([]byte(g), byte(i>>24), byte(i>>16), byte(i>>8), byte(i))
	sum := sha256.Sum256(append(b, id[:]...))
	return binary.BigEndian.Uint64(sum[:8])
}

// TestTieHash: with TieHash each peer's rank is the hash, for each chunk, and its id is looked up
// once in a choice however often the choice asks; a peer whose id is unknown ranks 0. The
// authority's draw stays its own (Intn's last place). With TieDraws the rank is the authority's,
// which is not 0, and no id is looked up.
func TestTieHash(t *testing.T) {
	for _, on := range []bool{true, false} {
		r, h := hashRig(t, Config{Duty: DutyForward, PushTieBreak: tieBreak(on)}, lastPlace, "B", "C", "U")
		for _, g := range []GroupID{rigGroup(1), rigGroup(2)} {
			for _, i := range []uint32{0, 1, 300} {
				clear(h.lookups)
				c := r.n.pushChoice(g, i)
				for _, p := range []string{"B", "C", "U"} {
					want := authRank[p]
					switch {
					case on && p == "U":
						want = 0
					case on:
						want = wantRank(g, i, p)
					}
					for k := range 2 {
						if got := c.Rank(p); got != want {
							t.Errorf("TieHash %v: rank of %s for %x/%d, asked %d times, is %d, want %d", on, p, g, i, k+1, got, want)
						}
					}
					wantLookups := 0
					if on {
						wantLookups = 1
					}
					if h.lookups[p] != wantLookups {
						t.Errorf("TieHash %v: %s's id looked up %d times in one choice, want %d", on, p, h.lookups[p], wantLookups)
					}
				}
				if got := c.Intn(5); got != 4 {
					t.Errorf("TieHash %v: Intn(5) gave %d, want the authority's 4", on, got)
				}
			}
		}
	}
	if wantRank(rigGroup(1), 0, "B") == wantRank(rigGroup(1), 1, "B") || wantRank(rigGroup(1), 0, "B") == wantRank(rigGroup(2), 0, "B") {
		t.Error("the hash does not depend on the chunk")
	}
}

// TestTieHashSource: the source's plan (Publish at SourceR 1, to B, C, D and E) pushes each of 8
// chunks to the peer choose_push ranks first at the source: the fewest of the group's chunks pushed
// to it before, then the largest rank, then the larger peer. With TieHash the rank is the hash; with
// TieDraws, the authority's, which gives C, D, B and E in turn.
func TestTieHashSource(t *testing.T) {
	peers := []string{"B", "C", "D", "E"}
	g := rigGroup(1)
	for _, on := range []bool{true, false} {
		r, _ := hashRig(t, Config{Duty: DutyForward, SourceR: 1, PushTieBreak: tieBreak(on)}, nil, peers...)
		var shards []Chunk
		for i := range uint32(8) {
			shards = append(shards, rigChunk(g, i))
		}
		r.n.Publish(r.now, PublishInput{Shards: shards})
		want := map[string][]string{}
		pushed := map[string]int{}
		for i := range uint32(8) {
			rank := func(p string) uint64 {
				if on {
					return wantRank(g, i, p)
				}
				return authRank[p]
			}
			first := slices.MinFunc(peers, func(a, b string) int {
				return cmp.Or(cmp.Compare(pushed[a], pushed[b]), cmpUint(rank(b), rank(a)), cmp.Compare(b, a))
			})
			pushed[first]++
			want[first] = append(want[first], fmt.Sprintf("g/%d", i))
		}
		for _, p := range peers {
			var got []string
			for _, w := range chunksTo(r, p, g) {
				if strings.HasPrefix(w, "g/") {
					got = append(got, w)
				}
			}
			slices.Sort(got)
			if !slices.Equal(got, want[p]) {
				t.Errorf("TieHash %v: the source pushed %q to %s, want %q", on, got, p, want[p])
			}
		}
	}
}

// TestTieHashRelay: a relay at R_NODE 1 takes chunk 0 of each of 8 groups from p and pushes it to
// one of q, s and t, which hold nothing, so the draw's pool is all three in rank order. A draw of
// the first place pushes to the peer of the largest hash, and one of the last place to that of the
// smallest; with TieDraws, to the authority's first (q) and last (t). The hash spreads the pushes
// over the peers. It shows that a relay's rank is the hash and that the draw takes a place in its
// order. It does not show that the hash changes whom a relay pushes to with a uniform draw (the
// node's own): that draw takes each peer of the pool as often whatever their order, so there the
// rank orders only the pool and the peers behind it.
func TestTieHashRelay(t *testing.T) {
	for _, last := range []bool{false, true} {
		var intn func(int) int
		if last {
			intn = lastPlace
		}
		for _, on := range []bool{true, false} {
			r, _ := hashRig(t, Config{Duty: DutyForward, RNode: 1, PushTieBreak: tieBreak(on)}, intn, "p", "q", "s", "t")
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
				rank := func(a, b string) int { return cmpUint(authRank[a], authRank[b]) }
				if on {
					rank = func(a, b string) int { return cmpUint(wantRank(g, 0, a), wantRank(g, 0, b)) }
				}
				want := slices.MaxFunc([]string{"q", "s", "t"}, rank)
				if last {
					want = slices.MinFunc([]string{"q", "s", "t"}, rank)
				}
				if !slices.Equal(pushed, []string{want}) {
					t.Errorf("TieHash %v, last place %v: group %d's chunk pushed to %q, want [%s]", on, last, k, pushed, want)
				}
				seen[want] = true
			}
			if on && len(seen) < 2 {
				t.Errorf("last place %v: the hash chose %v for every group, want the pushes spread", last, seen)
			}
		}
	}
}

// tieBreak is TieHash when hash is set, else TieDraws.
func tieBreak(hash bool) PushTieBreak {
	if hash {
		return TieHash
	}
	return TieDraws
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

// TestTieHashNeedsNodeIDs: NewNode refuses TieHash on a host without node ids (the plain rig),
// with its own message.
func TestTieHashNeedsNodeIDs(t *testing.T) {
	const want = "seacast: Config.PushTieBreak is TieHash on a host without NodeIDs"
	defer func() {
		if got := recover(); got != want {
			t.Errorf("setting up a node with TieHash on a host without NodeIDs panicked with %v, want %q", got, want)
		}
	}()
	newNodeRig(t, Config{Duty: DutyForward, PushTieBreak: TieHash}, func() Queue { return NewQueue(8, nil) }, "B")
}
