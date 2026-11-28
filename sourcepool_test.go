package seacast

import (
	"slices"
	"testing"
)

// poolHost is a host mesh whose source pushes to push and offers to offer (its source_pool).
type poolHost struct {
	*meshHost
	push, offer []string
}

func (h *poolHost) Pool(q PushQuery) []string {
	switch {
	case q.Source && q.Offer:
		return h.offer
	case q.Source:
		return h.push
	}
	return h.meshHost.Pool(q)
}

// poolRig is a source at R_NODE r on a host mesh of B and E, every peer subscribed, whose pushes go
// to B, C and D (a wide first hop) and whose offers go to the mesh.
func poolRig(t *testing.T, r int, paced bool) *nodeRig {
	var h *poolHost
	n := newNodeRigWith(t, Config{Duty: DutyForward, RNode: r, Paced: paced},
		func(nr *nodeRig) Host {
			h = &poolHost{meshHost: newMeshHost(nr), push: []string{"B", "C", "D"}, offer: []string{"B", "E"}}
			return h
		},
		func() Queue { return NewQueue(64, nil) }, "B", "C", "D", "E")
	for _, p := range []string{"B", "C", "D", "E"} {
		h.subscribe(p, true)
	}
	h.mesh["B"], h.mesh["E"] = true, true
	for _, p := range []string{"B", "C", "D", "E"} {
		n.drain(p, nil)
	}
	return n
}

// TestSourcePoolOffer: with Paced, the source pushes its one chunk to D, first of its pushes' pool by
// the rank, and once D acknowledges it, offers it to its source_pool, B and E, not to C, which its
// pushes' pool has and its offers' pool hasn't.
func TestSourcePoolOffer(t *testing.T) {
	g := rigGroup(1)
	r := poolRig(t, 1, true)
	r.n.Publish(r.now, PublishInput{Shards: []Chunk{rigChunk(g, 0)}})
	if got := chunksTo(r, "D", g); !slices.Equal(got, []string{"g/0"}) {
		t.Fatalf("D got %q, want the push", got)
	}
	for _, p := range []string{"B", "C", "E"} {
		r.drain(p, nil)
	}
	r.frame("D", Have{Group: g, Bits: bitsOf(0)})
	want := map[string][]string{"B": {"offer:g[0]"}, "C": nil, "E": {"offer:g[0]"}}
	for _, p := range []string{"B", "C", "E"} {
		if got := chunksTo(r, p, g); !slices.Equal(got, want[p]) {
			t.Errorf("after the acknowledgement %s got %q, want %q", p, got, want[p])
		}
	}
}

// TestSourcePoolOwes: the source pushes its chunk to B, C and D; only B's push, B being in the
// source_pool, would owe an offer if the queue refused it.
func TestSourcePoolOwes(t *testing.T) {
	g := rigGroup(1)
	r := poolRig(t, 3, false)
	r.n.Publish(r.now, PublishInput{Shards: []Chunk{rigChunk(g, 0)}})
	for p, want := range map[string]bool{"B": true, "C": false, "D": false} {
		found := false
		for {
			b, ok := r.pop(p)
			if !ok {
				break
			}
			for _, it := range b.Entry.Items {
				if c, ok := it.Msg.(Chunk); ok && c.Group == g {
					found = true
					if owes := it.Marks&MarkOweOffer != 0; owes != want {
						t.Errorf("%s's push owes an offer: %v, want %v", p, owes, want)
					}
				}
			}
			r.done(p, b)
		}
		if !found {
			t.Errorf("%s was not pushed the chunk", p)
		}
	}
}

// TestBeyondOwesNothing: D, beyond the budget, has its queue full with chunk 1 when chunk 0 comes:
// the push refused owes no offer, D being outside the relation, and is not recorded as pushed.
func TestBeyondOwesNothing(t *testing.T) {
	g := rigGroup(1)
	var h *beyondHost
	r := newNodeRigWith(t, Config{Duty: DutyForward, RNode: 1},
		func(nr *nodeRig) Host {
			h = &beyondHost{meshHost: newMeshHost(nr), beyond: []string{"D"}}
			return h
		},
		func() Queue { return NewQueue(1, nil) }, "B", "D", "S")
	h.subscribe("B", true)
	h.mesh["B"] = true
	for _, p := range []string{"B", "D", "S"} {
		r.drain(p, nil)
	}
	r.frame("S", rigChunk(g, 1))
	r.drain("B", nil)
	r.drain("S", nil)
	r.frame("S", rigChunk(g, 0))
	if got := chunksTo(r, "D", g); !slices.Equal(got, []string{"g/1"}) {
		t.Errorf("D got %q, want chunk 1 alone, and no offer of 0", got)
	}
	if e := r.n.pushed.Of("D", g); e == nil || e.Bits.Has(0) || !e.Bits.Has(1) {
		t.Errorf("D's push record %+v, want 1 and not 0", e)
	}
}

// rankDraws is Draws with announcer ranks.
type rankDraws struct {
	Draws[string]
	rank map[string]uint64
}

func (d rankDraws) AnnouncerRank(_ GroupID, _ uint32, p string) uint64 { return d.rank[p] }

// TestAnnouncerRank: B, C and D offered chunk 0, outside its ordered list: the announcers come in
// the draws' rank, larger first, and without a rank in the peers' order, last first.
func TestAnnouncerRank(t *testing.T) {
	g := rigGroup(1)
	r := newNodeRig(t, Config{Duty: DutyForward}, func() Queue { return NewQueue(64, nil) }, "B", "C", "D")
	for _, p := range []string{"B", "C", "D"} {
		r.n.offers.Add(p, g, 0)
	}
	delete(r.n.offers.lists, chunkKey{g, 0})
	if got := (nodeRetryEnv[string]{n: r.n}).Announcers(g, 0); !slices.Equal(got, []string{"D", "C", "B"}) {
		t.Errorf("announcers without a rank %q, want [D C B]", got)
	}
	r.n.draws = rankDraws{Draws: r.n.draws, rank: map[string]uint64{"B": 2, "C": 3, "D": 1}}
	if got := (nodeRetryEnv[string]{n: r.n}).Announcers(g, 0); !slices.Equal(got, []string{"C", "B", "D"}) {
		t.Errorf("announcers by rank %q, want [C B D]", got)
	}
}
