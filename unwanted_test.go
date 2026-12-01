package seacast

import (
	"slices"
	"testing"
)

// unwantedHost is the rig's host with the ids each end's peer said it doesn't want.
type unwantedHost struct {
	*nodeRig
	ids map[End]map[string]bool
}

func (h *unwantedHost) Unwanted(end End, id string) bool { return h.ids[end][id] }

// TestServeUnwanted: an ask of a chunk whose id the asker said it doesn't want goes unanswered
// (seacast.md §4.5's unwanted[p]); without that, the same ask is answered.
func TestServeUnwanted(t *testing.T) {
	for _, unwanted := range []bool{true, false} {
		var host *unwantedHost
		r := newNodeRigWith(t, Config{}, func(r *nodeRig) Host {
			host = &unwantedHost{nodeRig: r, ids: map[End]map[string]bool{}}
			return host
		}, func() Queue { return NewQueue(64, nil) }, "p", "q")
		g := rigGroup(1)
		names := map[GroupID]string{g: "g"}
		c0, c1 := rigChunk(g, 0), rigChunk(g, 1)
		r.frame("q", c0, c1)
		r.drain("p", names)
		r.drain("q", names)
		if unwanted {
			host.ids[r.n.ends["p"]] = map[string]bool{r.ChunkID(c0): true}
		}

		r.frame("p", Want{Group: g, Bits: bitsOf(0, 1)})
		got := r.drain("p", names)
		if !slices.Contains(got, "g/1:answer") {
			t.Errorf("unwanted %v: written to p for its WANT of 0 and 1: %q, no answer of 1", unwanted, got)
		}
		if answered0 := slices.Contains(got, "g/0:answer"); answered0 == unwanted {
			t.Errorf("unwanted %v: written to p for its WANT of 0 and 1: %q, chunk 0 answered %v", unwanted, got,
				answered0)
		}
	}
}
