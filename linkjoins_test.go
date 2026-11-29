package seacast

import (
	"slices"
	"testing"
)

// linkJoinsHost is a meshHost that answers JoinedByLink with on, for every type.
type linkJoinsHost struct {
	*meshHost
	on bool
}

func (h linkJoinsHost) JoinedByLink(TypeID) bool { return h.on }

// TestLinkJoins: under JoinedByLink, a host's LinkJoins says whether B, linked and not subscribed,
// counts as joined: where it says no, B's WANT of a chunk the node holds isn't served; C, subscribed,
// is joined either way.
func TestLinkJoins(t *testing.T) {
	g := rigGroup(1)
	for _, on := range []bool{false, true} {
		var h *meshHost
		r := newNodeRigWith(t, Config{Duty: DutyForward, JoinedByLink: true},
			func(nr *nodeRig) Host { h = newMeshHost(nr); return linkJoinsHost{h, on} },
			func() Queue { return NewQueue(64, nil) }, "B", "C")
		h.subscribe("C", true)
		r.frame("C", rigChunk(g, 0))
		r.drain("B", nil)
		if got := r.n.joined("B", TypePayload); got != on {
			t.Errorf("LinkJoins %v: B joined %v", on, got)
		}
		if !r.n.joined("C", TypePayload) {
			t.Errorf("LinkJoins %v: C, subscribed, not joined", on)
		}
		r.frame("B", Want{Group: g, Bits: bitsOf(0)})
		got := chunksTo(r, "B", g)
		if want := map[bool][]string{false: nil, true: {"g/0:answer"}}[on]; !slices.Equal(got, want) {
			t.Errorf("LinkJoins %v: B got %q, want %q", on, got, want)
		}
	}
}
