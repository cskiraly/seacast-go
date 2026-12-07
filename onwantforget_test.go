package seacast

import (
	"strings"
	"testing"
)

// The answer counts against the retransmission limit (serveTx) cap a live group's answers per chunk
// and peer, and they go: a group's at its expiry, and a peer's when its link ends.
func TestServeCountsForgotten(t *testing.T) {
	setup := func(t *testing.T) (*ftRig, GroupID, Chunk) {
		r, _ := newFTRigAuth(t, 4)
		r.n.cfg.Retransmissions = 2
		g := rigGroup(1)
		c := rigChunk(g, 0)
		r.n.keep(c)
		return r, g, c
	}
	ask := func(r *ftRig, g GroupID, c Chunk, times int) {
		for range times {
			fr := r.n.Begin(r.now, r.n.ends["B"])
			fr.Asks([]WireAsk{{WireID: r.ChunkID(c), Cell: Projection{Group: g, Index: 0}}})
			fr.End(HostParts{})
		}
	}
	answers := func(r *ftRig) int {
		k := 0
		for _, l := range r.rec.lines {
			if strings.HasPrefix(l, "admit") {
				k++
			}
		}
		return k
	}
	t.Run("limit", func(t *testing.T) {
		r, g, c := setup(t)
		ask(r, g, c, 3)
		if k := answers(r); k != 2 {
			t.Fatalf("%d answers, want 2 (lines %v)", k, r.rec.lines)
		}
	})
	t.Run("expiry", func(t *testing.T) {
		r, g, c := setup(t)
		ask(r, g, c, 1)
		if len(r.n.serveTx[g]) != 1 {
			t.Fatalf("counts of g %v, want one", r.n.serveTx[g])
		}
		r.n.Expire(r.now, g)
		if _, ok := r.n.serveTx[g]; ok || len(r.n.serveTx) != 0 {
			t.Fatalf("counts after g's expiry: %v", r.n.serveTx)
		}
	})
	t.Run("link", func(t *testing.T) {
		r, g, c := setup(t)
		ask(r, g, c, 1)
		r.n.LinkDown(r.now, Link{end: r.n.ends["B"]})
		if len(r.n.serveTx) != 0 {
			t.Fatalf("counts after B's link ended: %v", r.n.serveTx)
		}
	})
}
