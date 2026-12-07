package seacast

import (
	"testing"
	"time"
)

// fakeDropGroupEnv is a dropGroupEnv that logs the groups whose queued traffic it discards.
type fakeDropGroupEnv struct{ log []string }

func (e *fakeDropGroupEnv) DiscardQueued(g GroupID) { e.log = append(e.log, "discard "+beyondName(g)) }

// TestDropGroup: A1 and B2 are in the gossip history; p's paced job offers A1 and B2, q's A1. A is
// dropped: its queued traffic goes, A1 leaves the history and both jobs, and B2 stays in each; q's
// job, left with nothing, stays queued.
func TestDropGroup(t *testing.T) {
	var h gossipHistory
	h.Put(tieA, 1)
	h.Put(tieB, 2)
	var a, b Bits
	a.Set(1)
	b.Set(2)
	var pq paceQueue[string]
	at := time.Unix(100, 0)
	pq.Push("p", []groupBits{{Group: tieA, Bits: a}, {Group: tieB, Bits: b}}, at)
	pq.Push("q", []groupBits{{Group: tieA, Bits: a}}, at)
	env := &fakeDropGroupEnv{}
	dropGroup(env, &h, &pq, tieA)
	if len(env.log) != 1 || env.log[0] != "discard A" {
		t.Fatalf("log %q, want [discard A]", env.log)
	}
	if g := h.Gossip(); len(g) != 1 || g[0].Group != tieB || !g[0].Bits.Has(2) {
		t.Fatalf("gossip %v, want B2 alone", g)
	}
	if pq.Len() != 2 || len(pq.jobs[0].IDs) != 1 || pq.jobs[0].IDs[0].Group != tieB || len(pq.jobs[1].IDs) != 0 {
		t.Fatalf("paced jobs %v; want p's with B2 alone, then q's with none", pq.jobs)
	}
}
