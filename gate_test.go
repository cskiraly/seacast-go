package seacast

import (
	"slices"
	"testing"
)

// fakeGateEnv is a GateEnv over fakeTieEnv's groups and log: a copy resumed, the asks before the
// gate tested and the ledger read are logged, and the ledger of a group is ledger's.
type fakeGateEnv struct {
	*fakeTieEnv
	ledger map[GroupID][]uint32
}

func (e *fakeGateEnv) Resume(w Waiting[string]) {
	e.logf("resume %s %s%d", w.Peer, e.name[w.Chunk.Group], w.Chunk.Index)
}
func (e *fakeGateEnv) DropOutside(g GroupID) { e.logf("outside %s", e.name[g]) }
func (e *fakeGateEnv) Ledger(g GroupID) []uint32 {
	e.logf("ledger %s", e.name[g])
	return e.ledger[g]
}

// TestOpenGate: under r1, p's copies of A1 and A0 and q's of C0 and B2 are kept, and q is tied for
// A3 and p for D1 besides. First the cells' form: the header opens A and B. A's and B's copies
// resume in the order they came, then the ties to A and B release: each sender's park lifts, its
// count clears, and each index not held (A1 is) is its offer again. Then A's asks before the gate
// are tested and its ledger retried, then B's. C's copy and tie, and D's tie, wait. Then the
// payload's form, every group under r1 with C the one committed: C's copy resumes, D's tie is a
// forgery's, dropped with a retry, C's tie releases, and C's ledger is read. Nothing is left.
func TestOpenGate(t *testing.T) {
	base := newFakeTieEnv()
	base.held["A1"] = true
	base.forged[tieD] = true
	var s Pending[string]
	var ties Ties[string]
	deferAll(t, &s, &ties, &fakeDeferEnv{fakeTieEnv: base, verdict: VerdictDefer}, Limits{PendingPerPeer: 8},
		"p A 1 m1", "q C 0 m2", "q B 2 m3", "p A 0 m4")
	tieAll(t, &ties, base, "q A 3", "p D 1")
	base.log = nil
	env := &fakeGateEnv{fakeTieEnv: base, ledger: map[GroupID][]uint32{tieA: {3}, tieB: {2, 5}}}
	cells := func(g GroupID) bool { return g == tieA || g == tieB }
	OpenGate(env, &s, &ties, tieR1, cells, []GroupID{tieA, tieB})
	want := []string{"resume p A1", "resume q B2", "resume p A0",
		"lift p A", "clear p A0", "offer p A0", "clear p A1",
		"lift q A", "clear q A3", "offer q A3", "lift q B", "clear q B2", "offer q B2",
		"outside A", "ledger A", "retry A3", "outside B", "ledger B", "retry B2", "retry B5"}
	if !slices.Equal(base.log, want) {
		t.Fatalf("cells: log %q, want %q", base.log, want)
	}
	if s.Len() != 1 || !s.Has("m2") || !ties.Tied("q", tieC, 0) || !ties.Tied("p", tieD, 1) || ties.Tied("q", tieA, 3) {
		t.Fatalf("cells: kept %d (m2 %v), q tied for C0 %v, p for D1 %v, q for A3 %v; want 1 (true), true, true, false",
			s.Len(), s.Has("m2"), ties.Tied("q", tieC, 0), ties.Tied("p", tieD, 1), ties.Tied("q", tieA, 3))
	}
	base.log = nil
	OpenGate(env, &s, &ties, tieR1, func(GroupID) bool { return true }, []GroupID{tieC})
	want = []string{"resume q C0", "drop p D1", "retry D1", "lift q C", "clear q C0", "offer q C0", "outside C",
		"ledger C"}
	if !slices.Equal(base.log, want) {
		t.Fatalf("payload: log %q, want %q", base.log, want)
	}
	if s.Len() != 0 || len(ties.tied) != 0 || len(ties.slot) != 0 {
		t.Fatalf("payload: kept %d, ties %v, slots %v; want none", s.Len(), ties.tied, ties.slot)
	}
}

// TestDropStaleWaits: p's copy of A (slot 5) and q's of B (slot 3) are kept, each sender tied. With
// the live window from slot 4, q's copy goes from the store, and its tie through drop_tie, with a
// retry; p's copy and tie stay.
func TestDropStaleWaits(t *testing.T) {
	base := newFakeTieEnv()
	base.slot[tieB] = 3
	var s Pending[string]
	var ties Ties[string]
	deferAll(t, &s, &ties, &fakeDeferEnv{fakeTieEnv: base, verdict: VerdictDefer}, Limits{PendingPerPeer: 8},
		"p A 0 m1", "q B 0 m2")
	base.log, base.liveFrom = nil, 4
	DropStaleWaits(base, &s, &ties)
	if want := []string{"drop q B0", "retry B0"}; !slices.Equal(base.log, want) {
		t.Fatalf("log %q, want %q", base.log, want)
	}
	if !s.Has("m1") || s.Has("m2") || s.Len() != 1 || !ties.Tied("p", tieA, 0) || ties.Tied("q", tieB, 0) {
		t.Fatalf("m1 kept %v, m2 %v, %d kept, p tied for A0 %v, q for B0 %v; want true, false, 1, true, false",
			s.Has("m1"), s.Has("m2"), s.Len(), ties.Tied("p", tieA, 0), ties.Tied("q", tieB, 0))
	}
}
