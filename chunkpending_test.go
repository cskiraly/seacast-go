package seacast

import (
	"fmt"
	"slices"
	"testing"
)

// fakeDeferEnv is a DeferEnv: fakeTieEnv's groups, roots, slots and logs, and level 1 answering
// verdict.
type fakeDeferEnv struct {
	*fakeTieEnv
	verdict Verdict
}

func (e *fakeDeferEnv) Verify(Chunk) Verdict { return e.verdict }

// deferAll defers, within lim, each "peer group index id" item, and fails if one comes back as a
// gate opened meanwhile.
func deferAll(t *testing.T, s *Pending[string], ties *Ties[string], env *fakeDeferEnv, lim Limits, items ...string) {
	t.Helper()
	for _, it := range items {
		var p, name, mid string
		var i uint32
		if _, err := fmt.Sscanf(it, "%s %s %d %s", &p, &name, &i, &mid); err != nil {
			t.Fatalf("%q: %v", it, err)
		}
		g := tieGroups[slices.Index(tieGroupNames, name)]
		if _, again := s.Defer(env, ties, p, Chunk{Group: g, Index: i}, mid, lim); again {
			t.Fatalf("%s came back as a gate opened", it)
		}
	}
}

// waiting is ws as "peer group index id slot" items.
func waiting(env *fakeTieEnv, ws []Waiting[string]) []string {
	var out []string
	for _, w := range ws {
		out = append(out, fmt.Sprintf("%s %s%d %s %d", w.Peer, env.name[w.Chunk.Group], w.Chunk.Index, w.ID, w.Slot))
	}
	return out
}

// checkIDs fails unless exactly the ids in has wait, of those named in has and not.
func checkIDs(t *testing.T, s *Pending[string], has, not []string) {
	t.Helper()
	for _, mid := range has {
		if !s.Has(mid) {
			t.Errorf("%s does not wait, want it to", mid)
		}
	}
	for _, mid := range not {
		if s.Has(mid) {
			t.Errorf("%s waits, want it not to", mid)
		}
	}
}

// TestPendingDefer: a copy whose gate opened meanwhile comes back with level 1's verdict, neither
// kept nor tied. One of a group beyond its sender's unknown groups is ignored, neither kept nor
// tied. Otherwise its sender is tied, and it is kept within its sender's reservations: p's third
// copy is refused at 2 but ties p, q's is kept, and at 0 nothing is kept. A copy tie_room refuses is
// kept untied: B's index 4, its count 4; and q's C under r2, q tied under r1 and the limit of
// unknown groups 1.
func TestPendingDefer(t *testing.T) {
	env := &fakeDeferEnv{fakeTieEnv: newFakeTieEnv()}
	var s Pending[string]
	var ties Ties[string]
	lim := Limits{PendingPerPeer: 2}
	for _, v := range []Verdict{VerdictAccept, VerdictReject} {
		env.verdict = v
		if got, again := s.Defer(env, &ties, "p", Chunk{Group: tieA}, "m0", lim); got != v || !again {
			t.Fatalf("gate opened, level 1 %v: got %v again %v, want %v again true", v, got, again, v)
		}
	}
	if s.Len() != 0 || ties.Tied("p", tieA, 0) || len(env.log) != 0 {
		t.Fatalf("gate opened: %d kept, p tied %v, log %q; want nothing", s.Len(), ties.Tied("p", tieA, 0), env.log)
	}
	env.verdict = VerdictDefer
	env.count[tieB] = 4
	env.refused["r"] = true
	env.root[tieC] = tieR2
	deferAll(t, &s, &ties, env, lim, "p A 0 m1", "r A 1 m2", "p B 4 m3", "p A 2 m4", "q A 2 m5")
	deferAll(t, &s, &ties, env, Limits{}, "q A 3 m6")
	deferAll(t, &s, &ties, env, Limits{PendingPerPeer: 8, UnknownGroupsPerPeer: 1}, "q C 0 m7")
	checkIDs(t, &s, []string{"m1", "m3", "m5", "m7"}, []string{"m0", "m2", "m4", "m6"})
	if s.Len() != 4 || s.Of("p") != 2 || s.Of("q") != 2 || s.Of("r") != 0 {
		t.Fatalf("kept %d, p %d, q %d, r %d; want 4, 2, 2, 0", s.Len(), s.Of("p"), s.Of("q"), s.Of("r"))
	}
	for _, c := range []struct {
		p    string
		g    GroupID
		i    uint32
		tied bool
	}{{"p", tieA, 0, true}, {"r", tieA, 1, false}, {"p", tieB, 4, false}, {"p", tieA, 2, true}, {"q", tieA, 2, true},
		{"q", tieA, 3, true}, {"q", tieC, 0, false}} {
		if got := ties.Tied(c.p, c.g, c.i); got != c.tied {
			t.Errorf("%s tied for %s%d: %v, want %v", c.p, env.name[c.g], c.i, got, c.tied)
		}
	}
	if want := []string{"close p A0", "close p A2", "close q A2", "close q A3"}; !slices.Equal(env.log, want) {
		t.Fatalf("log %q, want %q", env.log, want)
	}
}

// TestPendingResume: root r1 keeps copies of A and B, r2 one of C. The gate's opening for r1's A
// resumes A's copies in the order they came, their ids out and their reservations back; B's and
// r2's wait. Then r1's B, and r2's C once its gate selects it.
func TestPendingResume(t *testing.T) {
	env := &fakeDeferEnv{fakeTieEnv: newFakeTieEnv(), verdict: VerdictDefer}
	env.root[tieC], env.slot[tieB] = tieR2, 7
	var s Pending[string]
	var ties Ties[string]
	deferAll(t, &s, &ties, env, Limits{PendingPerPeer: 8}, "p A 3 m1", "q B 0 m2", "q A 1 m3", "p C 0 m4", "p A 0 m5")
	all := func(GroupID) bool { return true }
	for _, c := range []struct {
		root  [32]byte
		gate  func(GroupID) bool
		want  []string
		has   []string
		gone  []string
		p, q  int
		roots int
	}{
		{tieR1, func(g GroupID) bool { return g == tieA }, []string{"p A3 m1 5", "q A1 m3 5", "p A0 m5 5"},
			[]string{"m2", "m4"}, []string{"m1", "m3", "m5"}, 1, 1, 2},
		{tieR1, all, []string{"q B0 m2 7"}, []string{"m4"}, []string{"m2"}, 1, 0, 1},
		{tieR2, func(GroupID) bool { return false }, nil, []string{"m4"}, nil, 1, 0, 1},
		{tieR2, all, []string{"p C0 m4 5"}, nil, []string{"m4"}, 0, 0, 0},
	} {
		got := waiting(env.fakeTieEnv, s.Resume(c.root, c.gate))
		if !slices.Equal(got, c.want) {
			t.Fatalf("resumed %q, want %q", got, c.want)
		}
		checkIDs(t, &s, c.has, c.gone)
		if s.Len() != len(c.has) || s.Of("p") != c.p || s.Of("q") != c.q || len(s.byRoot) != c.roots {
			t.Fatalf("after %q: kept %d, p %d, q %d, roots %d; want %d, %d, %d, %d", c.want, s.Len(), s.Of("p"),
				s.Of("q"), len(s.byRoot), len(c.has), c.p, c.q, c.roots)
		}
	}
}

// TestPendingDropStale: copies of A (slot 5) and B (slot 3) under r1, C (slot 4) and D (slot 5)
// under r2. With the live window from slot 4 and D expired, B's and D's copies go, their ids and
// reservations with them; A's and C's stay, in the order they came.
func TestPendingDropStale(t *testing.T) {
	env := &fakeDeferEnv{fakeTieEnv: newFakeTieEnv(), verdict: VerdictDefer}
	env.slot[tieB], env.slot[tieC] = 3, 4
	env.root[tieC], env.root[tieD] = tieR2, tieR2
	var s Pending[string]
	var ties Ties[string]
	deferAll(t, &s, &ties, env, Limits{PendingPerPeer: 8}, "p A 0 m1", "q B 0 m2", "p C 0 m3", "q D 0 m4", "p A 1 m5")
	env.liveFrom, env.expired[tieD] = 4, true
	gone := waiting(env.fakeTieEnv, s.DropStale(env))
	slices.Sort(gone)
	if want := []string{"q B0 m2 3", "q D0 m4 5"}; !slices.Equal(gone, want) {
		t.Fatalf("dropped %q, want %q", gone, want)
	}
	checkIDs(t, &s, []string{"m1", "m3", "m5"}, []string{"m2", "m4"})
	if s.Len() != 3 || s.Of("p") != 3 || s.Of("q") != 0 {
		t.Fatalf("kept %d, p %d, q %d; want 3, 3, 0", s.Len(), s.Of("p"), s.Of("q"))
	}
	all := func(GroupID) bool { return true }
	if got, want := waiting(env.fakeTieEnv, s.Resume(tieR1, all)), []string{"p A0 m1 5", "p A1 m5 5"}; !slices.Equal(got, want) {
		t.Fatalf("r1 resumed %q, want %q", got, want)
	}
	if got, want := waiting(env.fakeTieEnv, s.Resume(tieR2, all)), []string{"p C0 m3 4"}; !slices.Equal(got, want) {
		t.Fatalf("r2 resumed %q, want %q", got, want)
	}
}

// TestPendingForgetRoot: copies of A and B under r1 and of C under r2. Forgetting r1 drops A's and
// B's copies, in the order they came, with their ids and reservations; C's stays and resumes.
func TestPendingForgetRoot(t *testing.T) {
	env := &fakeDeferEnv{fakeTieEnv: newFakeTieEnv(), verdict: VerdictDefer}
	env.root[tieC] = tieR2
	var s Pending[string]
	var ties Ties[string]
	deferAll(t, &s, &ties, env, Limits{PendingPerPeer: 8}, "p A 0 m1", "q B 0 m2", "p C 0 m3")
	if got, want := waiting(env.fakeTieEnv, s.ForgetRoot(tieR1)), []string{"p A0 m1 5", "q B0 m2 5"}; !slices.Equal(got, want) {
		t.Fatalf("forgot %q, want %q", got, want)
	}
	checkIDs(t, &s, []string{"m3"}, []string{"m1", "m2"})
	if s.Len() != 1 || s.Of("p") != 1 || s.Of("q") != 0 || len(s.byRoot) != 1 {
		t.Fatalf("kept %d, p %d, q %d, roots %d; want 1, 1, 0, 1", s.Len(), s.Of("p"), s.Of("q"), len(s.byRoot))
	}
	if got := s.ForgetRoot(tieR1); len(got) != 0 {
		t.Fatalf("a second forget dropped %q", waiting(env.fakeTieEnv, got))
	}
	all := func(GroupID) bool { return true }
	if got, want := waiting(env.fakeTieEnv, s.Resume(tieR2, all)), []string{"p C0 m3 5"}; !slices.Equal(got, want) {
		t.Fatalf("r2 resumed %q, want %q", got, want)
	}
}

// TestPendingDrop: a copy dropped by its id leaves the store with its id and its sender's
// reservation, the copies kept beside it stay in the order they came, and a second drop, an id
// under another root, or an id never kept drops nothing.
func TestPendingDrop(t *testing.T) {
	env := &fakeDeferEnv{fakeTieEnv: newFakeTieEnv(), verdict: VerdictDefer}
	env.root[tieC] = tieR2
	var s Pending[string]
	var ties Ties[string]
	deferAll(t, &s, &ties, env, Limits{PendingPerPeer: 8}, "p A 0 m1", "q B 0 m2", "p A 1 m4", "p C 0 m3")
	w, ok := s.Drop(tieR1, "m1")
	if !ok || w.ID != "m1" || w.Peer != "p" {
		t.Fatalf("dropped %+v, %v; want p's m1", w, ok)
	}
	checkIDs(t, &s, []string{"m2", "m3", "m4"}, []string{"m1"})
	if s.Len() != 3 || s.Of("p") != 2 || s.Of("q") != 1 {
		t.Fatalf("kept %d, p %d, q %d; want 3, 2, 1", s.Len(), s.Of("p"), s.Of("q"))
	}
	for _, c := range []struct {
		root [32]byte
		mid  string
	}{{tieR1, "m1"}, {tieR1, "m3"}, {tieR2, "m9"}} {
		if _, ok := s.Drop(c.root, c.mid); ok {
			t.Fatalf("dropped %s again or under another root", c.mid)
		}
	}
	all := func(GroupID) bool { return true }
	if got, want := waiting(env.fakeTieEnv, s.Resume(tieR1, all)), []string{"q B0 m2 5", "p A1 m4 5"}; !slices.Equal(got, want) {
		t.Fatalf("r1 resumed %q, want %q", got, want)
	}
	if _, ok := s.Drop(tieR2, "m3"); !ok || s.Len() != 0 || s.Of("p") != 0 || len(s.byRoot) != 0 {
		t.Fatalf("dropped m3 %v, kept %d, p %d, roots %d; want true, 0, 0, 0", ok, s.Len(), s.Of("p"), len(s.byRoot))
	}
}
