package seacast

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

// fakeTieEnv is a TieEnv, ReleaseEnv and StaleEnv over the groups A to E, all of one type and key,
// told apart by their index, so they sort A first. Every group's root is r1 and the slot its chunks
// name 5, unless set; nothing is expired, refused, forged or held, every slot is live, every link
// joined and every group authenticable, unless set; no count is known unless set. What it is asked
// to do, it logs.
type fakeTieEnv struct {
	name     map[GroupID]string
	root     map[GroupID][32]byte
	slot     map[GroupID]uint64
	expired  map[GroupID]bool
	liveFrom uint64
	refused  map[string]bool
	count    map[GroupID]uint32
	forged   map[GroupID]bool
	unauth   map[GroupID]bool
	unjoined map[string]bool
	held     map[string]bool
	log      []string
}

var (
	tieR1, tieR2  = [32]byte{1}, [32]byte{2}
	tieA, tieB    = NewGroupID(TypePayload, [32]byte{9}, 0), NewGroupID(TypePayload, [32]byte{9}, 1)
	tieC, tieD    = NewGroupID(TypePayload, [32]byte{9}, 2), NewGroupID(TypePayload, [32]byte{9}, 3)
	tieE          = NewGroupID(TypePayload, [32]byte{9}, 4)
	tieGroups     = []GroupID{tieA, tieB, tieC, tieD, tieE}
	tieGroupNames = []string{"A", "B", "C", "D", "E"}
)

func newFakeTieEnv() *fakeTieEnv {
	e := &fakeTieEnv{name: map[GroupID]string{}, root: map[GroupID][32]byte{}, slot: map[GroupID]uint64{},
		expired: map[GroupID]bool{}, refused: map[string]bool{}, count: map[GroupID]uint32{},
		forged: map[GroupID]bool{}, unauth: map[GroupID]bool{}, unjoined: map[string]bool{}, held: map[string]bool{}}
	for k, g := range tieGroups {
		e.name[g], e.root[g], e.slot[g] = tieGroupNames[k], tieR1, 5
	}
	return e
}

func (e *fakeTieEnv) logf(f string, a ...any)           { e.log = append(e.log, fmt.Sprintf(f, a...)) }
func (e *fakeTieEnv) Root(c Chunk) [32]byte             { return e.root[c.Group] }
func (e *fakeTieEnv) Slot(c Chunk) uint64               { return e.slot[c.Group] }
func (e *fakeTieEnv) Expired(g GroupID) bool            { return e.expired[g] }
func (e *fakeTieEnv) Live(s uint64) bool                { return s >= e.liveFrom }
func (e *fakeTieEnv) Admitted(p string, _ GroupID) bool { return !e.refused[p] }
func (e *fakeTieEnv) Commits(g GroupID) bool            { return !e.forged[g] }
func (e *fakeTieEnv) Authenticable(g GroupID) bool      { return !e.unauth[g] }
func (e *fakeTieEnv) Joined(p string, _ GroupID) bool   { return !e.unjoined[p] }
func (e *fakeTieEnv) LiftPark(p string, g GroupID)      { e.logf("lift %s %s", p, e.name[g]) }
func (e *fakeTieEnv) RetryOffer(g GroupID, i uint32)    { e.logf("retry %s%d", e.name[g], i) }
func (e *fakeTieEnv) Holds(g GroupID, i uint32) bool {
	return e.held[fmt.Sprintf("%s%d", e.name[g], i)]
}
func (e *fakeTieEnv) AddOffer(p string, g GroupID, i uint32) {
	e.logf("offer %s %s%d", p, e.name[g], i)
}
func (e *fakeTieEnv) DropOffer(p string, g GroupID, i uint32) {
	e.logf("drop %s %s%d", p, e.name[g], i)
}
func (e *fakeTieEnv) ClearAskedParked(g GroupID, i uint32, p string) {
	e.logf("clear %s %s%d", p, e.name[g], i)
}
func (e *fakeTieEnv) ClosePromiseOf(g GroupID, i uint32, p string) {
	e.logf("close %s %s%d", p, e.name[g], i)
}
func (e *fakeTieEnv) IndexCount(g GroupID) (uint32, bool) {
	n, ok := e.count[g]
	return n, ok
}

// tieAll ties each peer to chunk i of g for each "peer group index" item, with no limit on groups,
// and fails if one doesn't tie.
func tieAll(t *testing.T, ties *Ties[string], env *fakeTieEnv, items ...string) {
	t.Helper()
	for _, it := range items {
		var p, name string
		var i uint32
		if _, err := fmt.Sscanf(it, "%s %s %d", &p, &name, &i); err != nil {
			t.Fatalf("%q: %v", it, err)
		}
		g := tieGroups[slices.Index(tieGroupNames, name)]
		if !ties.Tie(env, p, Chunk{Group: g, Index: i}, 0) {
			t.Fatalf("%s not tied", it)
		}
	}
}

// TestTieRoom: an index below MAX_PLAIN_CHUNKS and below the group's count once known; then a root
// and group the peer is tied for already, or room for another under MAX_PENDING_GROUPS (0: no
// limit). With p tied for (r1, A) and (r1, B) and a limit of 2, p has no room for (r2, C), but has
// for more of (r1, A), and q has room.
func TestTieRoom(t *testing.T) {
	var ties Ties[string]
	for _, c := range []struct {
		i, n      uint32
		known, ok bool
	}{{MaxPlainChunks, 0, false, false}, {MaxPlainChunks - 1, 0, false, true}, {4, 4, true, false}, {3, 4, true, true}} {
		if got := ties.TieRoom("p", tieR1, tieA, c.i, c.n, c.known, 0); got != c.ok {
			t.Errorf("index %d, count %d known %v: room %v, want %v", c.i, c.n, c.known, got, c.ok)
		}
	}
	env := newFakeTieEnv()
	env.root[tieC] = tieR2
	if !ties.Tie(env, "p", Chunk{Group: tieA}, 2) || !ties.Tie(env, "p", Chunk{Group: tieB}, 2) {
		t.Fatal("p not tied for (r1, A) and (r1, B)")
	}
	for _, c := range []struct {
		p         string
		root      [32]byte
		g         GroupID
		i         uint32
		maxGroups int
		ok        bool
	}{
		{"p", tieR2, tieC, 0, 2, false}, {"p", tieR1, tieA, 5, 2, true}, {"q", tieR2, tieC, 0, 2, true},
		{"p", tieR2, tieC, 0, 0, true}, {"p", tieR2, tieC, 0, 3, true},
	} {
		if got := ties.TieRoom(c.p, c.root, c.g, c.i, 0, false, c.maxGroups); got != c.ok {
			t.Errorf("%s, root %d, group %s, limit %d: room %v, want %v", c.p, c.root[0], env.name[c.g], c.maxGroups, got,
				c.ok)
		}
	}
	if ties.Tie(env, "p", Chunk{Group: tieC}, 2) || ties.Tied("p", tieC, 0) {
		t.Fatal("p tied for (r2, C) beyond its limit")
	}
}

// TestTie: a copy ties its sender for its group and index, and its promise for the index closes;
// not for a group expired, a slot out of the live window, a peer not admitted, or an index the
// group's known count has not. The slot kept is the one the peer's first copy under the root named.
func TestTie(t *testing.T) {
	var ties Ties[string]
	env := newFakeTieEnv()
	tieAll(t, &ties, env, "p A 1")
	if !ties.Tied("p", tieA, 1) || ties.Tied("p", tieA, 2) || ties.Tied("q", tieA, 1) || ties.Tied("p", tieB, 1) {
		t.Fatal("tied for other than p's A1")
	}
	env.expired[tieB] = true
	env.liveFrom, env.slot[tieA], env.slot[tieC], env.slot[tieD] = 6, 6, 5, 6 // only C's slot out of the window
	env.refused["q"] = true
	env.count[tieD] = 2
	for _, c := range []struct {
		p string
		g GroupID
		i uint32
	}{{"p", tieB, 1}, {"p", tieC, 1}, {"q", tieA, 1}, {"p", tieD, 2}} {
		if ties.Tie(env, c.p, Chunk{Group: c.g, Index: c.i}, 0) || ties.Tied(c.p, c.g, c.i) {
			t.Errorf("%s tied for %s%d", c.p, env.name[c.g], c.i)
		}
	}
	env.slot[tieD] = 7
	if !ties.Tie(env, "p", Chunk{Group: tieD, Index: 1}, 0) {
		t.Fatal("p not tied for D1")
	}
	if want := []string{"close p A1", "close p D1"}; !slices.Equal(env.log, want) {
		t.Fatalf("log %q, want %q", env.log, want)
	}
	if s := ties.slot[tieKey[string]{tieR1, "p"}]; s != 5 {
		t.Fatalf("p's slot under r1 %d, want 5, its first copy's", s)
	}
}

// TestTiesRelease: the gate opens for r1, and the release takes every group but D. p's tie to A
// lifts its park for A and clears its counts: A0 is its offer again, A2 is held and A5 beyond A's
// count, known now; B is forged, so p's offer of B1 goes and the retry runs; C expired and releases
// nothing; D stays. q's A2 is held, and r's link hasn't joined, so neither is offered anything, and
// both leave the root with their slots. A second release, of every group, releases D; a third, of
// a root nobody is tied to, does nothing.
func TestTiesRelease(t *testing.T) {
	var ties Ties[string]
	env := newFakeTieEnv()
	tieAll(t, &ties, env, "p A 0", "p A 2", "p A 5", "p B 1", "p C 3", "p D 0", "q A 2", "r A 1")
	env.count[tieA] = 4
	env.held["A2"] = true
	env.forged[tieB], env.expired[tieC] = true, true
	env.unjoined["r"] = true
	env.log = nil
	ties.Release(env, tieR1, func(g GroupID) bool { return g != tieD })
	want := []string{"lift p A", "clear p A0", "offer p A0", "clear p A2", "clear p A5", "drop p B1", "retry B1",
		"lift q A", "clear q A2", "lift r A", "clear r A1"}
	if !slices.Equal(env.log, want) {
		t.Fatalf("log %q, want %q", env.log, want)
	}
	if !ties.Tied("p", tieD, 0) || ties.Tied("p", tieA, 0) || ties.Tied("q", tieA, 2) || ties.Tied("r", tieA, 1) ||
		ties.Tied("p", tieB, 1) || ties.Tied("p", tieC, 3) || len(ties.slot) != 1 {
		t.Fatalf("after the release: %v, slots %v", ties.tied, ties.slot)
	}
	env.log = nil
	ties.Release(env, tieR1, func(GroupID) bool { return true })
	if want := []string{"lift p D", "clear p D0", "offer p D0"}; !slices.Equal(env.log, want) {
		t.Fatalf("second release: log %q, want %q", env.log, want)
	}
	if len(ties.tied) != 0 || len(ties.slot) != 0 {
		t.Fatalf("after the second release: %v, slots %v", ties.tied, ties.slot)
	}
	env.log = nil
	ties.Release(env, tieR2, func(GroupID) bool { return true })
	if len(env.log) != 0 {
		t.Fatalf("a root nobody is tied to: log %q", env.log)
	}
}

// TestTiesDropStale: p's first copy under r1 named slot 5, so when only slots from 8 are live its
// ties to r1 go, A's and B's alike, though B's copy named 9; B can't be checked, so only A1 is
// retried. q's tie to r1 named 9 and stays. p's tie to r2 named 9 but E expired, so it goes. Only
// q's root and slot are left.
func TestTiesDropStale(t *testing.T) {
	var ties Ties[string]
	env := newFakeTieEnv()
	env.root[tieE], env.slot[tieB], env.slot[tieE] = tieR2, 9, 9
	tieAll(t, &ties, env, "p A 1", "p B 2")
	env.slot[tieA] = 9
	tieAll(t, &ties, env, "q A 3", "p E 0")
	env.liveFrom, env.expired[tieE], env.unauth[tieB] = 8, true, true
	env.log = nil
	ties.DropStale(env)
	if want := []string{"drop p A1", "retry A1", "drop p B2", "drop p E0", "retry E0"}; !slices.Equal(env.log, want) {
		t.Fatalf("log %q, want %q", env.log, want)
	}
	if !ties.Tied("q", tieA, 3) || ties.Tied("p", tieA, 1) || ties.Tied("p", tieE, 0) || len(ties.tied) != 1 ||
		len(ties.slot) != 1 {
		t.Fatalf("after the drop: %v, slots %v", ties.tied, ties.slot)
	}
}

// TestTiesDropBeyond: A's count is 5 now, so p's A5 and q's A6 go, and q's tie to A with them; p's
// A1 and B7 stay, and q stays under r1 with nothing tied. Forget drops a peer's ties and its slot.
func TestTiesDropBeyond(t *testing.T) {
	var ties Ties[string]
	env := newFakeTieEnv()
	tieAll(t, &ties, env, "p A 1", "p A 5", "q A 6", "p B 7")
	ties.DropBeyond(tieA, 5)
	if !ties.Tied("p", tieA, 1) || ties.Tied("p", tieA, 5) || ties.Tied("q", tieA, 6) || !ties.Tied("p", tieB, 7) {
		t.Fatalf("after the drop: %v", ties.tied)
	}
	if g, in := ties.tied[tieR1]["q"]; !in || len(g) != 0 {
		t.Fatalf("q under r1: %v, %v; want there with nothing tied", g, in)
	}
	ties.Forget("q")
	if _, in := ties.tied[tieR1]["q"]; in || len(ties.slot) != 1 {
		t.Fatalf("after q is forgotten: %v, slots %v", ties.tied, ties.slot)
	}
	ties.Forget("p")
	if len(ties.tied) != 0 || len(ties.slot) != 0 {
		t.Fatalf("after p is forgotten: %v, slots %v", ties.tied, ties.slot)
	}
}

// TestUnparkLifts: Unpark lifts a peer's park for one group and leaves its other parks.
func TestUnparkLifts(t *testing.T) {
	var s Promises[string]
	at := time.Unix(100, 0)
	for _, g := range []GroupID{tieA, tieB} {
		s.Open(g, 0, "p", at)
		s.Due(g, 0, "p", at, at.Add(time.Second), 10*time.Second)
	}
	now := at.Add(2 * time.Second)
	if !s.Parked("p", tieA, now) || !s.Parked("p", tieB, now) {
		t.Fatal("p not parked for A and B")
	}
	s.Unpark("p", tieA)
	s.Unpark("q", tieA)
	if s.Parked("p", tieA, now) || !s.Parked("p", tieB, now) {
		t.Fatal("Unpark of A: p's park for A not lifted, or its park for B lifted")
	}
	s.Unpark("p", tieB)
	if len(s.park) != 0 {
		t.Fatalf("parks left: %v", s.park)
	}
}

// TestAskedParkedDiscard: Discard clears one peer from a chunk's last-resort count and leaves the
// others; the count goes with its last peer.
func TestAskedParkedDiscard(t *testing.T) {
	l := LastResorts[string]{asked: map[chunkKey]map[string]time.Time{{tieA, 0}: {"p": {}, "q": {}}}}
	l.Discard(tieA, 0, "p")
	l.Discard(tieA, 1, "p")
	if l.Asked(tieA, 0, "p") || !l.Asked(tieA, 0, "q") {
		t.Fatal("Discard of p: p still counted, or q not")
	}
	l.Discard(tieA, 0, "q")
	if len(l.asked) != 0 {
		t.Fatalf("counts left: %v", l.asked)
	}
}

// TestTiesForgetRoot: p and q tied under r1 (A and B), p under r2 (C). Forgetting r1 drops both
// peers' ties and slots under it, and p's tie under r2 stays, with its slot, so the stale drop still
// finds it. Pairs counts the (root, peer) pairs.
func TestTiesForgetRoot(t *testing.T) {
	env := newFakeTieEnv()
	env.root[tieC] = tieR2
	var ties Ties[string]
	for _, c := range []struct {
		p string
		g GroupID
	}{{"p", tieA}, {"q", tieB}, {"p", tieC}} {
		if !ties.Tie(env, c.p, Chunk{Group: c.g, Index: 1}, 0) {
			t.Fatalf("%s not tied to %s", c.p, env.name[c.g])
		}
	}
	if n := ties.Pairs(); n != 3 {
		t.Fatalf("pairs %d, want 3", n)
	}
	ties.ForgetRoot(tieR1)
	if ties.Tied("p", tieA, 1) || ties.Tied("q", tieB, 1) || !ties.Tied("p", tieC, 1) {
		t.Fatalf("after forgetting r1: p A1 %v, q B1 %v, p C1 %v; want false false true",
			ties.Tied("p", tieA, 1), ties.Tied("q", tieB, 1), ties.Tied("p", tieC, 1))
	}
	if n, slots := ties.Pairs(), len(ties.slot); n != 1 || slots != 1 {
		t.Fatalf("pairs %d, slots %d; want 1, 1", n, slots)
	}
	env.liveFrom = 6 // slot 5 leaves the window
	env.log = nil
	ties.DropStale(env)
	if want := []string{"drop p C1", "retry C1"}; !slices.Equal(env.log, want) {
		t.Fatalf("stale drop %q, want %q", env.log, want)
	}
}
