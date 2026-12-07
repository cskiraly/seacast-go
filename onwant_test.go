package seacast

import (
	"slices"
	"testing"
)

// TestServed: the counts by group and peer, the limit (none at 0 or less), and a group forgotten.
func TestServed(t *testing.T) {
	g, h := NewGroupID(TypePayload, [32]byte{1}, 0), NewGroupID(TypePayload, [32]byte{2}, 0)
	s := served[string]{}
	s.Note(g, "a")
	s.Note(g, "a")
	s.Note(h, "a")
	s.Note(g, "b")
	if s.Of(g, "a") != 2 || s.Of(h, "a") != 1 || s.Of(g, "b") != 1 || s.Of(h, "b") != 0 {
		t.Fatalf("counts %v", s)
	}
	for _, c := range []struct {
		limit int
		want  bool
	}{{-1, false}, {0, false}, {1, true}, {2, true}, {3, false}} {
		if got := s.Limited(g, "a", c.limit); got != c.want {
			t.Errorf("limit %d at 2 answers: %v, want %v", c.limit, got, c.want)
		}
	}
	s.Forget(g)
	if s.Of(g, "a") != 0 || s.Limited(g, "a", 1) || s.Of(h, "a") != 1 {
		t.Fatalf("after forgetting g: %v", s)
	}
}

// fakeWantEnv is a node for onWant: a group of 8 indices that holds chunks 0, 1, 2, 3, 5 and 6, where
// 6 and 7 are outside what it serves the asker.
type fakeWantEnv struct {
	notJoined, expired, refused, probe bool
	limit                              int
	faults                             []Fault
	probes                             []uint32
}

func (e *fakeWantEnv) Joined(string, TypeID) bool { return !e.notJoined }
func (e *fakeWantEnv) Expired(GroupID) bool       { return e.expired }
func (e *fakeWantEnv) IndexBound(GroupID) int     { return 8 }
func (e *fakeWantEnv) Outside(_ string, _ GroupID, i uint32) bool {
	return i == 6 || i == 7
}
func (e *fakeWantEnv) AdmittedGroup(string, GroupID) bool { return !e.refused }
func (e *fakeWantEnv) ProbeOfClaim(string, GroupID, uint32) bool {
	return e.probe
}
func (e *fakeWantEnv) Held(_ GroupID, i uint32) bool {
	return slices.Contains([]uint32{0, 1, 2, 3, 5, 6}, i)
}
func (e *fakeWantEnv) ServeLimit(GroupID) int  { return e.limit }
func (e *fakeWantEnv) Fault(_ string, f Fault) { e.faults = append(e.faults, f) }
func (e *fakeWantEnv) ServeProbe(_ string, _ GroupID, i uint32) {
	e.probes = append(e.probes, i)
}

// TestOnWant: on_want's checks, in the spec's order, each against the one before it. The asker's
// holding names indices 1, 7 and 9, so an ask for any of them, if it gets that far, is a fault.
func TestOnWant(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{3}, 0)
	type c struct {
		name            string
		env             fakeWantEnv
		served          int // answers already given to the asker for g
		ask             []uint32
		probe           bool // the WANT is marked as a probe
		answer, missing []uint32
		faults          int
		served2         int // the answers given afterwards
		probes          []uint32
		group           GroupID
	}
	for _, k := range []c{
		{name: "plain", ask: []uint32{0, 4, 5}, answer: []uint32{0, 5}, missing: []uint32{4}, served2: 2},
		{name: "not joined", env: fakeWantEnv{notJoined: true}, ask: []uint32{0, 1}},
		{name: "expired", env: fakeWantEnv{expired: true}, ask: []uint32{0, 1}},
		{name: "an invalid group id", ask: []uint32{0, 1}, group: g[:5]},
		{name: "beyond the bound, before the claim", ask: []uint32{8, 9}},
		{name: "outside", ask: []uint32{6}},
		{name: "outside, but claimed", ask: []uint32{7}, faults: 1},
		{name: "not admitted, before the claim", env: fakeWantEnv{refused: true}, ask: []uint32{0, 1}},
		{name: "claimed", ask: []uint32{0, 1}, answer: []uint32{0}, faults: 1, served2: 1},
		{name: "claimed, our claim's probe", env: fakeWantEnv{probe: true}, ask: []uint32{1}, probe: true,
			answer: []uint32{1}, served2: 1, probes: []uint32{1}},
		{name: "a probe's mark on what isn't a probe of our claim", ask: []uint32{1}, probe: true, faults: 1},
		{name: "a plain ask, though the node would take it as a probe", env: fakeWantEnv{probe: true}, ask: []uint32{1},
			faults: 1},
		{name: "the limit, after the claim", env: fakeWantEnv{limit: 2}, served: 1, ask: []uint32{0, 1, 2},
			answer: []uint32{0}, faults: 1, served2: 2},
		{name: "the limit counts earlier answers, before what's held", env: fakeWantEnv{limit: 2}, served: 2,
			ask: []uint32{0, 4}, served2: 2},
		{name: "no limit", ask: []uint32{0, 2, 3, 5}, served: 5, answer: []uint32{0, 2, 3, 5}, served2: 9},
	} {
		peers := peerHoldings[string]{}
		peers.Entry("a", g).Bits = holdBits(1, 7, 9)
		served := served[string]{}
		for range k.served {
			served.Note(g, "a")
		}
		env := k.env
		w := Want{Group: g, Bits: holdBits(k.ask...), Probe: k.probe}
		if k.group != "" {
			w.Group = k.group
		}
		answer, missing := onWant(&env, peers, served, "a", w)
		var faults []Fault
		for range k.faults {
			faults = append(faults, FaultAskedClaimed)
		}
		if !slices.Equal(answer, k.answer) || !slices.Equal(missing, k.missing) || !slices.Equal(env.faults, faults) ||
			served.Of(g, "a") != k.served2 || !slices.Equal(env.probes, k.probes) {
			t.Errorf("%s: answer %v (want %v), missing %v (want %v), faults %v (want %v), served %d (want %d), "+
				"probes %v (want %v)", k.name, answer, k.answer, missing, k.missing, env.faults, faults,
				served.Of(g, "a"), k.served2, env.probes, k.probes)
		}
	}
}
