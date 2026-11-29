package seacast

import (
	"slices"
	"testing"
)

// holdEnv records what OnHolding asks of the node, for one group of n indices.
type holdEnv struct {
	expired, refused, joined bool
	n                        int
	faults                   []Fault
	claims                   int
	released, acked          []uint32
}

func (e *holdEnv) Expired(GroupID) bool          { return e.expired }
func (e *holdEnv) IndexCount(GroupID) int        { return e.n }
func (e *holdEnv) Admitted(string, GroupID) bool { return !e.refused }
func (e *holdEnv) Joined(string, TypeID) bool    { return e.joined }
func (e *holdEnv) HaveTTL() int                  { return 3 }
func (e *holdEnv) Fault(_ string, f Fault)       { e.faults = append(e.faults, f) }
func (e *holdEnv) NoteClaim(string, GroupID)     { e.claims++ }
func (e *holdEnv) Release(_ string, _ GroupID, i uint32) {
	e.released = append(e.released, i)
}
func (e *holdEnv) OriginAcked(_ GroupID, i uint32) { e.acked = append(e.acked, i) }

func holdBits(is ...uint32) Bits {
	var b Bits
	for _, i := range is {
		b.Set(i)
	}
	return b
}

// TestOnHoldingIgnored: on_holding's three early returns, in the spec's order. An expired group is
// ignored before its holding is checked, a holding that fails validHave is a fault before p's
// unknown groups are counted, and a group beyond them is ignored. None leaves an entry or calls
// the node otherwise.
func TestOnHoldingIgnored(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{1}, 0)
	for _, c := range []struct {
		name             string
		expired, refused bool
		bits             Bits
		fault            bool
	}{
		{"expired, invalid", true, false, holdBits(8), false},
		{"expired", true, false, holdBits(1), false},
		{"invalid", false, false, holdBits(8), true},
		{"invalid, not admitted", false, true, holdBits(8), true},
		{"not admitted", false, true, holdBits(1), false},
	} {
		env := &holdEnv{expired: c.expired, refused: c.refused, joined: true, n: 8}
		h := PeerHoldings[string]{}
		got := h.OnHolding(env, "a", Have{Group: g, Bits: c.bits, ClaimAll: true})
		var want []Fault
		if c.fault {
			want = []Fault{FaultInvalidHolding}
		}
		if got != nil || h.Of("a", g) != nil || !slices.Equal(env.faults, want) || env.claims != 0 ||
			env.released != nil || env.acked != nil {
			t.Errorf("%s: newly %v, entry %+v, faults %v (want %v), claims %d, released %v, acked %v",
				c.name, got, h.Of("a", g), env.faults, want, env.claims, env.released, env.acked)
		}
	}
}

// TestOnHolding: five holdings from one peer of a group of 16 indices, each checked for what it
// returns, the entry it leaves, and what it asks of the node.
//  1. {1, 3}: both new, each released and acknowledged.
//  2. {3, 4} with claim_all, the entry aged to 1 meanwhile and the link not joined: 4 new; 4
//     released and acknowledged, then 3 released again (a copy written since); no note_claim, and
//     claim_all not set: a claim on a link that has not joined counts as a plain holding (seacast.md
//     §4.6); the lifetime back to HAVE_TTL.
//  3. {5} with complete, the link now joined: 5 new; still no claim_all, as this holding claims
//     nothing; complete set; no note_claim.
//  4. {1} with claim_all: nothing new; claim_all set; note_claim once; 1 released, nothing
//     acknowledged.
//  5. empty, no flag: nothing new and no call; both flags kept.
func TestOnHolding(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{2}, 0)
	h := PeerHoldings[string]{}
	env := &holdEnv{n: 16}
	for k, c := range []struct {
		m                  Have
		joined             bool
		newly, rel, ack    []uint32
		claims             int
		bits               []uint32
		claimAll, complete bool
	}{
		{Have{Bits: holdBits(1, 3)}, false, []uint32{1, 3}, []uint32{1, 3}, []uint32{1, 3}, 0, []uint32{1, 3}, false, false},
		{Have{Bits: holdBits(3, 4), ClaimAll: true}, false, []uint32{4}, []uint32{4, 3}, []uint32{4}, 0, []uint32{1, 3, 4}, false, false},
		{Have{Bits: holdBits(5), Complete: true}, true, []uint32{5}, []uint32{5}, []uint32{5}, 0, []uint32{1, 3, 4, 5}, false, true},
		{Have{Bits: holdBits(1), ClaimAll: true}, true, nil, []uint32{1}, nil, 1, []uint32{1, 3, 4, 5}, true, true},
		{Have{}, true, nil, nil, nil, 0, []uint32{1, 3, 4, 5}, true, true},
	} {
		env.joined, env.claims, env.released, env.acked = c.joined, 0, nil, nil
		if e := h.Of("a", g); e != nil {
			e.TTL = 1
		}
		c.m.Group = g
		got := h.OnHolding(env, "a", c.m)
		e := h.Of("a", g)
		if !slices.Equal(got, c.newly) || e == nil || !slices.Equal(e.Bits.Indices(), c.bits) || e.TTL != 3 ||
			e.ClaimAll != c.claimAll || e.Complete != c.complete || env.claims != c.claims ||
			!slices.Equal(env.released, c.rel) || !slices.Equal(env.acked, c.ack) || env.faults != nil {
			t.Fatalf("holding %d: newly %v (want %v), entry %+v (want bits %v, claim_all %v, complete %v, TTL 3), "+
				"claims %d (want %d), released %v (want %v), acked %v (want %v), faults %v",
				k+1, got, c.newly, e, c.bits, c.claimAll, c.complete, env.claims, c.claims, env.released, c.rel,
				env.acked, c.ack, env.faults)
		}
	}
}

// TestHaveTargets: fill's targets (§4.2). A claim goes to the scope and the sender, the sender
// once; a duplicate to the sender alone; a chunk of the node's own decode, with no sender, to the
// scope on a claim and to nobody otherwise. The scope given is not written to.
func TestHaveTargets(t *testing.T) {
	scope := []string{"a", "b"}
	for _, c := range []struct {
		from           string
		hasFrom, claim bool
		want           []string
	}{
		{"a", true, true, []string{"a", "b"}},
		{"c", true, true, []string{"a", "b", "c"}},
		{"", false, true, []string{"a", "b"}},
		{"a", true, false, []string{"a"}},
		{"c", true, false, []string{"c"}},
		{"", false, false, nil},
	} {
		if got := haveTargets(scope, c.from, c.hasFrom, c.claim); !slices.Equal(got, c.want) {
			t.Errorf("from %q (%v), claim %v: %v, want %v", c.from, c.hasFrom, c.claim, got, c.want)
		}
	}
	if got := haveTargets(nil, "a", true, true); !slices.Equal(got, []string{"a"}) {
		t.Errorf("an empty scope, claim: %v, want the sender", got)
	}
	roomy := make([]string, 2, 3)
	copy(roomy, scope)
	haveTargets(roomy, "c", true, true)
	if roomy[:3][2] != "" {
		t.Errorf("the scope's array written to: %v", roomy[:3])
	}
}
