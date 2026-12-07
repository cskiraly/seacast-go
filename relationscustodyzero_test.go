package seacast

import (
	"slices"
	"testing"
)

// The zero-custody tests:
// Config.ZeroCustody makes a count of 0 JOIN as DERIVED 0, a node that custodies no family; without
// it, 0 JOINs ALL as before. The rig is relationscustody_test.go's: node A, the column type of 4
// families (custType, custTable's custody whatever the count) and the payload.

// zeroCustody is custRigOpts that put the column type in ZeroCustody.
var zeroCustody = custRigOpts{cfg: func(c *Config) { c.ZeroCustody = map[TypeID]bool{TypeColumn: true} }}

// TestZeroCustodyJoin: with the column type in ZeroCustody, the node at count 0 (named at 0, or not
// named) JOINs it as DERIVED 0, has no family with duty, wants no family pushed, has no interest in
// any of its groups and takes up no offer of one; the payload, which has no Custody, stays ALL with
// family 0. Counts above 0 JOIN as without the switch. Without it (or with only the payload in it),
// count 0 JOINs ALL with every family.
func TestZeroCustodyJoin(t *testing.T) {
	named0 := custRigOpts{cfg: func(c *Config) {
		zeroCustody.cfg(c)
		c.CustodyCounts = map[TypeID]uint64{TypeColumn: 0}
	}}
	payloadOnly := custRigOpts{cfg: func(c *Config) { c.ZeroCustody = map[TypeID]bool{TypePayload: true} }}
	for _, c := range []struct {
		name     string
		count    uint64
		o        custRigOpts
		interest Interest
		fams     []FamilyID
	}{
		{"switch on, count 0 not named", 0, zeroCustody, InterestDerived, nil},
		{"switch on, count 0 named", 0, named0, InterestDerived, nil},
		{"switch on, count 2", 2, zeroCustody, InterestDerived, []FamilyID{1, 3}},
		{"switch on, every family", custFams, zeroCustody, InterestAll, []FamilyID{0, 1, 2, 3}},
		{"switch off, count 0", 0, custRigOpts{}, InterestAll, []FamilyID{0, 1, 2, 3}},
		{"payload only in the switch, count 0", 0, payloadOnly, InterestAll, []FamilyID{0, 1, 2, 3}},
	} {
		r := newCustodyRigWith(t, c.count, nil, c.o)
		env := r.n.relEnv()
		wantCount := c.count
		if c.interest == InterestAll {
			wantCount = 0
		}
		if j := env.OurJoin(TypeColumn); j.Interest != c.interest || j.CustodyCount != wantCount || j.Duty != DutyForward {
			t.Errorf("%s: our column JOIN %+v, want interest %d, count %d, FORWARD", c.name, j, c.interest, wantCount)
		}
		if j := env.OurJoin(TypePayload); j.Interest != InterestAll || j.CustodyCount != 0 {
			t.Errorf("%s: our payload JOIN %+v, want ALL", c.name, j)
		}
		if got := env.FamiliesWithDuty(TypeColumn); !slices.Equal(got, c.fams) {
			t.Errorf("%s: column families with duty %v, want %v", c.name, got, c.fams)
		}
		if got := env.FamiliesWithDuty(TypePayload); !slices.Equal(got, []FamilyID{0}) {
			t.Errorf("%s: payload families with duty %v, want [0]", c.name, got)
		}
		for fam := range FamilyID(custFams) {
			want := slices.Contains(c.fams, fam)
			if got := env.WantsFamily(TypeColumn, fam); got != want {
				t.Errorf("%s: wants family %d %v, want %v", c.name, fam, got, want)
			}
			g := custGroup(uint16(fam))
			if b := (nodeEnv[string]{r.n}).Interest(g); b == nil || (b.Count() == custCells) != want || (!want && b.Count() != 0) {
				t.Errorf("%s: own interest in family %d %v, want all %v", c.name, fam, b, want)
			}
			if got := (nodeOfferEnv[string]{r.n}).Wants(g, 0); got != want {
				t.Errorf("%s: offer of family %d wanted %v, want %v", c.name, fam, got, want)
			}
		}
	}
}

// TestZeroCustodyCovers: a peer's DERIVED JOIN at count 0 covers no family, though custTable gives its
// id families at any count (C family 3, E family 1): its interest in each column group is none, the
// gossip's too, and Covers is false. This holds with the switch on or off, since the switch is the
// sender's.
func TestZeroCustodyCovers(t *testing.T) {
	for _, o := range []custRigOpts{{}, zeroCustody} {
		joins := map[string]Join{"C": custJoin(InterestDerived, 0), "E": custJoin(InterestDerived, 0)}
		r := newCustodyRigWith(t, 2, joins, o, "C", "E")
		for _, p := range []string{"C", "E"} {
			for fam := range FamilyID(custFams) {
				g := custGroup(uint16(fam))
				if b := r.n.interest(p, g); b == nil || b.Count() != 0 {
					t.Errorf("switch %v, %s family %d: interest %v, want none", o.cfg != nil, p, fam, b)
				}
				if b := (nodeGossipEnv[string]{r.n}).Interest(p, g); b == nil || b.Count() != 0 {
					t.Errorf("switch %v, %s family %d: the gossip's interest %v, want none", o.cfg != nil, p, fam, b)
				}
				if r.n.relEnv().Covers(p, TypeColumn, joins[p], fam) {
					t.Errorf("switch %v, %s family %d: covers, want not", o.cfg != nil, p, fam)
				}
			}
		}
	}
}

// TestZeroCustodyPublish: the node at count 0 with the switch on publishes a group of family 3: every
// chunk goes to each peer whose interest covers family 3 (B joined ALL, C DERIVED 1, U DERIVED with an
// id the host doesn't know) and to no other (D DERIVED 2 with families 0 and 2, F DECLARED, E DERIVED
// 0), before and after the acknowledgements.
func TestZeroCustodyPublish(t *testing.T) {
	joins := custPeerJoins()
	joins["E"] = custJoin(InterestDerived, 0)
	r := newCustodyRigWith(t, 0, joins, zeroCustody, custPeers...)
	if j := r.n.relEnv().OurJoin(TypeColumn); j.Interest != InterestDerived || j.CustodyCount != 0 {
		t.Fatalf("our column JOIN %+v, want DERIVED 0", j)
	}
	g := custGroup(3)
	var shards []Chunk
	for i := range uint32(custCells) {
		shards = append(shards, custCell(g, i))
	}
	res := r.n.Publish(r.now, PublishInput{Shards: shards})
	if res.Refused || res.PeersAdmitted != 3 {
		t.Errorf("publish %+v, want 3 peers admitted (B, C, U)", res)
	}
	want := []string{"g/0", "g/1", "g/2", "g/3"}
	for _, p := range []string{"B", "C", "U"} {
		if s := slices.Sorted(slices.Values(chunksTo(r, p, g))); !slices.Equal(s, want) {
			t.Errorf("%s got %q at the publish, want %q", p, s, want)
		}
		r.frame(p, Have{Group: g, Bits: bitsOf(0, 1, 2, 3)})
	}
	for _, p := range []string{"D", "E", "F"} {
		if s := chunksTo(r, p, g); len(s) != 0 {
			t.Errorf("%s got %q, want nothing", p, s)
		}
	}
}

// TestZeroCustodyNotPushed: a node at count 2 (families 1 and 3) publishes a group of family 1; E,
// which JOINs DERIVED 0 though custTable gives it family 1, gets nothing of it, while B (ALL) gets
// every chunk. E is no candidate for a relation in any family, where B and D (ALL) are, so no relay
// pushes to it either.
func TestZeroCustodyNotPushed(t *testing.T) {
	joins := map[string]Join{"B": custJoin(InterestAll, 0), "E": custJoin(InterestDerived, 0),
		"D": custJoin(InterestAll, 0)}
	r := newCustodyRig(t, 2, joins, "B", "D", "E")
	g := custGroup(1)
	var shards []Chunk
	for i := range uint32(custCells) {
		shards = append(shards, custCell(g, i))
	}
	r.n.Publish(r.now, PublishInput{Shards: shards})
	if s := chunksTo(r, "B", g); len(s) != custCells {
		t.Errorf("B got %q of the published group, want all %d", s, custCells)
	}
	if s := chunksTo(r, "E", g); len(s) != 0 {
		t.Errorf("E got %q of the published group, want nothing", s)
	}
	for fam := range FamilyID(custFams) {
		for _, d := range []Direction{DirectionIn, DirectionOut, DirectionBoth} {
			if got := r.n.rel.candidates(r.n.relEnv(), TypeColumn, fam, 0, d); !slices.Equal(got, []string{"B", "D"}) {
				t.Errorf("family %d, direction %d: relation candidates %q, want [B D]", fam, d, got)
			}
		}
	}
}
