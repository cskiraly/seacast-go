package seacast

import (
	"slices"
	"testing"
	"time"

	"github.com/cskiraly/seacast-go/wire"
)

// The custody tests: a node with
// its own relations runs the payload and a column type of 4 families (custType), whose custody is
// custTable's, by the node id's first byte. The node is A; its peers are named by their ids' first
// bytes, and U's id is unknown to the host.

const (
	custFams  = 4
	custCells = 4
)

// custTable is each node's custody of the column type, by its id's first byte, whatever the count:
// A custodies families 3 and 1 (in that order), C family 3, D families 0 and 2, E family 1.
var custTable = map[byte][]FamilyID{'A': {3, 1}, 'C': {3}, 'D': {0, 2}, 'E': {1}}

// custType is the column type: custCells cells a group, complete at all of them, every chunk valid,
// every gate open; a group's family is its index.
type custType struct{}

func (custType) IndexCount(GroupID) int                 { return custCells }
func (custType) Threshold(GroupID) int                  { return custCells }
func (custType) Verify(Chunk) Verdict                   { return VerdictAccept }
func (custType) Authenticable(GroupID) bool             { return true }
func (custType) Family(g GroupID) FamilyID              { return FamilyID(g.Index()) }
func (custType) FamilyCount() int                       { return custFams }
func (custType) Custody(id NodeID, _ uint64) []FamilyID { return slices.Clone(custTable[id[0]]) }
func (custPayload) IndexCount(GroupID) int              { return custCells }
func (custPayload) Threshold(GroupID) int               { return custCells }
func (custPayload) Verify(Chunk) Verdict                { return VerdictAccept }
func (custPayload) Authenticable(GroupID) bool          { return true }
func (custReg) Type(t TypeID) (ObjectType, bool)        { return custTypeOf(t) }
func (h custHost) NodeID(p string) (NodeID, bool)       { return custID(p), p != "U" }
func custGroup(fam uint16) GroupID                      { return NewGroupID(TypeColumn, [32]byte{7}, fam) }
func custJoin(i Interest, count uint64) Join            { return custJoinOf(TypeColumn, i, count) }
func custJoinOf(t TypeID, i Interest, count uint64) Join {
	return Join{ObjectType: t, ForkDigest: custDigest, Interest: i, CustodyCount: count, Duty: DutyForward, Colours: 1}
}
func custID(p string) (id NodeID) { id[0] = p[0]; return id }
func custCell(g GroupID, i uint32) Chunk {
	return Chunk{Group: g, Index: i, Data: make([]byte, wire.BytesPerCell), Proof: make([]byte, wire.KZGProofLen)}
}

// custPayload is the payload, as plain as custType; custReg runs both.
type custPayload struct{}
type custReg struct{}

func custTypeOf(t TypeID) (ObjectType, bool) {
	switch t {
	case TypePayload:
		return custPayload{}, true
	case TypeColumn:
		return custType{}, true
	}
	return nil, false
}

// custHost is the rig's host with the peers' node ids (NodeIDs).
type custHost struct{ *nodeRig }

var custDigest = [4]byte{1, 2, 3, 4}

// newCustodyRig is a forwarding node A at R_NODE 1 with its own relations, custody count count of the
// column type (0: none named), linked to peers, each of which has sent the JOIN joins names (none
// where it names none); the node's own JOINs are sent and drained.
func newCustodyRig(t *testing.T, count uint64, joins map[string]Join, peers ...string) *nodeRig {
	t.Helper()
	return newCustodyRigWith(t, count, joins, custRigOpts{}, peers...)
}

// custRigOpts changes newCustodyRig's node: its config (cfg, after the rig's own), its writer's
// config, and each link's queue (queue; nil: 64 places).
type custRigOpts struct {
	cfg    func(*Config)
	writer WriterConfig
	queue  func() Queue
}

// newCustodyRigWith is newCustodyRig with o's changes.
func newCustodyRigWith(t *testing.T, count uint64, joins map[string]Join, o custRigOpts, peers ...string) *nodeRig {
	t.Helper()
	cfg := Config{Duty: DutyForward, RNode: 1, SourceR: 6, Paced: true, ForkDigest: custDigest, NodeID: custID("A"),
		RelationParams: RelationParams{M: 1, FLo: 2, FHi: 3, DOut: 2, DOutFast: 2, DOutMax: 3, Symmetric: true}}
	if count > 0 {
		cfg.CustodyCounts = map[TypeID]uint64{TypeColumn: count}
	}
	if o.cfg != nil {
		o.cfg(&cfg)
	}
	r := &nodeRig{t: t, now: time.Unix(100, 0), refs: map[string]QueueRef{}, count: custCells}
	clock := func() time.Time { return r.now }
	w := NewWriter(NewByteRoom(1<<30, time.Second, clock, nil), clock,
		func(e End, rep Report) { r.reports = append(r.reports, memReport{e, rep}) }, o.writer)
	r.n = NewNode[string](cfg, custHost{r}, w, custReg{})
	r.n.cfg.Relations = true
	for _, p := range peers {
		q := NewQueue(64, nil)
		if o.queue != nil {
			q = o.queue()
		}
		r.refs[p] = r.n.AttachQueue(r.now, r.n.LinkUp(r.now, p, ConnUnknown, nil).End(), q)
		r.n.joinLink(p)
		if j, ok := joins[p]; ok {
			r.frame(p, j)
		}
		r.drain(p, nil)
	}
	return r
}

// custPeers are the rules tests' peers: B joins ALL, C DERIVED at 1 (family 3), D DERIVED at 2
// (families 0 and 2), E sends no JOIN, U DERIVED with an id the host doesn't know, F DECLARED.
var custPeers = []string{"B", "C", "D", "E", "U", "F"}

func custPeerJoins() map[string]Join {
	return map[string]Join{"B": custJoin(InterestAll, 0), "C": custJoin(InterestDerived, 1),
		"D": custJoin(InterestDerived, 2), "U": custJoin(InterestDerived, 2), "F": custJoin(InterestDeclared, 0)}
}

// TestCustodyJoinAndDuty: the node JOINs the column type as DERIVED with its count where it custodies
// some families, and ALL where it names no count, 0, or every family; the payload always ALL. Its
// families with duty are its custody in order (DERIVED), every family (ALL), family 0 for the
// payload, none without FORWARD duty; it wants a family pushed only in its custody.
func TestCustodyJoinAndDuty(t *testing.T) {
	for _, c := range []struct {
		count    uint64
		interest Interest
		join     uint64
		fams     []FamilyID
	}{
		{2, InterestDerived, 2, []FamilyID{1, 3}},
		{0, InterestAll, 0, []FamilyID{0, 1, 2, 3}},
		{custFams, InterestAll, 0, []FamilyID{0, 1, 2, 3}},
	} {
		r := newCustodyRig(t, c.count, nil)
		env := r.n.relEnv()
		if j := env.OurJoin(TypeColumn); j.Interest != c.interest || j.CustodyCount != c.join || j.Duty != DutyForward {
			t.Errorf("count %d: our column JOIN %+v, want interest %d, count %d, FORWARD", c.count, j, c.interest, c.join)
		}
		if j := env.OurJoin(TypePayload); j.Interest != InterestAll || j.CustodyCount != 0 {
			t.Errorf("count %d: our payload JOIN %+v, want ALL", c.count, j)
		}
		if got := env.FamiliesWithDuty(TypeColumn); !slices.Equal(got, c.fams) {
			t.Errorf("count %d: column families with duty %v, want %v", c.count, got, c.fams)
		}
		if got := env.FamiliesWithDuty(TypePayload); !slices.Equal(got, []FamilyID{0}) {
			t.Errorf("count %d: payload families with duty %v, want [0]", c.count, got)
		}
		for fam := range FamilyID(custFams) {
			if got, want := env.WantsFamily(TypeColumn, fam), slices.Contains(c.fams, fam); got != want {
				t.Errorf("count %d: wants family %d %v, want %v", c.count, fam, got, want)
			}
		}
		r.n.cfg.Duty = DutyNone
		if got := env.FamiliesWithDuty(TypeColumn); got != nil {
			t.Errorf("count %d: without duty, column families with duty %v, want none", c.count, got)
		}
	}
}

// TestCustodyInterest: a peer's interest in a column group follows its JOIN: all of it for ALL, for
// DERIVED with the group's family in its custody, for no JOIN kept, and for DERIVED with an id the
// host doesn't know; none for DERIVED outside its custody and for DECLARED. Covers says the same per
// family, declared holds for DECLARED alone, and the heartbeat gossip reads the same interest.
func TestCustodyInterest(t *testing.T) {
	r := newCustodyRig(t, 2, custPeerJoins(), custPeers...)
	covers := map[string][]FamilyID{"B": {0, 1, 2, 3}, "C": {3}, "D": {0, 2}, "E": {0, 1, 2, 3}, "U": {0, 1, 2, 3}, "F": nil}
	joins := custPeerJoins()
	for _, p := range custPeers {
		for fam := range FamilyID(custFams) {
			g, want := custGroup(uint16(fam)), slices.Contains(covers[p], fam)
			b := r.n.interest(p, g)
			if all := b == nil; all != want || (!want && b.Count() != 0) {
				t.Errorf("%s family %d: interest %v, want all %v", p, fam, b, want)
			}
			if gb := (nodeGossipEnv[string]{r.n}).Interest(p, g); (gb == nil) != want {
				t.Errorf("%s family %d: the gossip's interest %v, want all %v", p, fam, gb, want)
			}
			if j, ok := joins[p]; ok {
				if got := r.n.relEnv().Covers(p, TypeColumn, j, fam); got != want {
					t.Errorf("%s family %d: covers %v, want %v", p, fam, got, want)
				}
			}
		}
		if got := r.n.declared(p, custGroup(1)); got != (p == "F") {
			t.Errorf("%s: declared %v, want %v", p, got, p == "F")
		}
	}
}

// TestCustodyOwnInterest: the node asks for, and counts as owed, the groups of its custody only: an
// offer of a group outside it is not taken up, and its own interest in such a group is none.
func TestCustodyOwnInterest(t *testing.T) {
	r := newCustodyRig(t, 2, custPeerJoins(), custPeers...)
	if b := (nodeEnv[string]{r.n}).Interest(custGroup(0)); b == nil || b.Count() != 0 {
		t.Errorf("own interest in family 0: %v, want none", b)
	}
	if b := (nodeEnv[string]{r.n}).Interest(custGroup(1)); b == nil || b.Count() != custCells {
		t.Errorf("own interest in family 1: %v, want all %d", b, custCells)
	}
	o := nodeOfferEnv[string]{r.n}
	if o.Wants(custGroup(0), 0) || !o.Wants(custGroup(3), 0) {
		t.Errorf("offer wants: family 0 %v, family 3 %v; want false, true", o.Wants(custGroup(0), 0), o.Wants(custGroup(3), 0))
	}
}

// TestCustodySourcePushes: the node publishes a group of family 1; with SourceR 6 its pushes go to
// every peer whose interest covers family 1 (B, E, U), each every chunk, and to no other (C, D, F),
// which is offered nothing either, before and after the acknowledgements.
func TestCustodySourcePushes(t *testing.T) {
	r := newCustodyRig(t, 2, custPeerJoins(), custPeers...)
	g := custGroup(1)
	var shards []Chunk
	for i := range uint32(custCells) {
		shards = append(shards, custCell(g, i))
	}
	r.n.Publish(r.now, PublishInput{Shards: shards})
	want := []string{"g/0", "g/1", "g/2", "g/3"}
	got := map[string][]string{}
	for _, p := range custPeers {
		got[p] = chunksTo(r, p, g)
	}
	for _, p := range []string{"B", "E", "U"} {
		if s := slices.Sorted(slices.Values(got[p])); !slices.Equal(s, want) {
			t.Errorf("%s got %q at the publish, want %q", p, got[p], want)
		}
		r.frame(p, Have{Group: g, Bits: bitsOf(0, 1, 2, 3)})
	}
	for _, p := range []string{"C", "D", "F"} {
		if len(got[p]) != 0 {
			t.Errorf("%s got %q at the publish, want nothing", p, got[p])
		}
		if s := chunksTo(r, p, g); len(s) != 0 {
			t.Errorf("%s got %q after the acknowledgements, want nothing", p, s)
		}
	}
}

// custSiteRig is a node joined ALL on the column type (every family with duty), linked to B, C, D
// and E, all joined ALL, whose only relation of the column type is in family 2: out-pushees B and E,
// in-pusher B.
func custSiteRig(t *testing.T) *nodeRig {
	t.Helper()
	return custSiteRigWith(t, custRigOpts{})
}

// custSiteRigWith is custSiteRig with o's changes to the node.
func custSiteRigWith(t *testing.T, o custRigOpts) *nodeRig {
	t.Helper()
	joins := map[string]Join{}
	for _, p := range []string{"B", "C", "D", "E"} {
		joins[p] = custJoin(InterestAll, 0)
	}
	r := newCustodyRigWith(t, 0, joins, o, "B", "C", "D", "E")
	for _, p := range []string{"B", "E"} {
		r.n.rel.link(p, TypeColumn).pushOut[relPair{2, 0}] = struct{}{}
	}
	r.n.rel.link("B", TypeColumn).pushIn[relPair{2, 0}] = struct{}{}
	r.n.rel.changed()
	if got := r.n.rel.OutPushees(TypeColumn, 2, 0); !slices.Equal(got, []string{"B", "E"}) {
		t.Fatalf("family 2's out-pushees %q, want [B E]", got)
	}
	return r
}

// TestCustodySites: each place that takes a group's relation takes its own family's (all
// six sites): with a relation in family 2 only, a group of family 2 gets that relation, where family
// 0's (none) would give every link or nobody.
func TestCustodySites(t *testing.T) {
	r := custSiteRig(t)
	g := custGroup(2)
	links := []string{"B", "C", "D", "E"}
	if got := r.n.sourcePool(g, 0); !slices.Equal(got, []string{"B", "E"}) {
		t.Errorf("sourcePool: %q, want [B E]", got)
	}
	if got := (nodeSourceEnv[string]{r.n, g}).Pool(0); !slices.Equal(got, []string{"B", "E"}) {
		t.Errorf("the source plan's pool: %q, want [B E]", got)
	}
	if got := r.n.repairTo(g, 0); !slices.Equal(got, []string{"B", "E"}) {
		t.Errorf("repairTo: %q, want [B E]", got)
	}
	if got := r.n.scope(g); !slices.Equal(got, []string{"B"}) {
		t.Errorf("scope: %q, want [B]", got)
	}
	for _, p := range links {
		if got, want := r.n.gossipEligible(p, g), p == "C" || p == "D"; got != want {
			t.Errorf("gossipEligible(%s): %v, want %v", p, got, want)
		}
	}
	if got := r.n.sourcePool(custGroup(0), 0); !slices.Equal(got, links) {
		t.Errorf("sourcePool of family 0, which has no relation: %q, want every link", got)
	}
	// forwardOn: a chunk of g from D is forwarded at R_NODE 1 to the relation's pushee that wants it.
	r.frame("D", custCell(g, 0))
	pushed := 0
	for _, p := range links {
		for _, s := range chunksTo(r, p, g) {
			if s == "g/0" {
				if p != "B" && p != "E" {
					t.Errorf("forwarded to %s, outside family 2's relation", p)
				}
				pushed++
			}
		}
	}
	if pushed != 1 {
		t.Errorf("forwarded %d copies, want 1 (R_NODE 1, over family 2's relation)", pushed)
	}
}
