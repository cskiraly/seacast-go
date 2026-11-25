package seacast

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

// What TestRelationsGraftCheck leaves out, from seacast.md §4.1 and §6.3: the checks at a JOIN,
// the link's room, the backoff after a PRUNE, the owed messages' order, the upkeep's counts over
// several peers, and a closed connection.

type uSent struct {
	to     string
	m      Message
	urgent bool
}

type uEnv struct {
	now       time.Time
	prm       RelationParams
	room      int // entries the queues still admit, all peers together
	sent      []uSent
	woken     []string
	announced []string
	duty      []FamilyID
	covers    func(q string, fam FamilyID) bool
}

var uDigest = [4]byte{1, 2, 3, 4}

func uJoin(t TypeID) Join {
	return Join{ObjectType: t, ForkDigest: uDigest, Interest: InterestAll, Duty: DutyForward, Colours: 1}
}

func newUEnv() *uEnv {
	return &uEnv{now: time.Unix(100, 0), room: 1000, duty: []FamilyID{0},
		prm: RelationParams{M: 1, FLo: 1, FHi: 4, DOut: 1, DOutFast: 1, DOutMax: 4}}
}

func (e *uEnv) Now() time.Time                       { return e.now }
func (e *uEnv) RunsType(t TypeID) bool               { return t == TypePayload }
func (e *uEnv) RelationParams(TypeID) RelationParams { return e.prm }
func (e *uEnv) OurJoin(t TypeID) Join                { return uJoin(t) }
func (e *uEnv) HasRoom(string) bool                  { return e.room > 0 }
func (e *uEnv) Wake(p string)                        { e.woken = append(e.woken, p) }
func (e *uEnv) FamiliesWithDuty(TypeID) []FamilyID   { return e.duty }
func (e *uEnv) WantsFamily(TypeID, FamilyID) bool    { return true }
func (e *uEnv) FastUplink() bool                     { return false }
func (e *uEnv) Sample(ps []string, k int) []string   { return ps[:k] }
func (e *uEnv) Covers(q string, _ TypeID, _ Join, fam FamilyID) bool {
	return e.covers == nil || e.covers(q, fam)
}
func (e *uEnv) Announce(p string, _ TypeID, fam FamilyID, c Colour) {
	e.announced = append(e.announced, fmt.Sprintf("%s %d/%d", p, fam, c))
}
func (e *uEnv) Send(p string, m Message, urgent bool) bool {
	if e.room == 0 {
		return false
	}
	e.room--
	e.sent = append(e.sent, uSent{p, m, urgent})
	return true
}

// take returns what was sent since the last take.
func (e *uEnv) take() []uSent {
	s := e.sent
	e.sent = nil
	return s
}

// linked makes a link with each peer: its JOIN, answered by ours.
func linked(t *testing.T, r *Relations[string], e *uEnv, ps ...string) {
	t.Helper()
	for _, p := range ps {
		r.OnJoin(e, p, uJoin(TypePayload))
		if !r.Joined(p, TypePayload) {
			t.Fatalf("%s: no link after its JOIN", p)
		}
	}
	e.take()
}

func TestRelationsJoin(t *testing.T) {
	r, e := NewRelations[string](), newUEnv()
	bad := map[string]Join{"a type not run": uJoin(TypeColumn), "other colours": uJoin(TypePayload),
		"another fork": uJoin(TypePayload)}
	j := bad["other colours"]
	j.Colours = 2
	bad["other colours"] = j
	j = bad["another fork"]
	j.ForkDigest = [4]byte{9}
	bad["another fork"] = j
	for name, j := range bad {
		r.OnJoin(e, "p", j)
		if _, ok := r.JoinOf("p", j.ObjectType); ok || len(e.sent) > 0 {
			t.Fatalf("%s: kept %v, sent %v", name, ok, e.sent)
		}
	}
	r.OnJoin(e, "p", uJoin(TypePayload))
	if got := e.take(); len(got) != 1 || got[0].m != Message(uJoin(TypePayload)) || !got[0].urgent {
		t.Fatalf("the answer: %+v, want our JOIN on the urgent lane", got)
	}
	r.OnJoin(e, "p", uJoin(TypePayload))
	if got := e.take(); len(got) != 0 {
		t.Fatalf("a second JOIN answered again: %+v", got)
	}
	e.room = 0 // a full queue: our answer is owed, and the link waits for it
	r.OnJoin(e, "q", uJoin(TypePayload))
	if r.Joined("q", TypePayload) || !r.Owed("q") || !slices.Equal(e.woken, []string{"q"}) {
		t.Fatalf("owed JOIN: joined %v, owed %v, woken %v", r.Joined("q", TypePayload), r.Owed("q"), e.woken)
	}
	e.room = 1
	r.QueueOwedRelations(e, "q")
	if got := e.take(); len(got) != 1 || !got[0].urgent || !r.Joined("q", TypePayload) {
		t.Fatalf("owed JOIN queued: %+v, joined %v", got, r.Joined("q", TypePayload))
	}
}

func TestRelationsUnjoined(t *testing.T) {
	r, e := NewRelations[string](), newUEnv()
	r.OnGraft(e, "p", Graft{ObjectType: TypePayload, Direction: DirectionIn})
	r.OnPrune(e, "p", Prune{ObjectType: TypePayload, Direction: DirectionOut})
	linked(t, r, e, "q")
	r.OnGraft(e, "q", Graft{ObjectType: TypeColumn, Direction: DirectionIn})
	if len(e.sent) > 0 || r.lookup("p", TypePayload) != nil || r.lookup("q", TypeColumn) != nil {
		t.Fatalf("a GRAFT or PRUNE with no link left state or an answer: sent %+v", e.sent)
	}
}

func TestRelationsBackoff(t *testing.T) {
	r, e := NewRelations[string](), newUEnv()
	e.prm.PruneBackoff = 10 * time.Second
	e.prm.DOut = 0
	linked(t, r, e, "p")
	r.OnPrune(e, "p", Prune{ObjectType: TypePayload, Direction: DirectionOut}) // "I will not push you"
	r.MaintainRelations(e, TypePayload)
	if got := e.take(); len(got) != 0 {
		t.Fatalf("grafted in the backoff: %+v", got)
	}
	e.now = e.now.Add(10 * time.Second)
	r.MaintainRelations(e, TypePayload)
	want := Graft{ObjectType: TypePayload, Direction: DirectionIn}
	if got := e.take(); len(got) != 1 || got[0].m != Message(want) {
		t.Fatalf("after the backoff: %+v, want %+v", got, want)
	}
	r.OnPrune(e, "p", Prune{ObjectType: TypePayload, Family: 7, Direction: DirectionIn}) // the old one runs out
	if l := r.lookup("p", TypePayload); len(l.backoff) != 1 || l.backoff[relBackoff{relPair{7, 0}, DirectionOut}].IsZero() {
		t.Fatalf("backoffs: %v, want only (7, 0, OUT)", l.backoff)
	}
	e.prm.PruneBackoff = 0
	r2 := NewRelations[string]()
	linked(t, r2, e, "p")
	r2.OnPrune(e, "p", Prune{ObjectType: TypePayload, Direction: DirectionOut})
	if l := r2.lookup("p", TypePayload); len(l.backoff) != 0 {
		t.Fatalf("a backoff of 0 kept %v", l.backoff)
	}
	e.prm.PruneBackoff, e.prm.Symmetric = time.Second, true // a symmetric PRUNE: both directions
	r3 := NewRelations[string]()
	linked(t, r3, e, "p")
	r3.OnPrune(e, "p", Prune{ObjectType: TypePayload, Direction: DirectionIn})
	if l := r3.lookup("p", TypePayload); len(l.backoff) != 2 {
		t.Fatalf("a symmetric PRUNE's backoffs: %v", l.backoff)
	}
}

func TestRelationsRoom(t *testing.T) {
	r, e := NewRelations[string](), newUEnv()
	e.prm.MaxRelations = 1
	linked(t, r, e, "p")
	r.OnGraft(e, "p", Graft{ObjectType: TypePayload, Direction: DirectionIn}) // "push me": accepted
	want := Graft{ObjectType: TypePayload, Direction: DirectionOut, Answer: true}
	if got := e.take(); len(got) != 1 || got[0].m != Message(want) || !r.Pushes("p", TypePayload, 0, 0) {
		t.Fatalf("accepted: %+v, want %+v and the relation", got, want)
	}
	if !slices.Equal(e.announced, []string{"p 0/0"}) {
		t.Fatalf("announced %v, want what we hold of 0/0 to p", e.announced)
	}
	r.OnGraft(e, "p", Graft{ObjectType: TypePayload, Family: 1, Direction: DirectionIn})
	e.prm.PruneBackoff = time.Second
	r.OnPrune(e, "p", Prune{ObjectType: TypePayload, Family: 2, Direction: DirectionOut})
	e.duty = []FamilyID{3}
	r.MaintainRelations(e, TypePayload)
	l := r.lookup("p", TypePayload)
	if got := e.take(); len(got) != 0 || len(l.backoff) != 0 || r.Pushes("p", TypePayload, 1, 0) {
		t.Fatalf("over the limit: sent %+v, backoffs %v", got, l.backoff)
	}
	r.OnGraft(e, "p", Graft{ObjectType: TypePayload, Direction: DirectionIn}) // the pair it has: yes again
	if got := e.take(); len(got) != 1 || got[0].m != Message(want) {
		t.Fatalf("the held pair: %+v, want %+v", got, want)
	}
	r2 := NewRelations[string]() // an owed PRUNE holds its pair, with nothing else of it left
	linked(t, r2, e, "q")
	e.room = 0
	r2.prune(e, "q", TypePayload, 7, 0, DirectionIn)
	if !r2.relationRoom(e, "q", TypePayload, 7, 0) || r2.relationRoom(e, "q", TypePayload, 8, 0) {
		t.Fatalf("an owed PRUNE doesn't hold its pair: owed %v", r2.peers["q"].owed)
	}
}

func TestRelationsOwedOrder(t *testing.T) {
	r, e := NewRelations[string](), newUEnv()
	linked(t, r, e, "p")
	e.room = 0
	r.graft(e, "p", TypePayload, 0, 0, DirectionIn)
	r.SendJoin(e, "p", uJoin(TypeColumn))
	e.room = 1000
	r.prune(e, "p", TypePayload, 1, 0, DirectionOut) // room now, but owed ones go first
	if len(e.sent) != 0 || len(r.peers["p"].owed) != 3 {
		t.Fatalf("sent %+v past what is owed", e.sent)
	}
	r.QueueOwedRelations(e, "p")
	got := e.take()
	var kinds []string
	for _, s := range got {
		kinds = append(kinds, fmt.Sprintf("%T/%v", s.m, s.urgent))
	}
	if want := []string{"seacast.Graft/false", "seacast.Join/true", "seacast.Prune/false"}; !slices.Equal(kinds, want) {
		t.Fatalf("owed, in order: %v, want %v", kinds, want)
	}
}

func TestRelationsMaintain(t *testing.T) {
	r, e := NewRelations[string](), newUEnv()
	e.prm.FLo, e.prm.FHi, e.prm.DOut = 2, 3, 1
	e.covers = func(q string, _ FamilyID) bool { return q != "x" } // x's interest doesn't hold the family
	linked(t, r, e, "a", "b", "c", "d", "x")
	r.MaintainRelations(e, TypePayload)
	var got []string
	for _, s := range e.take() {
		g := s.m.(Graft)
		got = append(got, fmt.Sprintf("%s %v", s.to, g.Direction))
	}
	if want := []string{"a 1", "b 1", "a 0"}; !slices.Equal(got, want) { // IN to two, OUT to one
		t.Fatalf("grafts: %v, want %v", got, want)
	}
	r.MaintainRelations(e, TypePayload) // unanswered: counted as nothing, and not grafted again
	got = nil
	for _, s := range e.take() {
		got = append(got, fmt.Sprintf("%s %v", s.to, s.m.(Graft).Direction))
	}
	if want := []string{"c 1", "d 1", "b 0"}; !slices.Equal(got, want) {
		t.Fatalf("the second heartbeat: %v, want %v", got, want)
	}
	for _, p := range []string{"a", "b", "c", "d"} { // four push us; the cap is three
		r.OnGraft(e, p, Graft{ObjectType: TypePayload, Direction: DirectionOut})
	}
	e.take()
	r.MaintainRelations(e, TypePayload)
	e.take()
	in := r.InPushers(TypePayload, 0, 0)
	if !slices.Equal(in, []string{"a", "b", "c"}) {
		t.Fatalf("in-pushers %v: the cap refuses d", in)
	}
	e.prm.FHi = 2
	r.MaintainRelations(e, TypePayload)
	if s := e.take(); len(s) == 0 || s[0].m != Message(Prune{ObjectType: TypePayload, Direction: DirectionIn}) || s[0].to != "c" {
		t.Fatalf("over the cap: %+v, want c pruned IN", s)
	}
}

func TestRelationsClose(t *testing.T) {
	r, e := NewRelations[string](), newUEnv()
	linked(t, r, e, "p")
	r.OnGraft(e, "p", Graft{ObjectType: TypePayload, Direction: DirectionIn})
	e.room = 0
	r.graft(e, "p", TypePayload, 1, 0, DirectionIn)
	r.Close("p")
	if r.Joined("p", TypePayload) || r.Owed("p") || r.Pushes("p", TypePayload, 0, 0) || len(r.OutPushees(TypePayload, 0, 0)) > 0 {
		t.Fatal("state left after the close")
	}
}
