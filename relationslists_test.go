package seacast

import (
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

// holdingScan is holding as it was before the lists were kept: every peer's link of t asked whether
// it holds the pair in the push set of the direction, sorted. It is TestRelationListsMatchScan's
// reference.
func holdingScan(r *Relations[string], t TypeID, fam FamilyID, c Colour, out bool) []string {
	var ps []string
	for p, rp := range r.peers {
		l := rp.types[t]
		if l == nil {
			continue
		}
		set := l.pushIn
		if out {
			set = l.pushOut
		}
		if set.has(fam, c) {
			ps = append(ps, p)
		}
	}
	slices.Sort(ps)
	return ps
}

// reorderEnv is uEnv with a draw that reverses what it is given before it takes the first k, as a
// host's draw may reorder its argument in place.
type reorderEnv struct{ *uEnv }

func (e reorderEnv) Sample(ps []string, k int) []string {
	slices.Reverse(ps)
	return ps[:k]
}

// TestRelationGivesCopies: the lists Node.Relation gives are the caller's, so a measurement that
// changes one leaves the relations' kept lists as they are.
func TestRelationGivesCopies(t *testing.T) {
	r := custSiteRig(t) // family 2 of the column type: out-pushees B and E, in-pusher B
	out, in := r.n.Relation(TypeColumn, 2, 0)
	if !slices.Equal(out, []string{"B", "E"}) || !slices.Equal(in, []string{"B"}) {
		t.Fatalf("Relation gave out %q, in %q, want [B E] and [B]", out, in)
	}
	out[0], in[0] = "Z", "Z"
	if got := r.n.rel.OutPushees(TypeColumn, 2, 0); !slices.Equal(got, []string{"B", "E"}) {
		t.Fatalf("after the caller changed its copy, the out-pushees %q, want [B E]", got)
	}
	if got := r.n.rel.InPushers(TypeColumn, 2, 0); !slices.Equal(got, []string{"B"}) {
		t.Fatalf("after the caller changed its copy, the in-pushers %q, want [B]", got)
	}
}

// givenList is a list InPushers or OutPushees gave, with a copy of what it held then.
type givenList struct{ got, want []string }

// TestRelationListsMatchScan drives Relations through random JOINs, GRAFTs (either direction, some
// of them yeses), PRUNEs, upkeeps (which graft and prune from our side, through a draw that reorders
// its argument), closes, queues that refuse (so that relations are owed) and backoffs that run out,
// with a symmetric type in some trials and the type turning symmetric or back within a trial. After
// each operation, every family's and colour's in-pushers and out-pushees as kept must equal a scan
// of the peers' relations and have no room past their end, and InPushers and OutPushees must give a
// copy of them; every list given out before must still hold what it held; and a list a caller
// appends to must leave the next caller's append alone.
func TestRelationListsMatchScan(t *testing.T) {
	rng := rand.New(rand.NewPCG(649, 5))
	peers := []string{"a", "b", "c", "d", "e", "f"}
	const fams = 4
	var stats struct{ ops, held, cached, copies, given, grafts, prunes, upkeeps, closes, flips int }
	for trial := range 300 {
		u := newUEnv()
		u.duty = []FamilyID{0, 1, 2, 3}
		u.prm = RelationParams{M: 1, FLo: 1 + rng.IntN(2), FHi: 2 + rng.IntN(3), DOut: 1 + rng.IntN(2), DOutFast: 2,
			DOutMax: 1 + rng.IntN(4), Symmetric: trial%3 == 0, PruneBackoff: time.Duration(rng.IntN(3)) * time.Second}
		env := reorderEnv{u}
		r := NewRelations[string]()
		var given []givenList
		for op := range 120 {
			p := peers[rng.IntN(len(peers))]
			fam, c := FamilyID(rng.IntN(fams)), Colour(0)
			d := Direction(rng.IntN(3))
			u.room = 1000
			if rng.IntN(8) == 0 {
				u.room = 0 // the queues refuse: what is sent now is owed
			}
			switch x := rng.IntN(100); {
			case x < 15:
				r.OnJoin(env, p, uJoin(TypePayload))
			case x < 45:
				r.OnGraft(env, p, Graft{ObjectType: TypePayload, Family: fam, Colour: c, Direction: d, Answer: rng.IntN(3) == 0})
				stats.grafts++
			case x < 62:
				r.OnPrune(env, p, Prune{ObjectType: TypePayload, Family: fam, Colour: c, Direction: d})
				stats.prunes++
			case x < 80:
				r.MaintainRelations(env, TypePayload)
				stats.upkeeps++
			case x < 85:
				r.Close(p)
				stats.closes++
			case x < 89:
				u.now = u.now.Add(time.Second) // backoffs run out
			case x < 92:
				// The type turns symmetric or back, so that a symmetric GRAFT meets a relation held one way.
				u.prm.Symmetric = !u.prm.Symmetric
				stats.flips++
			default:
				r.QueueOwedRelations(env, p)
			}
			stats.ops++
			for k, g := range given {
				if !slices.Equal(g.got, g.want) {
					t.Fatalf("trial %d op %d: list %d given out earlier now holds %q, it held %q", trial, op, k, g.got, g.want)
				}
			}
			for f := range FamilyID(fams) {
				for _, out := range []bool{false, true} {
					list, public := r.inPushers, r.InPushers
					if out {
						list, public = r.outPushees, r.OutPushees
					}
					got, want := list(TypePayload, f, c), holdingScan(r, TypePayload, f, c, out)
					if !slices.Equal(got, want) {
						t.Fatalf("trial %d op %d (out %v): family %d: the list %q, the scan %q", trial, op, out, f, got, want)
					}
					if len(got) == 0 {
						continue
					}
					if own := public(TypePayload, f, c); !slices.Equal(own, want) || &own[0] == &got[0] {
						t.Fatalf("trial %d op %d (out %v): family %d: the exported list %q is not a copy of %q of the caller's own",
							trial, op, out, f, own, want)
					}
					stats.copies++
					if cap(got) != len(got) {
						t.Fatalf("trial %d op %d (out %v): family %d: the list %q is handed out with room for %d more past its end",
							trial, op, out, f, got, cap(got)-len(got))
					}
					stats.held++
					again := list(TypePayload, f, c)
					if &again[0] == &got[0] {
						stats.cached++
					}
					a := append(got, "x") // a caller's append, then another's
					b := append(again, "y")
					if a[len(a)-1] != "x" || b[len(b)-1] != "y" {
						t.Fatalf("trial %d op %d: one caller's append changed another's: %q, %q", trial, op, a, b)
					}
					if rng.IntN(4) == 0 && len(given) < 64 {
						given = append(given, givenList{got, slices.Clone(got)})
						stats.given++
					}
				}
			}
		}
	}
	t.Logf("%d operations, %d grafts, %d prunes, %d upkeeps, %d closes, %d turns of the type; %d lists with a peer read, %d of them read again from the kept list, %d given out as copies; %d lists watched for a change",
		stats.ops, stats.grafts, stats.prunes, stats.upkeeps, stats.closes, stats.flips, stats.held, stats.cached, stats.copies, stats.given)
	if stats.held < 10000 || stats.cached < stats.held || stats.copies < stats.held || stats.given < 1000 || stats.upkeeps < 3000 || stats.closes < 1000 ||
		stats.flips < 500 {
		t.Fatalf("the draw reached too few of the cases it names: %+v", stats)
	}
}
