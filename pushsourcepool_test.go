package seacast

import (
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// poolHost is a host mesh whose source pushes to push and offers to offer (its source_pool).
type poolHost struct {
	*meshHost
	push, offer []string
}

func (h *poolHost) Pool(q PushQuery) []string {
	switch {
	case q.Source && q.Offer:
		return h.offer
	case q.Source:
		return h.push
	}
	return h.meshHost.Pool(q)
}

// poolRig is a source at R_NODE r on a host mesh of B and E, every peer subscribed, whose pushes go
// to B, C and D (a wide first hop) and whose offers go to the mesh.
func poolRig(t *testing.T, r int, paced bool) *nodeRig {
	var h *poolHost
	n := newNodeRigWith(t, Config{Duty: DutyForward, RNode: r, Paced: paced},
		func(nr *nodeRig) Host {
			h = &poolHost{meshHost: newMeshHost(nr), push: []string{"B", "C", "D"}, offer: []string{"B", "E"}}
			return h
		},
		func() Queue { return NewQueue(64, nil) }, "B", "C", "D", "E")
	for _, p := range []string{"B", "C", "D", "E"} {
		h.subscribe(p, true)
	}
	h.mesh["B"], h.mesh["E"] = true, true
	for _, p := range []string{"B", "C", "D", "E"} {
		n.drain(p, nil)
	}
	return n
}

// TestSourcePoolOffer: with Paced, the source pushes its one chunk to D, first of its pushes' pool by
// the rank, and once D acknowledges it, offers it to its source_pool, B and E, not to C, which its
// pushes' pool has and its offers' pool hasn't.
func TestSourcePoolOffer(t *testing.T) {
	g := rigGroup(1)
	r := poolRig(t, 1, true)
	r.n.Publish(r.now, PublishInput{Shards: []Chunk{rigChunk(g, 0)}})
	if got := chunksTo(r, "D", g); !slices.Equal(got, []string{"g/0"}) {
		t.Fatalf("D got %q, want the push", got)
	}
	for _, p := range []string{"B", "C", "E"} {
		r.drain(p, nil)
	}
	r.frame("D", Have{Group: g, Bits: bitsOf(0)})
	want := map[string][]string{"B": {"offer:g[0]"}, "C": nil, "E": {"offer:g[0]"}}
	for _, p := range []string{"B", "C", "E"} {
		if got := chunksTo(r, p, g); !slices.Equal(got, want[p]) {
			t.Errorf("after the acknowledgement %s got %q, want %q", p, got, want[p])
		}
	}
}

// TestSourcePoolOwes: the source pushes its chunk to B, C and D; only B's push, B being in the
// source_pool, would owe an offer if the queue refused it.
func TestSourcePoolOwes(t *testing.T) {
	g := rigGroup(1)
	r := poolRig(t, 3, false)
	r.n.Publish(r.now, PublishInput{Shards: []Chunk{rigChunk(g, 0)}})
	for p, want := range map[string]bool{"B": true, "C": false, "D": false} {
		found := false
		for {
			b, ok := r.pop(p)
			if !ok {
				break
			}
			for _, it := range b.Entry.Items {
				if c, ok := it.Msg.(Chunk); ok && c.Group == g {
					found = true
					if owes := it.Marks&MarkOweOffer != 0; owes != want {
						t.Errorf("%s's push owes an offer: %v, want %v", p, owes, want)
					}
				}
			}
			r.done(p, b)
		}
		if !found {
			t.Errorf("%s was not pushed the chunk", p)
		}
	}
}

// TestBeyondOwesNothing: D, beyond the budget, has its queue full with chunk 1 when chunk 0 comes:
// the push refused owes no offer, D being outside the relation, and is not recorded as pushed.
func TestBeyondOwesNothing(t *testing.T) {
	g := rigGroup(1)
	var h *beyondHost
	r := newNodeRigWith(t, Config{Duty: DutyForward, RNode: 1},
		func(nr *nodeRig) Host {
			h = &beyondHost{meshHost: newMeshHost(nr), beyond: []string{"D"}}
			return h
		},
		func() Queue { return NewQueue(1, nil) }, "B", "D", "S")
	h.subscribe("B", true)
	h.mesh["B"] = true
	for _, p := range []string{"B", "D", "S"} {
		r.drain(p, nil)
	}
	r.frame("S", rigChunk(g, 1))
	r.drain("B", nil)
	r.drain("S", nil)
	r.frame("S", rigChunk(g, 0))
	if got := chunksTo(r, "D", g); !slices.Equal(got, []string{"g/1"}) {
		t.Errorf("D got %q, want chunk 1 alone, and no offer of 0", got)
	}
	if e := r.n.pushed.Of("D", g); e == nil || e.Bits.Has(0) || !e.Bits.Has(1) {
		t.Errorf("D's push record %+v, want 1 and not 0", e)
	}
}

// rankDraws is Draws with announcer ranks.
type rankDraws struct {
	Draws[string]
	rank map[string]uint64
}

func (d rankDraws) AnnouncerRank(_ GroupID, _ uint32, p string) uint64 { return d.rank[p] }

// TestAnnouncerRank: B, C and D offered chunk 0, outside its ordered list: the announcers come in
// the draws' rank, larger first, and without a rank in the peers' order, last first.
func TestAnnouncerRank(t *testing.T) {
	g := rigGroup(1)
	r := newNodeRig(t, Config{Duty: DutyForward}, func() Queue { return NewQueue(64, nil) }, "B", "C", "D")
	for _, p := range []string{"B", "C", "D"} {
		r.n.offers.Add(p, g, 0)
	}
	delete(r.n.offers.lists, chunkKey{g, 0})
	if got := (nodeRetryEnv[string]{n: r.n}).Announcers(g, 0); !slices.Equal(got, []string{"D", "C", "B"}) {
		t.Errorf("announcers without a rank %q, want [D C B]", got)
	}
	r.n.draws = rankDraws{Draws: r.n.draws, rank: map[string]uint64{"B": 2, "C": 3, "D": 1}}
	if got := (nodeRetryEnv[string]{n: r.n}).Announcers(g, 0); !slices.Equal(got, []string{"C", "B", "D"}) {
		t.Errorf("announcers by rank %q, want [C B D]", got)
	}
}

// relPoolRig is a source at R_NODE 1 with its own relations, linked to B, C, D and E, every link
// joined, whose relation pushes to B and C only.
func relPoolRig(t *testing.T, links bool) *nodeRig {
	params := RelationParams{M: 1, FLo: 2, FHi: 3, DOut: 2, DOutFast: 2, DOutMax: 3, Symmetric: true}
	cfg := Config{Duty: DutyForward, RNode: 1, Paced: true, RelationParams: params, ForkDigest: [4]byte{1, 2, 3, 4},
		SourcePoolLinks: links}
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(64, nil) }, "B", "C", "D", "E")
	r.n.cfg.Relations = true
	for _, p := range []string{"B", "C", "D", "E"} {
		r.frame(p, Join{ObjectType: TypePayload, ForkDigest: cfg.ForkDigest, Interest: InterestAll, Duty: DutyForward,
			Colours: 1})
		r.drain(p, nil)
	}
	for _, p := range []string{"B", "C"} {
		r.n.rel.link(p, TypePayload).pushOut[relPair{0, 0}] = struct{}{}
	}
	r.n.rel.changed()
	if got := r.n.rel.OutPushees(TypePayload, 0, 0); !slices.Equal(got, []string{"B", "C"}) {
		t.Fatalf("out-pushees %q, want [B C]", got)
	}
	return r
}

// TestSourcePoolRelation: with its own relations, the source pushes its one chunk to one of its
// out-pushees, B or C, and once that peer acknowledges it, offers it to the other out-pushee and to
// no other link (seacast.md §4.7's source_pool: the relation for the chunk's colour). With
// SourcePoolLinks it offers it to every link not pushed it, D and E too.
func TestSourcePoolRelation(t *testing.T) {
	for _, links := range []bool{false, true} {
		g := rigGroup(1)
		r := relPoolRig(t, links)
		r.n.Publish(r.now, PublishInput{Shards: []Chunk{rigChunk(g, 0)}})
		var pushed string
		for _, p := range []string{"B", "C", "D", "E"} {
			if got := chunksTo(r, p, g); slices.Equal(got, []string{"g/0"}) {
				if pushed != "" {
					t.Fatalf("links %v: pushed to %s and %s, want one push", links, pushed, p)
				}
				pushed = p
			} else if len(got) != 0 {
				t.Fatalf("links %v: %s got %q at the publish", links, p, got)
			}
		}
		if pushed != "B" && pushed != "C" {
			t.Fatalf("links %v: pushed to %q, want an out-pushee", links, pushed)
		}
		r.frame(pushed, Have{Group: g, Bits: bitsOf(0)})
		other := map[string]string{"B": "C", "C": "B"}[pushed]
		want := map[string][]string{other: {"offer:g[0]"}}
		if links {
			want["D"], want["E"] = []string{"offer:g[0]"}, []string{"offer:g[0]"}
		}
		for _, p := range []string{other, "D", "E"} {
			if got := chunksTo(r, p, g); !slices.Equal(got, want[p]) {
				t.Errorf("links %v: after the acknowledgement %s got %q, want %q", links, p, got, want[p])
			}
		}
	}
}

// stripeOffer is one offer the rig drains, as describe writes it: offer:g[i j …].
var stripeOffer = regexp.MustCompile(`offer:g\[([0-9 ]*)\]`)

// drainStripe drains p's queue: the chunks of g pushed to it and the indices it was offered.
func drainStripe(t *testing.T, r *nodeRig, p string, g GroupID) (pushes, offers []uint32) {
	t.Helper()
	for _, w := range r.drain(p, map[GroupID]string{g: "g"}) {
		for _, m := range stripeOffer.FindAllStringSubmatch(w, -1) {
			for _, f := range strings.Fields(m[1]) {
				i, err := strconv.ParseUint(f, 10, 32)
				if err != nil {
					t.Fatalf("%s: offer %q", p, m[0])
				}
				offers = append(offers, uint32(i))
			}
		}
		for _, f := range strings.Fields(stripeOffer.ReplaceAllString(w, "")) {
			if s, ok := strings.CutPrefix(f, "g/"); ok {
				i, err := strconv.ParseUint(s, 10, 32)
				if err != nil {
					t.Fatalf("%s: chunk %q", p, f)
				}
				pushes = append(pushes, uint32(i))
			}
		}
	}
	return pushes, offers
}

// TestSourceStripe: with Stripe, relPoolRig's source (out-pushees B and C, links B to E) pushes its
// 4 chunks over every link, one to each of B, C, D and E, and counts each send as the stripe's
// (nrSourceStripe, seacast.md §4.7's candidates_for_source, card 13). Without it the 4 go to B and C
// only, counted as the plan's. Either way, once each pushee acknowledges its chunk, the chunk is
// offered to the relation's peers not pushed it and never to D or E: the offers stay with the
// source_pool.
func TestSourceStripe(t *testing.T) {
	links := []string{"B", "C", "D", "E"}
	for _, stripe := range []bool{false, true} {
		g := rigGroup(1)
		r := relPoolRig(t, false)
		r.n.cfg.Stripe = stripe
		rules := map[nodeRule]int{}
		r.n.hooks.rule = func(nr nodeRule) { rules[nr]++ }
		var shards []Chunk
		for i := range uint32(4) {
			shards = append(shards, rigChunk(g, i))
		}
		r.n.Publish(r.now, PublishInput{Shards: shards})
		to := map[uint32]string{}
		for _, p := range links {
			pushes, offers := drainStripe(t, r, p, g)
			if len(offers) != 0 {
				t.Fatalf("stripe %v: %s offered %v at the publish", stripe, p, offers)
			}
			for _, i := range pushes {
				if q, ok := to[i]; ok {
					t.Fatalf("stripe %v: chunk %d pushed to %s and %s, want one push", stripe, i, q, p)
				}
				to[i] = p
			}
		}
		if len(to) != 4 {
			t.Fatalf("stripe %v: pushes %v, want each of the 4 chunks once", stripe, to)
		}
		peers := map[string]bool{}
		for _, p := range to {
			peers[p] = true
		}
		want := []string{"B", "C"}
		if stripe {
			want = links
		}
		if got := slices.Sorted(maps.Keys(peers)); !slices.Equal(got, want) {
			t.Errorf("stripe %v: pushed to %v (%v), want %v", stripe, got, to, want)
		}
		plan, striped := rules[nrSourcePlan], rules[nrSourceStripe]
		if stripe && (striped != 4 || plan != 0) || !stripe && (plan != 4 || striped != 0) {
			t.Errorf("stripe %v: sends counted by the plan %d, by the stripe %d; want 4 by the %s", stripe, plan,
				striped, map[bool]string{false: "plan", true: "stripe"}[stripe])
		}
		for i, p := range to {
			r.frame(p, Have{Group: g, Bits: bitsOf(i)})
		}
		for _, p := range links {
			_, offers := drainStripe(t, r, p, g)
			var want []uint32
			if p == "B" || p == "C" {
				for i, q := range to {
					if q != p {
						want = append(want, i)
					}
				}
			}
			slices.Sort(want)
			slices.Sort(offers)
			if !slices.Equal(offers, want) {
				t.Errorf("stripe %v: after the acknowledgements %s was offered %v, want %v (pushes %v)", stripe, p,
					offers, want, to)
			}
		}
	}
}

// TestNodeRefusesColours: with its own relations, a node at M = 2 is refused, since its relation
// pools read colour 0 only; at M = 1, and at M = 2 without relations, it is made.
func TestNodeRefusesColours(t *testing.T) {
	refused := func(cfg Config) (r any) {
		defer func() { r = recover() }()
		NewNode[string](cfg, nil, nil, nil)
		return nil
	}
	if r := refused(Config{Relations: true, RelationParams: RelationParams{M: 2}}); r == nil {
		t.Error("M = 2 with relations was made")
	}
	for _, cfg := range []Config{
		{Relations: true, RelationParams: RelationParams{M: 1, FLo: 2, FHi: 3, DOut: 2, DOutFast: 2, DOutMax: 3}},
		{RelationParams: RelationParams{M: 2}},
	} {
		newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "B")
	}
}

// TestNodeLoneType: a node without relations and without a host mesh takes every link as joined on
// its LoneType and on no other type, keeps its relations' types as that one, and its heartbeat's
// gossip counts every link as eligible (a receiving node: one that forwards pushes to each instead).
// With Relations, or on a host mesh, a LoneType other than the payload is refused.
func TestNodeLoneType(t *testing.T) {
	const aggregates TypeID = 3
	refused := func(cfg Config, host Host) (r any) {
		defer func() { r = recover() }()
		NewNode[string](cfg, host, nil, nil)
		return nil
	}
	params := RelationParams{M: 1, FLo: 2, FHi: 3, DOut: 2, DOutFast: 2, DOutMax: 3}
	if r := refused(Config{LoneType: aggregates, Relations: true, RelationParams: params}, nil); r == nil {
		t.Error("a LoneType with relations was made")
	}
	if r := refused(Config{LoneType: aggregates}, &meshHost{}); r == nil {
		t.Error("a LoneType on a host mesh was made")
	}
	if r := refused(Config{Relations: true, RelationParams: params}, nil); r != nil {
		t.Errorf("the payload with relations was refused: %v", r)
	}
	for _, lone := range []TypeID{TypePayload, aggregates} {
		r := newNodeRig(t, Config{LoneType: lone}, func() Queue { return NewQueue(8, nil) }, "B", "C")
		n := r.n
		for _, typ := range []TypeID{TypePayload, aggregates, TypeColumn} {
			if got := n.joined("B", typ); got != (typ == lone) {
				t.Errorf("LoneType %d: B joined on type %d: %v, want %v", lone, typ, got, typ == lone)
			}
		}
		if got := n.relTypes(); !slices.Equal(got, []TypeID{lone}) {
			t.Errorf("LoneType %d: the relations' types %v, want [%d]", lone, got, lone)
		}
		if got := (nodeGossipEnv[string]{n}).Eligible(); !slices.Equal(got, []string{"B", "C"}) {
			t.Errorf("LoneType %d: the gossip's links %v, want [B C]", lone, got)
		}
	}
}

// TestNodeLoneTypeAsks: a node that runs one type alone (LoneType, its types that one) asks B for
// the chunks B offers of a group of that type, the aggregates as the payload, and ignores an offer of
// a group of another type, the link not joined on it (onframe.go's offer_candidates). Package wire
// has no chunk id for type 3, so the host names a chunk by its group and index, as an attached type
// does in the Waggle binding.
func TestNodeLoneTypeAsks(t *testing.T) {
	const aggregates TypeID = 3
	for _, lone := range []TypeID{TypePayload, aggregates} {
		cfg := Config{LoneType: lone, AskOnOffer: true, Retry: true, Window: 200 * time.Millisecond,
			Promise: 400 * time.Millisecond, Heartbeat: time.Second}
		r := newNodeRigWith(t, cfg, func(r *nodeRig) Host { return loneHost{r} },
			func() Queue { return NewQueue(8, nil) }, "B", "C")
		other := aggregates
		if lone != TypePayload {
			other = TypePayload
			r.types = []TypeID{lone}
			r.n.types = []TypeID{lone} // the rig's registry runs the payload too; the node runs lone alone
		} else {
			r.types = []TypeID{aggregates} // found by the registry, not run by the node
		}
		g, h := NewGroupID(lone, [32]byte{3}, 0), NewGroupID(other, [32]byte{4}, 0)
		names := map[GroupID]string{g: "g", h: "h"}
		r.frame("B", Have{Group: g, Bits: bitsOf(0, 1), Offer: true})
		if got := strings.Join(r.drain("B", names), " | "); got != "ask:g/0 ask:g/1" {
			t.Errorf("LoneType %d: B offered g[0 1]; written to B %q, want the two asks", lone, got)
		}
		r.frame("B", Have{Group: h, Bits: bitsOf(0, 1), Offer: true})
		if got := r.drain("B", names); len(got) != 0 {
			t.Errorf("LoneType %d: B offered h of type %d; written to B %q, want nothing", lone, other, got)
		}
	}
}

// TestNodeLoneTypeGossips: a source without relations and without a duty publishes a group of its
// lone type, the payload or the aggregates, before any link. A peer that links before the heartbeat
// is offered the group by the heartbeat's gossip, the aggregates as the payload.
func TestNodeLoneTypeGossips(t *testing.T) {
	const aggregates TypeID = 3
	for _, c := range []struct {
		lone, typ TypeID
		want      string
	}{
		{TypePayload, TypePayload, "offer:g[0 1 2 3 4 5 6 7]"},
		{aggregates, aggregates, "offer:g[0 1 2 3 4 5 6 7]"},
	} {
		cfg := Config{LoneType: c.lone, Duty: DutyNone, Gossip: true, DLazy: 1, GossipFactor: 0.25, GossipWindows: 3,
			Heartbeat: time.Second}
		r := newNodeRigWith(t, cfg, func(r *nodeRig) Host { return loneHost{r} }, nil)
		if c.typ != TypePayload {
			r.types = []TypeID{c.typ}
			r.n.types = []TypeID{c.typ}
		}
		g := NewGroupID(c.typ, [32]byte{3}, 0)
		names := map[GroupID]string{g: "g"}
		var shards []Chunk
		for i := range uint32(r.count) { // lint:ignore uintcast -- the rig's count of indices.
			shards = append(shards, rigChunk(g, i))
		}
		r.n.Publish(r.now, PublishInput{Shards: shards})
		r.refs["B"] = r.n.AttachQueue(r.now, r.n.LinkUp(r.now, "B", ConnUnknown, nil).End(), NewQueue(64, nil))
		before := strings.Join(r.drain("B", names), " | ")
		r.advance(time.Second)
		if got := strings.Join(r.drain("B", names), " | "); before != "" || got != c.want {
			t.Errorf("LoneType %d, a group of type %d: written to B %q on linking and %q at the heartbeat, want %q then %q",
				c.lone, c.typ, before, got, "", c.want)
		}
	}
}

// loneHost is the rig's host, naming a chunk by its group and index.
type loneHost struct{ *nodeRig }

func (loneHost) ChunkID(c Chunk) string { return string(c.Group) + "/" + strconv.Itoa(int(c.Index)) }
