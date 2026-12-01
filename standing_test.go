package seacast

import (
	"slices"
	"testing"
	"time"
)

// Standing requests (standing.go), on the probe rig: the node holds indices 0 to 3 of the group,
// which has 8, and its peers are a and c.

// answersOf is the chunks among items that are index i of g and are answers (marked solicited).
func answersOf(items []EntryItem, g GroupID, i uint32) int {
	n := 0
	for _, it := range items {
		if c, ok := it.Msg.(Chunk); ok && c.Group == g && c.Index == i && it.Marks&MarkSolicited != 0 {
			n++
		}
	}
	return n
}

// stands says whether p's standing request of index i of g is kept.
func (pr *probeRig) stands(p string, g GroupID, i uint32) bool {
	return slices.Contains(pr.n.standing[g][i], p)
}

// standingWant is a WANT of index i of g marked standing.
func standingWant(g GroupID, i uint32) Want { return Want{Group: g, Bits: holdBits(i), Standing: true} }

// TestStandingFill: c's WANT of 5 marked standing is kept, once, and answered when 5 arrives. c's
// plain WANT of 6 is not kept: 6's arrival writes c nothing.
func TestStandingFill(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	pr.frame("c", standingWant(pr.g, 5))
	if got := chunksOf(pr.writes("c"), pr.g, 5); got != 0 || pr.rules[nrStandingKept] != 1 {
		t.Fatalf("c's standing WANT of 5: written %d, kept %d; want 0 and 1", got, pr.rules[nrStandingKept])
	}
	pr.frame("c", standingWant(pr.g, 5))
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(6)})
	if pr.rules[nrStandingKept] != 1 {
		t.Fatalf("after the same WANT again and a plain WANT of 6: kept %d, want 1", pr.rules[nrStandingKept])
	}
	pr.writes("c")
	pr.frame("a", rigChunk(pr.g, 5))
	items := pr.writes("c")
	if got, ans := chunksOf(items, pr.g, 5), answersOf(items, pr.g, 5); got != 1 || ans != 1 ||
		pr.rules[nrStandingServed] != 1 || pr.stands("c", pr.g, 5) {
		t.Errorf("5 filled: written %d, as answers %d, served %d, still kept %v; want 1, 1, 1, no", got, ans,
			pr.rules[nrStandingServed], pr.stands("c", pr.g, 5))
	}
	pr.frame("a", rigChunk(pr.g, 6))
	if got := chunksOf(pr.writes("c"), pr.g, 6); got != 0 {
		t.Errorf("6 filled after c's plain WANT: written %d, want 0", got)
	}
}

// TestStandingDecoded: c's WANT of 5 marked standing, kept while the node decodes, is answered when
// the decode rebuilds 5.
func TestStandingDecoded(t *testing.T) {
	pr := decoding(t, Config{})
	pr.frame("c", standingWant(pr.g, 5))
	pr.writes("c")
	pr.finish(0, nil)
	if got := answersOf(pr.writes("c"), pr.g, 5); got != 1 {
		t.Errorf("5 rebuilt: written to c as answers %d, want 1", got)
	}
}

// TestStandingPublished: c's WANT of 5 marked standing, kept while the node decodes, is answered when
// the node publishes the group.
func TestStandingPublished(t *testing.T) {
	pr := decoding(t, Config{})
	pr.frame("c", standingWant(pr.g, 5))
	pr.writes("c")
	var shards []Chunk
	for i := range uint32(8) {
		shards = append(shards, rigChunk(pr.g, i))
	}
	pr.n.Publish(pr.now, PublishInput{Shards: shards})
	pr.written()
	if got := answersOf(pr.writes("c"), pr.g, 5); got != 1 {
		t.Errorf("the group published: 5 written to c as answers %d, want 1", got)
	}
}

// TestStandingDeclared: on a host mesh whose links join by link, C and D subscribe with interest ALL,
// E with interest DECLARED, and B not at all, so B counts as (DECLARED, NONE). The plain WANTs of 1 of
// B and E stand, and D's doesn't; D's WANT of 2 marked standing does.
func TestStandingDeclared(t *testing.T) {
	g := rigGroup(1)
	var h *meshHost
	r := newNodeRigWith(t, Config{Duty: DutyForward, JoinedByLink: true},
		func(nr *nodeRig) Host { h = newMeshHost(nr); return linkJoinsHost{h, true} },
		func() Queue { return NewQueue(64, nil) }, "B", "C", "D", "E")
	h.subscribe("C", true)
	h.subscribe("D", true)
	r.n.Subscribed(r.now, Link{end: r.n.ends["E"]}, Subscription{Topic: h.topic, On: true,
		Join: Join{ObjectType: TypePayload, Interest: InterestDeclared, Duty: DutyForward}})
	r.frame("C", rigChunk(g, 0))
	for _, p := range []string{"B", "D", "E"} {
		r.drain(p, nil)
		r.frame(p, Want{Group: g, Bits: bitsOf(1)})
	}
	r.frame("D", Want{Group: g, Bits: bitsOf(2), Standing: true})
	r.frame("C", rigChunk(g, 1))
	r.frame("C", rigChunk(g, 2))
	for p, want := range map[string][]string{"B": {"g/1:answer"}, "D": {"g/2:answer"}, "E": {"g/1:answer"}} {
		if got := chunksTo(r, p, g); !slices.Equal(got, want) {
			t.Errorf("%s got %q, want %q", p, got, want)
		}
	}
}

// TestStandingHeld: c's holding names 5 once its standing WANT is kept: 5's arrival writes c nothing,
// and the request goes.
func TestStandingHeld(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	pr.frame("c", standingWant(pr.g, 5))
	pr.frame("c", Have{Group: pr.g, Bits: holdBits(5)})
	pr.writes("c")
	pr.frame("a", rigChunk(pr.g, 5))
	if got := chunksOf(pr.writes("c"), pr.g, 5); got != 0 || pr.stands("c", pr.g, 5) {
		t.Errorf("5 filled, c holding it: written %d, still kept %v; want 0, no", got, pr.stands("c", pr.g, 5))
	}
}

// TestStandingLimit: with SERVE_LIMIT 1, c's standing request of 5 is not answered once c had an
// answer of the group, and goes.
func TestStandingLimit(t *testing.T) {
	pr := newProbeRig(t, Config{ServeLimit: 1}, 2*time.Second)
	pr.frame("c", standingWant(pr.g, 5))
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(2)})
	if got := chunksOf(pr.writes("c"), pr.g, 2); got != 1 {
		t.Fatalf("c's WANT of 2: written %d, want 1", got)
	}
	pr.frame("a", rigChunk(pr.g, 5))
	if got := chunksOf(pr.writes("c"), pr.g, 5); got != 0 || pr.stands("c", pr.g, 5) {
		t.Errorf("5 filled, c at its limit: written %d, still kept %v; want 0, no", got, pr.stands("c", pr.g, 5))
	}
}

// refuseServe is a ServePolicy that refuses every answer to end.
type refuseServe struct{ end End }

func (r refuseServe) AllowServe(end End, _ Topic) bool { return end != r.end }

// TestStandingPolicy: the host's ServePolicy refuses every answer to c: 5's arrival writes c nothing.
func TestStandingPolicy(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	pr.n.servePolicy = refuseServe{pr.n.ends["c"]}
	pr.frame("c", standingWant(pr.g, 5))
	pr.writes("c")
	pr.frame("a", rigChunk(pr.g, 5))
	if got := chunksOf(pr.writes("c"), pr.g, 5); got != 0 {
		t.Errorf("5 filled, the policy refusing c: written %d, want 0", got)
	}
}

// TestStandingClose: c's link closes once its standing WANT of 5 is kept, and c links again: 5's
// arrival writes c nothing.
func TestStandingClose(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	pr.frame("c", standingWant(pr.g, 5))
	pr.n.LinkDown(pr.now, Link{end: pr.n.ends["c"]})
	pr.refs["c"] = pr.n.AttachQueue(pr.now, pr.n.LinkUp(pr.now, "c", ConnUnknown, nil).End(), NewQueue(64, nil))
	pr.writes("c")
	pr.frame("a", rigChunk(pr.g, 5))
	if got := chunksOf(pr.writes("c"), pr.g, 5); got != 0 {
		t.Errorf("5 filled after c's link closed and came back: written %d, want 0", got)
	}
}

// TestStandingExpiry: the group expires: its standing requests go.
func TestStandingExpiry(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	pr.frame("c", standingWant(pr.g, 5))
	pr.n.Expire(pr.now, pr.g)
	if len(pr.n.standing) != 0 {
		t.Errorf("after the expiry: standing %v, want none", pr.n.standing)
	}
}

// TestStandingDetached: c's queue is detached, its link up: 5's arrival writes c nothing, and the
// request stays. A queue attached, c gets 5 once, as an answer.
func TestStandingDetached(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	end := pr.n.ends["c"]
	pr.frame("c", standingWant(pr.g, 5))
	pr.writes("c")
	pr.n.DetachQueue(pr.now, pr.refs["c"])
	pr.frame("a", rigChunk(pr.g, 5))
	if !pr.stands("c", pr.g, 5) || pr.rules[nrStandingServed] != 0 {
		t.Fatalf("5 filled, c's queue detached: kept %v, served %d; want kept, 0", pr.stands("c", pr.g, 5),
			pr.rules[nrStandingServed])
	}
	pr.refs["c"] = pr.n.AttachQueue(pr.now, end, NewQueue(64, nil))
	if got := answersOf(pr.writes("c"), pr.g, 5); got != 1 || pr.stands("c", pr.g, 5) {
		t.Errorf("c's queue attached: 5 written as answers %d, still kept %v; want 1, no", got, pr.stands("c", pr.g, 5))
	}
}

// TestStandingProbe: while the node decodes, c's probe of 5 is kept in place of c's standing request
// of 5, and a later standing WANT of 5 is not kept: 5's arrival answers the probe alone.
func TestStandingProbe(t *testing.T) {
	pr := decoding(t, Config{})
	pr.frame("c", standingWant(pr.g, 5))
	if !pr.stands("c", pr.g, 5) {
		t.Fatal("c's standing WANT of 5 not kept")
	}
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(5), Probe: true})
	if pr.n.keptProbes[pr.g]["c"] != 5 || pr.stands("c", pr.g, 5) {
		t.Fatalf("c's probe of 5: probe kept %v, standing kept %v; want c's 5, no", pr.n.keptProbes,
			pr.stands("c", pr.g, 5))
	}
	pr.frame("c", standingWant(pr.g, 5))
	if pr.stands("c", pr.g, 5) {
		t.Fatal("c's standing WANT of 5 kept beside its probe of 5")
	}
	pr.writes("c")
	pr.frame("a", rigChunk(pr.g, 5))
	if got := chunksOf(pr.writes("c"), pr.g, 5); got != 1 || pr.rules[nrStandingServed] != 0 || pr.rules[nrProbeServed] != 1 {
		t.Errorf("5 filled: written %d, standing served %d, probe served %d; want 1, 0, 1", got,
			pr.rules[nrStandingServed], pr.rules[nrProbeServed])
	}
}

// TestStandingWantGroups: with WantGroupsPerPeer 1, c's WANTs may name one group not open at a time:
// G3 is refused while G2 holds c's place, and taken once G2 opens; c's request of G2's 1 outlives
// the opening. a has a place of its own, and a WANT of the open group takes none. c's link closing
// frees its place.
func TestStandingWantGroups(t *testing.T) {
	pr := newProbeRig(t, Config{WantGroupsPerPeer: 1}, 2*time.Second)
	g2, g3, g4 := rigGroup(2), rigGroup(3), rigGroup(4)
	pr.frame("c", standingWant(g2, 1))
	pr.frame("c", standingWant(g3, 1))
	pr.frame("a", standingWant(g3, 1))
	pr.frame("c", standingWant(pr.g, 5))
	if !pr.stands("c", g2, 1) || pr.stands("c", g3, 1) || pr.rules[nrWantGroupRefused] != 1 ||
		!pr.stands("a", g3, 1) || !pr.stands("c", pr.g, 5) {
		t.Fatalf("step 1: c's G2 %v, c's G3 %v, refused %d, a's G3 %v, c's open group %v; want yes, no, 1, yes, yes",
			pr.stands("c", g2, 1), pr.stands("c", g3, 1), pr.rules[nrWantGroupRefused], pr.stands("a", g3, 1),
			pr.stands("c", pr.g, 5))
	}
	pr.frame("a", rigChunk(g2, 0))
	pr.frame("c", standingWant(g3, 1))
	if !pr.stands("c", g3, 1) {
		t.Fatal("step 2: c's WANT of G3's 1 not kept once G2 opened")
	}
	pr.writes("c")
	pr.frame("a", rigChunk(g2, 1))
	if got := answersOf(pr.writes("c"), g2, 1); got != 1 {
		t.Errorf("step 2: G2's 1 filled: written to c as answers %d, want 1", got)
	}
	pr.n.LinkDown(pr.now, Link{end: pr.n.ends["c"]})
	pr.refs["c"] = pr.n.AttachQueue(pr.now, pr.n.LinkUp(pr.now, "c", ConnUnknown, nil).End(), NewQueue(64, nil))
	pr.frame("c", standingWant(g4, 1))
	if !pr.stands("c", g4, 1) {
		t.Error("step 3: c's WANT of G4's 1 not kept after its link closed and came back")
	}
}

// TestStandingBeyond: with the rig's count at 16, c's standing WANTs of G2's 5 and 10 are kept. The
// count becomes 8 and G2 opens: the request of 10 goes, and the one of 5 stays.
func TestStandingBeyond(t *testing.T) {
	pr := newProbeRig(t, Config{}, 2*time.Second)
	g2 := rigGroup(2)
	pr.count = 16
	pr.frame("c", standingWant(g2, 5))
	pr.frame("c", standingWant(g2, 10))
	if !pr.stands("c", g2, 5) || !pr.stands("c", g2, 10) {
		t.Fatalf("count 16: kept 5 %v, 10 %v; want both", pr.stands("c", g2, 5), pr.stands("c", g2, 10))
	}
	pr.count = 8
	pr.frame("a", rigChunk(g2, 0))
	if !pr.stands("c", g2, 5) || pr.stands("c", g2, 10) {
		t.Errorf("G2 opened at count 8: kept 5 %v, 10 %v; want 5 only", pr.stands("c", g2, 5), pr.stands("c", g2, 10))
	}
}

// TestStandingByID: on a host mesh whose links join by link, B, with no subscription, asks by id
// for g's 1, which neither the node's message cache nor its store holds: the request stands, and
// 1's arrival answers it.
func TestStandingByID(t *testing.T) {
	g := rigGroup(1)
	var h *meshHost
	r := newNodeRigWith(t, Config{Duty: DutyForward, JoinedByLink: true},
		func(nr *nodeRig) Host { h = newMeshHost(nr); return linkJoinsHost{h, true} },
		func() Queue { return NewQueue(64, nil) }, "B", "C")
	h.subscribe("C", true)
	r.n.cache = cacheFunc(func(End, string) (Chunk, int, bool) { return Chunk{}, 0, false })
	r.frame("C", rigChunk(g, 0))
	r.drain("B", nil)
	fr := r.n.Begin(r.now, r.n.ends["B"])
	fr.Asks([]WireAsk{{WireID: "an id", Cell: Projection{Group: g, Index: 1}}})
	fr.End(HostParts{})
	r.written()
	if !slices.Contains(r.n.standing[g][1], "B") {
		t.Fatalf("B's ask by id of 1: standing %v, want B's kept", r.n.standing[g])
	}
	r.frame("C", rigChunk(g, 1))
	if got := chunksTo(r, "B", g); !slices.Equal(got, []string{"g/1:answer"}) {
		t.Errorf("1 filled: B got %q, want [g/1:answer]", got)
	}
}

// TestStandingDetachedProbe: c's standing request of 5 waits while c's queue is detached and 5
// arrives. c's probe of 5 then, its queue still detached, is kept in the request's place. A queue
// attached, c gets 5 once, as the probe's answer.
func TestStandingDetachedProbe(t *testing.T) {
	pr := decoding(t, Config{})
	end := pr.n.ends["c"]
	pr.frame("c", standingWant(pr.g, 5))
	pr.writes("c")
	pr.n.DetachQueue(pr.now, pr.refs["c"])
	pr.frame("a", rigChunk(pr.g, 5))
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(5), Probe: true})
	if pr.n.keptProbes[pr.g]["c"] != 5 || pr.stands("c", pr.g, 5) {
		t.Fatalf("c's probe of 5, its queue detached: probe kept %v, standing kept %v; want c's 5, no",
			pr.n.keptProbes, pr.stands("c", pr.g, 5))
	}
	pr.refs["c"] = pr.n.AttachQueue(pr.now, end, NewQueue(64, nil))
	if got := chunksOf(pr.writes("c"), pr.g, 5); got != 1 || pr.rules[nrStandingServed] != 0 || pr.rules[nrProbeServed] != 1 {
		t.Errorf("c's queue attached: 5 written %d, standing served %d, probe served %d; want 1, 0, 1", got,
			pr.rules[nrStandingServed], pr.rules[nrProbeServed])
	}
}

// TestStandingDropped: c's standing request of 5 waits while c's queue is detached and 5 arrives;
// the decode then fails, and the group is dropped. A queue attached, c gets no chunk 5, and the
// request goes.
func TestStandingDropped(t *testing.T) {
	pr := decoding(t, Config{})
	end := pr.n.ends["c"]
	pr.frame("c", standingWant(pr.g, 5))
	pr.writes("c")
	pr.n.DetachQueue(pr.now, pr.refs["c"])
	pr.frame("a", rigChunk(pr.g, 5))
	pr.failDecode = true
	pr.finish(0, nil)
	if !pr.n.invalid(pr.g) || pr.n.isExpired(pr.g) {
		t.Fatalf("after the failed decode: invalid %v, expired %v; want invalid, not expired", pr.n.invalid(pr.g),
			pr.n.isExpired(pr.g))
	}
	pr.refs["c"] = pr.n.AttachQueue(pr.now, end, NewQueue(64, nil))
	if got := chunksOf(pr.writes("c"), pr.g, 5); got != 0 || pr.stands("c", pr.g, 5) {
		t.Errorf("c's queue attached: 5 written %d, still kept %v; want 0, no", got, pr.stands("c", pr.g, 5))
	}
}

// TestStandingNotedUnderEveryGroup: on a row of cells, c's standing request of row 0's 7 is
// answered with column 7's cell 0, which fills it, and the node records the push to c under both
// groups.
func TestStandingNotedUnderEveryGroup(t *testing.T) {
	pr := newCellProbeRig(t)
	col7 := NewGroupID(TypeColumn, [32]byte{3}, 7)
	pr.frame("c", standingWant(pr.g, 7))
	pr.writes("c")
	pr.frame("a", rigCell(col7, 0))
	items := pr.writes("c")
	if got := answersOf(items, col7, 0) + answersOf(items, pr.g, 7); got != 1 {
		t.Fatalf("column 7's cell 0 filled: written to c as answers %d, want 1", got)
	}
	row, col := pr.n.pushed.Of("c", pr.g), pr.n.pushed.Of("c", col7)
	if row == nil || !row.Bits.Has(7) || col == nil || !col.Bits.Has(0) {
		t.Errorf("pushed to c: row 0 %v, column 7 %v; want 7 and 0", row, col)
	}
}

// standingBeyond is the probe rig with c's standing requests of G2's 5 and 10 kept at a count of 16,
// and the count then final.
func standingBeyond(t *testing.T, final int) (*probeRig, GroupID) {
	t.Helper()
	pr := newProbeRig(t, Config{}, 2*time.Second)
	g2 := rigGroup(2)
	pr.count = 16
	pr.frame("c", standingWant(g2, 5))
	pr.frame("c", standingWant(g2, 10))
	pr.writes("c")
	if !pr.stands("c", g2, 5) || !pr.stands("c", g2, 10) {
		t.Fatalf("count 16: kept 5 %v, 10 %v; want both", pr.stands("c", g2, 5), pr.stands("c", g2, 10))
	}
	pr.count = final
	return pr, g2
}

// TestStandingBeyondPublished: the type's count still 16, the node publishes G2's 8 chunks: c's
// request of 5 is answered, and the one of 10 goes, past the count the publication gives.
func TestStandingBeyondPublished(t *testing.T) {
	pr, g2 := standingBeyond(t, 16)
	var shards []Chunk
	for i := range uint32(8) {
		shards = append(shards, rigChunk(g2, i))
	}
	pr.n.Publish(pr.now, PublishInput{Shards: shards})
	pr.written()
	if got := answersOf(pr.writes("c"), g2, 5); got != 1 || pr.stands("c", g2, 10) {
		t.Errorf("G2 published: 5 written as answers %d, 10 still kept %v; want 1, no", got, pr.stands("c", g2, 10))
	}
}

// TestStandingBeyondKnown: the type's count 8, G2 made known: c's request of 10 goes, and the one of
// 5 stays.
func TestStandingBeyondKnown(t *testing.T) {
	pr, g2 := standingBeyond(t, 8)
	pr.n.Known(pr.now, g2)
	if !pr.stands("c", g2, 5) || pr.stands("c", g2, 10) {
		t.Errorf("G2 known: kept 5 %v, 10 %v; want 5 only", pr.stands("c", g2, 5), pr.stands("c", g2, 10))
	}
}

// TestAnswerNotNotedAcross: on a row of cells, c's plain WANT of row 0's 1, which the node holds, is
// answered, and the answer is not noted as pushed through column 1 (seacast.md: an answer from
// on_want is not noted).
func TestAnswerNotNotedAcross(t *testing.T) {
	pr := newCellProbeRig(t)
	col1 := NewGroupID(TypeColumn, [32]byte{3}, 1)
	pr.frame("c", Want{Group: pr.g, Bits: holdBits(1)})
	items := pr.writes("c")
	if got := chunksOf(items, pr.g, 1) + chunksOf(items, col1, 0); got != 1 {
		t.Fatalf("c's WANT of row 0's 1: written %d, want 1", got)
	}
	if e := pr.n.pushed.Of("c", col1); e != nil && e.Bits.Has(0) {
		t.Errorf("the answer noted as pushed through column 1: %v", e)
	}
}
