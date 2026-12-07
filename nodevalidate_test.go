package seacast

import (
	"slices"
	"testing"
	"time"
)

// Level 1 on the host's Validator (chunkvalidate.go). Each scene runs twice where it can: with level
// 1 at once, as the node runs it without a Validator, and with a Validator whose verdicts the test
// hands back. Once every verdict is in, the two must have done the same.

// valHost is the rig's host with a Validator: it keeps each job for the test to run and hand back.
type valHost struct {
	*nodeRig
	jobs []valJob
}

// valJob is one job the node handed the Validator, with its token.
type valJob struct {
	tok Token
	job ValidateJob
}

func (h *valHost) Validate(tok Token, job ValidateJob) { h.jobs = append(h.jobs, valJob{tok, job}) }

// newValRig is a node rig whose host has a Validator.
func newValRig(t *testing.T, cfg Config, peers ...string) (*nodeRig, *valHost) {
	var h *valHost
	r := newNodeRigWith(t, cfg, func(r *nodeRig) Host {
		h = &valHost{nodeRig: r}
		return h
	}, func() Queue { return NewQueue(8, nil) }, peers...)
	return r, h
}

// verdict runs job k's work and hands its verdict back, then the writer's reports.
func (h *valHost) verdict(k int) {
	j := h.jobs[k]
	h.n.Verified(h.now, j.tok, j.job.Work())
	h.written()
}

// countRule counts each time r's node applies rule.
func countRule(r *nodeRig, rule nodeRule) *int {
	var c int
	r.n.hooks.rule = func(x nodeRule) {
		if x == rule {
			c++
		}
	}
	return &c
}

// faults is the ends of r's fault events, in order.
func faults(r *nodeRig) []End {
	var out []End
	for _, e := range r.events {
		if e.Kind == EventFault {
			out = append(out, e.End)
		}
	}
	return out
}

// TestNodeValidatorAccept: p pushes chunk 0 of g. With a Validator, the node hands it level 1 and
// does nothing else until the verdict: it doesn't hold the chunk and writes nothing. A copy from q
// meanwhile makes no second job and gets nothing written. Once the accept is back, the node has
// written what it writes with level 1 at once: the holding to p and the forward to q.
func TestNodeValidatorAccept(t *testing.T) {
	g := rigGroup(1)
	names := map[GroupID]string{g: "g"}
	cfg := Config{Duty: DutyForward}
	in := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "p", "q")
	in.n.Known(in.now, g)
	in.frame("p", rigChunk(g, 0))
	wantP, wantQ := in.drain("p", names), in.drain("q", names)
	if len(wantP) == 0 || len(wantQ) == 0 {
		t.Fatalf("level 1 at once: written to p %q, to q %q; want both", wantP, wantQ)
	}

	r, h := newValRig(t, cfg, "p", "q")
	r.n.Known(r.now, g)
	c := rigChunk(g, 0)
	r.frame("p", c)
	if len(h.jobs) != 1 || h.jobs[0].job.Chunk.Index != 0 || h.jobs[0].tok.Group.Group != g {
		t.Fatalf("jobs after p's chunk: %+v, want one, of chunk 0 of g", h.jobs)
	}
	if r.n.mine.Held(g, 0) {
		t.Error("chunk 0 held before its verdict")
	}
	if w := slices.Concat(r.drain("p", names), r.drain("q", names)); len(w) != 0 {
		t.Errorf("written before the verdict: %q, want nothing", w)
	}
	r.frame("q", c)
	if len(h.jobs) != 1 {
		t.Errorf("jobs after q's copy under validation: %d, want 1", len(h.jobs))
	}
	if w := r.drain("q", names); len(w) != 0 {
		t.Errorf("written to q for its copy under validation: %q, want nothing", w)
	}
	h.verdict(0)
	if !r.n.mine.Held(g, 0) {
		t.Error("chunk 0 not held after its accept")
	}
	if gotP, gotQ := r.drain("p", names), r.drain("q", names); !slices.Equal(gotP, wantP) || !slices.Equal(gotQ, wantQ) {
		t.Errorf("written after the accept: to p %q, to q %q; want %q and %q, as at once", gotP, gotQ, wantP, wantQ)
	}
}

// TestNodeValidatorReject: p pushes chunk 0 of g, which level 1 rejects. The verdict marks the id
// and is a fault against p, as with level 1 at once. A later copy from q makes no job and gets
// nothing written.
func TestNodeValidatorReject(t *testing.T) {
	g := rigGroup(1)
	names := map[GroupID]string{g: "g"}
	in := newNodeRig(t, Config{}, func() Queue { return NewQueue(8, nil) }, "p", "q")
	in.reject = func(Chunk) bool { return true }
	in.n.Known(in.now, g)
	in.frame("p", rigChunk(g, 0))
	if f := faults(in); len(f) != 1 || f[0] != in.n.ends["p"] {
		t.Fatalf("level 1 at once: faults %v, want one against p", f)
	}

	r, h := newValRig(t, Config{}, "p", "q")
	r.reject = func(Chunk) bool { return true }
	r.n.Known(r.now, g)
	c := rigChunk(g, 0)
	r.frame("p", c)
	if f := faults(r); len(f) != 0 {
		t.Fatalf("faults before the verdict: %v, want none", f)
	}
	h.verdict(0)
	if f := faults(r); len(f) != 1 || f[0] != r.n.ends["p"] {
		t.Errorf("faults after the reject: %v, want one against p", f)
	}
	if !r.n.isSeen(r.ChunkID(c)) || r.n.mine.Held(g, 0) {
		t.Errorf("after the reject: seen %v, held %v; want seen, not held", r.n.isSeen(r.ChunkID(c)), r.n.mine.Held(g, 0))
	}
	r.frame("q", c)
	if len(h.jobs) != 1 {
		t.Errorf("jobs after q's copy of the rejected id: %d, want 1", len(h.jobs))
	}
	if w := r.drain("q", names); len(w) != 0 {
		t.Errorf("written to q: %q, want nothing", w)
	}
}

// TestNodeValidatorStale: a verdict acts on nothing where its job is stale: handed back twice, with
// another lifetime of the group, or after the group's expiry.
func TestNodeValidatorStale(t *testing.T) {
	g := rigGroup(1)
	names := map[GroupID]string{g: "g"}
	cfg := Config{Duty: DutyForward}
	t.Run("twice", func(t *testing.T) {
		r, h := newValRig(t, cfg, "p", "q")
		verified := countRule(r, nrVerified)
		r.n.Known(r.now, g)
		r.frame("p", rigChunk(g, 0))
		h.verdict(0)
		r.drain("p", names)
		r.drain("q", names)
		h.verdict(0)
		if *verified != 1 {
			t.Errorf("verdicts taken: %d, want 1", *verified)
		}
		if w := slices.Concat(r.drain("p", names), r.drain("q", names)); len(w) != 0 {
			t.Errorf("written after the second: %q, want nothing", w)
		}
	})
	t.Run("another lifetime", func(t *testing.T) {
		r, h := newValRig(t, cfg, "p", "q")
		r.n.Known(r.now, g)
		r.frame("p", rigChunk(g, 0))
		tok := h.jobs[0].tok
		tok.Group.life++
		r.n.Verified(r.now, tok, VerdictAccept)
		if r.n.mine.Held(g, 0) {
			t.Error("chunk 0 held after a verdict under another lifetime")
		}
		h.verdict(0)
		if !r.n.mine.Held(g, 0) {
			t.Error("chunk 0 not held after its own verdict")
		}
	})
	t.Run("expired", func(t *testing.T) {
		r, h := newValRig(t, cfg, "p", "q")
		r.n.Known(r.now, g)
		r.frame("p", rigChunk(g, 0))
		r.n.Expire(r.now, g)
		h.verdict(0)
		if r.n.mine.Held(g, 0) || r.n.isSeen(r.ChunkID(rigChunk(g, 0))) {
			t.Error("the expired group's chunk 0 held or its id recorded after its verdict")
		}
		if w := slices.Concat(r.drain("p", names), r.drain("q", names)); len(w) != 0 {
			t.Errorf("written: %q, want nothing", w)
		}
	})
}

// TestNodeValidatorSenderGone: p's connection closes while its chunk 0 is with the Validator. An
// accept still fills the chunk and forwards it to q (an offer, with no push budget), with nothing for
// p. A reject marks the id and
// reports the fault on the end the copy came on.
func TestNodeValidatorSenderGone(t *testing.T) {
	g := rigGroup(1)
	names := map[GroupID]string{g: "g"}
	cfg := Config{Duty: DutyForward}
	for _, reject := range []bool{false, true} {
		r, h := newValRig(t, cfg, "p", "q")
		r.reject = func(Chunk) bool { return reject }
		r.n.Known(r.now, g)
		c := rigChunk(g, 0)
		r.frame("p", c)
		end := r.n.ends["p"]
		r.n.LinkDown(r.now, Link{end: end})
		h.verdict(0)
		wq := r.drain("q", names)
		if reject {
			if f := faults(r); len(f) != 1 || f[0] != end {
				t.Errorf("reject: faults %v, want one on p's old end %v", f, end)
			}
			if !r.n.isSeen(r.ChunkID(c)) || r.n.mine.Held(g, 0) || len(wq) != 0 {
				t.Errorf("reject: seen %v, held %v, written to q %q; want seen only", r.n.isSeen(r.ChunkID(c)),
					r.n.mine.Held(g, 0), wq)
			}
			continue
		}
		if !r.n.mine.Held(g, 0) || !slices.Contains(wq, "offer:g[0]") {
			t.Errorf("accept: held %v, written to q %q; want held and offered to q", r.n.mine.Held(g, 0), wq)
		}
	}
}

// TestNodeValidatorGateInOrder: g's gate is shut, and p pushes chunk 0 and q chunk 1: each is kept,
// its sender tied, with no job, since a shut gate defers without a check. When g's shape is known
// the gate opens, and both copies go to the Validator in the order they came. The opening's rest
// (the ties' release) waits: chunk 1's verdict alone applies nothing, and once chunk 0's is in
// both apply, in that order, and the ties release. The writes then are those of level 1 at once.
func TestNodeValidatorGateInOrder(t *testing.T) {
	g := rigGroup(1)
	names := map[GroupID]string{g: "g"}
	cfg := Config{Duty: DutyForward, PendingPerPeer: 4}
	scene := func(r *nodeRig) {
		r.gateShut = true
		r.n.Known(r.now, g)
		r.frame("p", rigChunk(g, 0))
		r.frame("q", rigChunk(g, 1))
		if !r.n.ties.Tied("p", g, 0) || !r.n.ties.Tied("q", g, 1) {
			t.Fatalf("with the gate shut: p tied %v, q tied %v; want both", r.n.ties.Tied("p", g, 0), r.n.ties.Tied("q", g, 1))
		}
		r.drain("p", names)
		r.drain("q", names)
		r.gateShut = false
		r.n.GroupKnown(r.now, g)
		r.written()
	}
	in := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "p", "q")
	scene(in)
	wantP, wantQ := in.drain("p", names), in.drain("q", names)
	if in.n.ties.Tied("p", g, 0) || in.n.ties.Tied("q", g, 1) || !in.n.mine.Held(g, 0) || !in.n.mine.Held(g, 1) {
		t.Fatal("level 1 at once: the ties stay or a chunk isn't held after the opening")
	}

	r, h := newValRig(t, cfg, "p", "q")
	scene(r)
	if len(h.jobs) != 2 || h.jobs[0].job.Chunk.Index != 0 || h.jobs[1].job.Chunk.Index != 1 {
		t.Fatalf("jobs at the opening: %d, want chunks 0 and 1 in that order", len(h.jobs))
	}
	if !r.n.ties.Tied("p", g, 0) || !r.n.ties.Tied("q", g, 1) {
		t.Error("the ties released before any verdict")
	}
	h.verdict(1)
	if r.n.mine.Held(g, 1) || !r.n.ties.Tied("q", g, 1) {
		t.Errorf("after chunk 1's verdict alone: held %v, q tied %v; want neither applied", r.n.mine.Held(g, 1),
			r.n.ties.Tied("q", g, 1))
	}
	h.verdict(0)
	if !r.n.mine.Held(g, 0) || !r.n.mine.Held(g, 1) || r.n.ties.Tied("p", g, 0) || r.n.ties.Tied("q", g, 1) {
		t.Error("after both verdicts: a chunk isn't held or a tie stays")
	}
	if gotP, gotQ := r.drain("p", names), r.drain("q", names); !slices.Equal(gotP, wantP) || !slices.Equal(gotQ, wantQ) {
		t.Errorf("written after the verdicts: to p %q, to q %q; want %q and %q, as at once", gotP, gotQ, wantP, wantQ)
	}
}

// TestNodeValidatorGateWaitsForHost: g's gate is shut. The host's pipeline has p's chunk 0 kept
// (Admit), and Frame keeps q's chunk 1. At the opening the host gets chunk 0 back and the Validator
// chunk 1's job, and the opening's rest waits for both FinishGate and the verdict, in either order.
func TestNodeValidatorGateWaitsForHost(t *testing.T) {
	g := rigGroup(1)
	for _, hostFirst := range []bool{true, false} {
		r, h := newValRig(t, Config{PendingPerPeer: 4}, "p", "q")
		r.gateShut = true
		r.n.Known(r.now, g)
		c0 := rigChunk(g, 0)
		if adm, _ := r.n.Admit(r.now, r.n.ends["p"], c0, r.ChunkID(c0)); adm != AdmitKept {
			t.Fatalf("chunk 0 on the host's pipeline with the gate shut: %v, want kept", adm)
		}
		r.frame("q", rigChunk(g, 1))
		r.gateShut = false
		work := r.n.GroupKnown(r.now, g)
		if len(work.Copies) != 1 || len(h.jobs) != 1 {
			t.Fatalf("at the opening: %d copies for the host, %d jobs; want 1 and 1", len(work.Copies), len(h.jobs))
		}
		for _, k := range work.Copies {
			if r.n.PreDeliver(r.now, k.Attempt, k.Chunk) {
				r.n.Delivered(r.now, k.Attempt, k.Chunk)
			}
		}
		first, second := func() { r.n.FinishGate(r.now, work.Token) }, func() { h.verdict(0) }
		if !hostFirst {
			first, second = second, first
		}
		first()
		if !r.n.ties.Tied("q", g, 1) {
			t.Errorf("host first %v: the ties released before the opening's other half", hostFirst)
		}
		second()
		if r.n.ties.Tied("p", g, 0) || r.n.ties.Tied("q", g, 1) {
			t.Errorf("host first %v: a tie stays after both halves", hostFirst)
		}
	}
}

// TestNodeInstallLeavesHeaderTies: p, joined to the column type, sends two cells of column g while
// g's header is unknown: chunk 0 is kept, and chunk 1, past p's reservation, only ties p. At the
// header's validation chunk 0 resumes level 1, on the Validator or on the host's pipeline, and the
// ties wait for it. The block's installation comes in between. It leaves g's ties to the header's
// opening, which owns them: once chunk 0 is in, p's chunk 1 is an offer and the node asks p for it,
// as with level 1 at once, where the header's opening ends before the installation begins.
func TestNodeInstallLeavesHeaderTies(t *testing.T) {
	cfg := askRigCfg()
	cfg.Duty, cfg.ForkDigest, cfg.PendingPerPeer = DutyForward, [4]byte{1, 2, 3, 4}, 1
	cfg.RelationParams = RelationParams{M: 1, FLo: 2, FHi: 3, DOut: 2, DOutFast: 2, DOutMax: 3, Symmetric: true}
	root := [32]byte{1}
	g := NewGroupID(TypeColumn, root, 0)
	names := map[GroupID]string{g: "g"}
	c0, c1 := cell(g, 0, nil), cell(g, 1, nil)
	setup := func(r *nodeRig) {
		r.n.cfg.Relations = true
		r.count, r.types, r.gateShut = 4, []TypeID{TypeColumn}, true
		r.frame("p", Join{ObjectType: TypeColumn, ForkDigest: cfg.ForkDigest, Interest: InterestAll, Duty: DutyForward,
			Colours: 1})
		r.drain("p", nil)
	}
	install := func(r *nodeRig) { r.n.BlockInstalled(r.now, root, NewGroupID(TypePayload, root, 0)) }

	in := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "p")
	setup(in)
	in.frame("p", c0, c1)
	in.drain("p", names)
	in.gateShut = false
	in.n.FinishGate(in.now, in.n.HeaderValidated(in.now, root).Token)
	install(in)
	in.written()
	want := in.drain("p", names)
	if !slices.Contains(want, "ask:g/1") {
		t.Fatalf("level 1 at once: written to p %q, want the ask of chunk 1", want)
	}

	r, h := newValRig(t, cfg, "p")
	setup(r)
	r.frame("p", c0, c1)
	if !r.n.pending.Has(r.ChunkID(c0)) || !r.n.ties.Tied("p", g, 1) {
		t.Fatalf("the Validator, before the header: chunk 0 kept %v, p tied for chunk 1 %v; want both",
			r.n.pending.Has(r.ChunkID(c0)), r.n.ties.Tied("p", g, 1))
	}
	r.drain("p", names)
	r.gateShut = false
	r.n.FinishGate(r.now, r.n.HeaderValidated(r.now, root).Token)
	install(r)
	if !r.n.ties.Tied("p", g, 1) {
		t.Error("the Validator: the installation took the tie the header's opening waits to release")
	}
	h.verdict(0)
	if got := r.drain("p", names); !slices.Equal(got, want) {
		t.Errorf("the Validator: written to p after the verdict %q, want %q, as at once", got, want)
	}

	hp := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "p")
	setup(hp)
	if adm, _ := hp.n.Admit(hp.now, hp.n.ends["p"], c0, hp.ChunkID(c0)); adm != AdmitKept {
		t.Fatalf("the host's pipeline: chunk 0 with the gate shut %v, want kept", adm)
	}
	hp.frame("p", c1)
	hp.drain("p", names)
	hp.gateShut = false
	work := hp.n.HeaderValidated(hp.now, root)
	install(hp)
	if !hp.n.ties.Tied("p", g, 1) {
		t.Error("the host's pipeline: the installation took the tie the header's opening waits to release")
	}
	for _, k := range work.Copies {
		if hp.n.PreDeliver(hp.now, k.Attempt, k.Chunk) {
			hp.n.Delivered(hp.now, k.Attempt, k.Chunk)
		}
	}
	hp.n.FinishGate(hp.now, work.Token)
	hp.written()
	if got := hp.drain("p", names); !slices.Contains(got, "ask:g/1") {
		t.Errorf("the host's pipeline: written to p after FinishGate %q, want the ask of chunk 1", got)
	}
}

// TestNodeValidatorHeldVerdictGuards: g's gate opens with p's chunk 0 and q's chunk 1 kept, and
// both go to the Validator. Chunk 1's verdict comes back first and waits behind chunk 0's. A copy
// of chunk 1 that p sends meanwhile is still under validation: it makes no job and fills nothing,
// so chunk 1 isn't held before chunk 0's verdict is in. Then both apply, in order.
func TestNodeValidatorHeldVerdictGuards(t *testing.T) {
	g := rigGroup(1)
	r, h := newValRig(t, Config{Duty: DutyForward, PendingPerPeer: 4}, "p", "q")
	r.gateShut = true
	r.n.Known(r.now, g)
	r.frame("p", rigChunk(g, 0))
	r.frame("q", rigChunk(g, 1))
	r.gateShut = false
	r.n.GroupKnown(r.now, g)
	if len(h.jobs) != 2 {
		t.Fatalf("jobs at the opening: %d, want 2", len(h.jobs))
	}
	h.verdict(1)
	r.frame("p", rigChunk(g, 1))
	if len(h.jobs) != 2 || r.n.mine.Held(g, 1) {
		t.Errorf("p's copy of chunk 1 while its verdict waits: %d jobs, chunk 1 held %v; want 2, false", len(h.jobs),
			r.n.mine.Held(g, 1))
	}
	h.verdict(0)
	if !r.n.mine.Held(g, 0) || !r.n.mine.Held(g, 1) || r.n.isValidating(r.ChunkID(rigChunk(g, 1))) {
		t.Error("after chunk 0's verdict: a chunk isn't held, or chunk 1's id is still under validation")
	}
}

// TestNodeValidatorExpiryEndsJobs: p's cells at index 0 of columns 0 and 1 wait for their header,
// and at its validation both go to the Validator, column 0's first. Column 0 then expires, and its
// job ends with it. The cell's id is no longer under validation, so q's copy of the same cell on row
// 0, which is live, goes to the Validator and fills the row. Column 1's verdict applies without
// waiting for column 0's, which acts on nothing when it comes.
func TestNodeValidatorExpiryEndsJobs(t *testing.T) {
	r, h := newValRig(t, Config{Duty: DutyForward, PendingPerPeer: 4}, "p", "q")
	r.types, r.cells, r.count = []TypeID{TypeColumn, TypeRow}, true, 4
	key := [32]byte{7}
	a, b, row := NewGroupID(TypeColumn, key, 0), NewGroupID(TypeColumn, key, 1), NewGroupID(TypeRow, key, 0)
	r.gateShut = true
	r.frame("p", rigCell(a, 0), rigCell(b, 0))
	r.gateShut = false
	r.n.HeaderValidated(r.now, key)
	if len(h.jobs) != 2 || h.jobs[0].job.Chunk.Group != a {
		t.Fatalf("jobs at the header: %d, want column 0's and then column 1's", len(h.jobs))
	}
	r.n.Expire(r.now, a)
	r.frame("q", rigCell(row, 0))
	if len(h.jobs) != 3 {
		t.Fatalf("q's copy on row 0 after column 0 expired: %d jobs, want a third", len(h.jobs))
	}
	h.verdict(2)
	if !r.n.mine.Held(row, 0) {
		t.Error("q's copy on row 0 doesn't fill the row")
	}
	h.verdict(1)
	if !r.n.mine.Held(b, 0) {
		t.Error("column 1's verdict waits for the job of column 0, which expired")
	}
	h.verdict(0)
	if r.n.mine.Held(a, 0) {
		t.Error("column 0's verdict, after its expiry, filled it")
	}
}

// TestNodeValidatorPromiseWaitsForVerdict: S asks B for chunk 1, and B's copy comes 10 ms before
// the promise falls due. With level 1 at once the copy closes the promise, and B is never parked.
// With the Validator the verdict comes 10 ms after the due. The due waits for it: an accept closes
// the promise as at arrival, and B isn't parked; a reject parks B as the due would have, until the
// same end.
func TestNodeValidatorPromiseWaitsForVerdict(t *testing.T) {
	g := rigGroup(1)
	cfg := askRigCfg()
	cfg.ParkTTL = 10 * time.Second
	c := rigChunk(g, 1)
	ask := func(r *nodeRig) {
		r.n.Known(r.now, g)
		r.frame("B", Have{Group: g, Bits: bitsOf(1), Offer: true})
		if got := r.drain("B", nil); !slices.Equal(got, []string{"ask:" + string(g) + "/1"}) {
			t.Fatalf("written to B: %q, want the ask", got)
		}
		r.written()
		if !r.n.promises.Promised("B", g, 1) {
			t.Fatal("B's promise of chunk 1 isn't open after the ask's write")
		}
		r.advance(cfg.Promise - 10*time.Millisecond)
		r.frame("B", c)
	}

	in := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "B")
	ask(in)
	in.advance(20 * time.Millisecond)
	if in.n.promises.Parked("B", g, in.now) || !in.n.mine.Held(g, 1) {
		t.Fatalf("level 1 at once: B parked %v, chunk 1 held %v; want false, true", in.n.promises.Parked("B", g, in.now),
			in.n.mine.Held(g, 1))
	}

	for _, reject := range []bool{false, true} {
		r, h := newValRig(t, cfg, "B")
		r.reject = func(Chunk) bool { return reject }
		rules := countRules(r)
		ask(r)
		due := r.now.Add(10 * time.Millisecond)
		r.advance(20 * time.Millisecond)
		h.verdict(0)
		parked, until := r.n.promises.Parked("B", g, r.now), r.n.promises.park["B"][g]
		if reject && (!parked || !until.Equal(due.Add(cfg.ParkTTL))) {
			t.Errorf("a reject after the due: B parked %v until +%v, want parked until +%v", parked,
				until.Sub(due), cfg.ParkTTL)
		}
		if broken := map[bool]int{false: 0, true: 1}[reject]; rules[nrPromiseBroken] != broken || rules[nrParked] != broken {
			t.Errorf("reject %v: broken promises %d, parks %d; want %d each", reject, rules[nrPromiseBroken], rules[nrParked], broken)
		}
		if !reject && (parked || !r.n.mine.Held(g, 1)) {
			t.Errorf("an accept after the due: B parked %v, chunk 1 held %v; want false, true", parked,
				r.n.mine.Held(g, 1))
		}
	}
}

// TestNodeValidatorIgnoreOldConnection: B's copy of chunk 1 is with the Validator when B's
// connection closes. B reconnects, offers chunk 1 again and is asked for it. The ignore verdict on
// the old connection's copy then comes: it leaves the new ask's promise open.
func TestNodeValidatorIgnoreOldConnection(t *testing.T) {
	g := rigGroup(1)
	cfg := askRigCfg()
	r, h := newValRig(t, cfg, "B")
	r.ignore = func(Chunk) bool { return true }
	r.n.Known(r.now, g)
	r.frame("B", Have{Group: g, Bits: bitsOf(1), Offer: true})
	r.drain("B", nil)
	r.frame("B", rigChunk(g, 1))
	if len(h.jobs) != 1 {
		t.Fatalf("%d jobs with the Validator, want B's copy's", len(h.jobs))
	}
	r.n.LinkDown(r.now, Link{end: r.n.ends["B"]})
	r.written()
	r.refs["B"] = r.n.AttachQueue(r.now, r.n.LinkUp(r.now, "B", ConnUnknown, nil).End(), NewQueue(8, nil))
	r.advance(cfg.Window)
	r.frame("B", Have{Group: g, Bits: bitsOf(1), Offer: true})
	if got := r.drain("B", nil); !slices.Equal(got, []string{"ask:" + string(g) + "/1"}) {
		t.Fatalf("written to B on its new connection: %q, want the ask", got)
	}
	if !r.n.promises.Promised("B", g, 1) {
		t.Fatal("the new ask opened no promise")
	}
	h.verdict(0)
	if !r.n.promises.Promised("B", g, 1) {
		t.Fatal("an ignore verdict on the old connection's copy closed the new connection's promise")
	}
}
