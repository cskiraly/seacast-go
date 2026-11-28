package seacast

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

// repairRig is decodeRig's column at K = 2 of four, with peers p, q and r, no pushes on forward (so
// that what q and r hold of the column is what the repair gives them), and PushRebuilt as set.
func repairRig(t *testing.T, on bool, fail bool) *decodeHost {
	var h *decodeHost
	cfg := Config{Duties: map[TypeID]Duty{TypeColumn: DutyForward, TypeRow: DutyNone}, PushRebuilt: on}
	r := newNodeRigWith(t, cfg, func(r *nodeRig) Host { h = &decodeHost{nodeRig: r}; return h },
		func() Queue { return NewQueue(64, nil) }, "p", "q", "r")
	r.types, r.cells, r.count, r.threshold = []TypeID{TypeColumn, TypeRow}, true, 4, 2
	r.decode = func(g GroupID, held []uint32) func() (map[uint32]Chunk, bool) {
		return func() (map[uint32]Chunk, bool) {
			if fail {
				return nil, false
			}
			out := map[uint32]Chunk{}
			for i := range uint32(4) {
				if !slices.Contains(held, i) {
					out[i] = rigCell(g, i)
				}
			}
			return out, true
		}
	}
	return h
}

// repairPushes is the chunks of g written to p, each with "+repair" where it carried MarkRepair.
func repairPushes(r *nodeRig, p string, g GroupID) []string {
	var out []string
	for {
		b, ok := r.pop(p)
		if !ok {
			return out
		}
		for _, it := range b.Entry.Items {
			if c, ok := it.Msg.(Chunk); ok && c.Group == g {
				s := fmt.Sprint(c.Index)
				if it.Marks&MarkRepair != 0 {
					s += "+repair"
				}
				out = append(out, s)
			}
		}
		r.done(p, b)
	}
}

// TestPushRebuilt: column 3 decodes from p's cells 0 and 1, which p's holding names. With
// PushRebuilt, q and r, which hold nothing of it, get the rebuilt cells 2 and 3, marked as repair;
// p, whose holding names K cells, gets none (a sender counts by its holding alone, as on the fork).
// Without it nobody gets a rebuilt cell.
func TestPushRebuilt(t *testing.T) {
	gc := testColumn()
	for _, on := range []bool{false, true} {
		h := repairRig(t, on, false)
		h.frame("p", Have{Group: gc, Bits: bitsOf(0, 1)})
		h.frame("p", rigCell(gc, 0), rigCell(gc, 1))
		for _, p := range []string{"p", "q", "r"} {
			h.drain(p, nil)
		}
		h.finish(0, "column 3")
		want := []string{"2+repair", "3+repair"}
		if !on {
			want = nil
		}
		for _, p := range []string{"q", "r"} {
			if got := repairPushes(h.nodeRig, p, gc); !slices.Equal(got, want) {
				t.Errorf("PushRebuilt %v: %s got %q, want %q", on, p, got, want)
			}
		}
		if got := repairPushes(h.nodeRig, "p", gc); len(got) != 0 {
			t.Errorf("PushRebuilt %v: p, whose holding names K cells, got %q", on, got)
		}
	}
}

// TestPushRebuiltShortfall: q holds cell 2 of the column, so its shortfall under K = 2 is one, and it
// gets the one rebuilt cell it lacks, 3; r's holding is complete, so it gets none.
func TestPushRebuiltShortfall(t *testing.T) {
	gc := testColumn()
	h := repairRig(t, true, false)
	h.frame("q", Have{Group: gc, Bits: bitsOf(2)})
	h.frame("r", Have{Group: gc, Bits: bitsOf(3), Complete: true})
	h.frame("p", Have{Group: gc, Bits: bitsOf(0, 1)})
	h.frame("p", rigCell(gc, 0), rigCell(gc, 1))
	for _, p := range []string{"p", "q", "r"} {
		h.drain(p, nil)
	}
	h.finish(0, "column 3")
	if got := repairPushes(h.nodeRig, "q", gc); !slices.Equal(got, []string{"3+repair"}) {
		t.Errorf("q, holding 2, got %q, want [3+repair]", got)
	}
	if got := repairPushes(h.nodeRig, "r", gc); len(got) != 0 {
		t.Errorf("r, complete, got %q", got)
	}
}

// TestPushRebuiltPushed: what the node pushed q counts as q's: pushed cell 2 already, q gets only 3,
// and the repair's pushes are recorded.
func TestPushRebuiltPushed(t *testing.T) {
	gc := testColumn()
	h := repairRig(t, true, false)
	h.frame("p", Have{Group: gc, Bits: bitsOf(0, 1)})
	h.frame("p", rigCell(gc, 0), rigCell(gc, 1))
	for _, p := range []string{"p", "q", "r"} {
		h.drain(p, nil)
	}
	h.n.pushRecord("q", gc).Bits.Set(2)
	h.finish(0, "column 3")
	if got := repairPushes(h.nodeRig, "q", gc); !slices.Equal(got, []string{"3+repair"}) {
		t.Errorf("q, pushed 2, got %q, want [3+repair]", got)
	}
	if e := h.n.pushed.Of("r", gc); e == nil || !e.Bits.Has(2) || !e.Bits.Has(3) {
		t.Errorf("r's push record after the repair: %+v, want 2 and 3", e)
	}
}

// TestPushRebuiltLimit: q holds index 0, so its shortfall under K = 2 is one while it lacks both
// rebuilt indices, 2 and 3: it gets one of them, marked as repair, for a column and for a payload
// group (a plain group's push, decoded later).
func TestPushRebuiltLimit(t *testing.T) {
	gc := testColumn()
	h := repairRig(t, true, false)
	h.frame("q", Have{Group: gc, Bits: bitsOf(0)})
	h.frame("p", Have{Group: gc, Bits: bitsOf(0, 1)})
	h.frame("p", rigCell(gc, 0), rigCell(gc, 1))
	for _, p := range []string{"p", "q", "r"} {
		h.drain(p, nil)
	}
	h.finish(0, "column 3")
	if got := repairPushes(h.nodeRig, "q", gc); len(got) != 1 || (got[0] != "2+repair" && got[0] != "3+repair") {
		t.Errorf("column: q, holding 0, got %q, want one of 2 and 3, marked", got)
	}

	g := rigGroup(1)
	var ph *decodeHost
	cfg := Config{Duty: DutyForward, PushRebuilt: true}
	r := newNodeRigWith(t, cfg, func(r *nodeRig) Host { ph = &decodeHost{nodeRig: r}; return ph },
		func() Queue { return NewQueue(64, nil) }, "p", "q", "r")
	r.count, r.threshold, r.later = 4, 2, time.Second
	r.frame("q", Have{Group: g, Bits: bitsOf(0)})
	r.frame("p", Have{Group: g, Bits: bitsOf(0, 1)})
	r.frame("p", rigChunk(g, 0), rigChunk(g, 1))
	for _, p := range []string{"p", "q", "r"} {
		r.drain(p, nil)
	}
	r.advance(2 * time.Second)
	if len(ph.jobs) != 1 {
		t.Fatalf("payload: %d decode jobs, want 1", len(ph.jobs))
	}
	ph.finish(0, "payload")
	if got := repairPushes(r, "q", g); len(got) != 1 || (got[0] != "2+repair" && got[0] != "3+repair") {
		t.Errorf("payload: q, holding 0, got %q, want one of 2 and 3, marked", got)
	}
}

// TestPushRebuiltInterest: on a host mesh of B and C, where only B subscribes, the rebuilt indices go
// to B alone; C, whose interest is none, is skipped and counted, and so is the group and each push.
func TestPushRebuiltInterest(t *testing.T) {
	g := rigGroup(1)
	var h *repairMeshHost
	r := newNodeRigWith(t, Config{Duty: DutyForward, PushRebuilt: true},
		func(nr *nodeRig) Host { h = &repairMeshHost{meshHost: newMeshHost(nr)}; return h },
		func() Queue { return NewQueue(64, nil) }, "B", "C")
	r.count, r.threshold = 4, 2
	h.subscribe("B", true)
	r.drain("B", nil)
	h.mesh["B"], h.mesh["C"] = true, true
	rules := map[nodeRule]int{}
	r.n.hooks.rule = func(nr nodeRule) { rules[nr]++ }
	r.n.pushRebuilt(g, []IndexedChunk{{Index: 2, Chunk: rigChunk(g, 2)}, {Index: 3, Chunk: rigChunk(g, 3)}})
	if len(h.queries) != 1 || !h.queries[0].Repair || h.queries[0].Group != g {
		t.Errorf("the host's pool asked %+v, want one query for repair", h.queries)
	}
	if got := repairPushes(r, "B", g); !sameSet(got, []string{"2+repair", "3+repair"}) {
		t.Errorf("B got %q, want 2 and 3, marked", got)
	}
	if got := repairPushes(r, "C", g); len(got) != 0 {
		t.Errorf("C, with no interest, got %q", got)
	}
	want := map[nodeRule]int{nrRepairGroup: 1, nrRepairNoInterest: 1, nrRepairPush: 2}
	for nr, k := range want {
		if rules[nr] != k {
			t.Errorf("rule %d counted %d, want %d (all: %v)", nr, rules[nr], k, rules)
		}
	}
	// An expired group's rebuilt indices go nowhere.
	g2 := rigGroup(2)
	r.n.Expire(r.now, g2)
	r.n.pushRebuilt(g2, []IndexedChunk{{Index: 2, Chunk: rigChunk(g2, 2)}})
	if got := repairPushes(r, "B", g2); len(got) != 0 {
		t.Errorf("B got %q of an expired group", got)
	}
}

// repairMeshHost is a host mesh that records the pool's queries.
type repairMeshHost struct {
	*meshHost
	queries []PushQuery
}

func (h *repairMeshHost) Pool(q PushQuery) []string {
	h.queries = append(h.queries, q)
	return h.meshHost.Pool(q)
}

// TestPushRebuiltRefused: B's queue holds one chunk, so the second rebuilt push is refused; it is
// owed as an offer, and only the queued push counts.
func TestPushRebuiltRefused(t *testing.T) {
	g := rigGroup(1)
	var h *meshHost
	r := newNodeRigWith(t, Config{Duty: DutyForward, PushRebuilt: true},
		func(nr *nodeRig) Host { h = newMeshHost(nr); return h },
		func() Queue { return NewQueue(1, nil) }, "B")
	r.count, r.threshold = 4, 2
	h.subscribe("B", true)
	r.drain("B", nil)
	h.mesh["B"] = true
	rules := map[nodeRule]int{}
	r.n.hooks.rule = func(nr nodeRule) { rules[nr]++ }
	r.n.pushRebuilt(g, []IndexedChunk{{Index: 2, Chunk: rigChunk(g, 2)}, {Index: 3, Chunk: rigChunk(g, 3)}})
	if rules[nrRepairPush] != 1 {
		t.Errorf("repair pushes counted %d, want 1 (all: %v)", rules[nrRepairPush], rules)
	}
	if w := r.drain("B", map[GroupID]string{g: "g"}); !slices.Equal(w, []string{"g/2 offer:g[3]"}) {
		t.Errorf("written to B: %q, want the push of 2 and the offer of 3", w)
	}
	if e := r.n.pushed.Of("B", g); e == nil || e.Bits.Count() != 1 {
		t.Errorf("B's push record %+v, want one index", e)
	}
}

// TestDropTombstones: a failed decode leaves the column INVALID; with DropTombstones it also expires,
// so a later copy is dropped at admission.
func TestDropTombstones(t *testing.T) {
	gc := testColumn()
	for _, on := range []bool{false, true} {
		h := repairRig(t, false, true)
		h.n.cfg.DropTombstones = on
		h.frame("p", rigCell(gc, 0), rigCell(gc, 1))
		h.finish(0, nil)
		if h.n.isExpired(gc) != on {
			t.Fatalf("DropTombstones %v: expired %v", on, h.n.isExpired(gc))
		}
		c := rigCell(gc, 2)
		adm, _ := h.n.Admit(h.now, h.n.ends["q"], c, h.ChunkID(c))
		if (adm == AdmitDrop) != on {
			t.Errorf("DropTombstones %v: a later copy at admission %v", on, adm)
		}
	}
}
