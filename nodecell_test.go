package seacast

import (
	"bytes"
	"slices"
	"strings"
	"testing"

	"github.com/cskiraly/seacast-go/wire"
)

// A chunk of a cell type fills each group it projects into (R4): its column and its row.

// cellRig is a node with the cell types: forwarding on the columns and not on the rows, four
// indices per group, complete at one. p sends, and q is the node's other link.
func cellRig(t *testing.T) *nodeRig {
	cfg := Config{Duties: map[TypeID]Duty{TypeColumn: DutyForward, TypeRow: DutyNone}, RNode: 2}
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "p", "q")
	r.types, r.cells, r.count, r.threshold = []TypeID{TypeColumn, TypeRow}, true, 4, 1
	return r
}

// TestNodeCellFillsColumnAndRow: the cell at index 1 of column 3 comes from p. It fills column 3
// at 1 and row 1 at 3, and the node acknowledges it in each, to p and q. It is forwarded once, on
// the column's axis, where the node's duty is FORWARD: q is pushed it, and the push counts in
// both groups. Each group completes.
func TestNodeCellFillsColumnAndRow(t *testing.T) {
	r := cellRig(t)
	var key [32]byte
	key[0] = 7
	gc, gr := NewGroupID(TypeColumn, key, 3), NewGroupID(TypeRow, key, 1)
	f := rigCell(gc, 1)
	r.frame("p", f)
	for _, x := range []Projection{{gc, 1}, {gr, 3}} {
		if c, ok := r.n.chunk(x.Group, x.Index); !ok || c.Group != gc || c.Index != 1 {
			t.Errorf("the node's chunk %d of %x: %v, %v; want the cell", x.Index, x.Group.Type(), c, ok)
		}
	}
	names := map[GroupID]string{gc: "c", gr: "r"}
	if w, want := r.drain("p", names), []string{"have:c[1]", "have:r[3]"}; !sameSet(w, want) {
		t.Errorf("written to p: %q, want %q", w, want)
	}
	if w, want := r.drain("q", names), []string{"have:c[1]", "have:r[3]", "c/1"}; !sameSet(w, want) {
		t.Errorf("written to q: %q, want %q", w, want)
	}
	for _, x := range []Projection{{gc, 1}, {gr, 3}} {
		if e := r.n.pushed.Of("q", x.Group); e == nil || !e.Bits.Has(x.Index) {
			t.Errorf("q's push of chunk %d of %x is not recorded", x.Index, x.Group.Type())
		}
	}
	for _, g := range []GroupID{gc, gr} {
		if s := r.n.m.Lookup(g); s == nil || s.State != groupComplete {
			t.Errorf("group of type %x: state %v, want complete", g.Type(), s)
		}
	}
}

// rigCell is the cell at index i of g, column or row, with the sizes of a cell and its proof.
func rigCell(g GroupID, i uint32) Chunk {
	col, row, _ := wire.IDCell(g, i)
	data := make([]byte, wire.BytesPerCell)
	data[0], data[1] = byte(col.Index()), byte(row)
	return Chunk{Group: g, Index: i, Data: data, Proof: make([]byte, wire.KZGProofLen)}
}

// sameSet says whether a and b hold the same strings, in any order.
func sameSet(a, b []string) bool {
	a, b = slices.Clone(a), slices.Clone(b)
	slices.Sort(a)
	slices.Sort(b)
	return slices.Equal(a, b)
}

// decodeHost is the rig's host with a DecodeWorker that keeps each job for the scene to run.
type decodeHost struct {
	*nodeRig
	jobs []decodeCall
	from [][]IndexedChunk // the held chunks each of the type's Decode calls was given
}

type decodeCall struct {
	tok Token
	job DecodeJob
}

func (h *decodeHost) Decode(tok Token, job DecodeJob) { h.jobs = append(h.jobs, decodeCall{tok, job}) }

// finish runs job k's work and hands the node its result, as the work gave it.
func (h *decodeHost) finish(k int) {
	c := h.jobs[k]
	h.n.Decoded(h.now, c.tok, c.job.Work())
}

// decodeRig is cellRig with level 2: four indices per group, K = 2, decoded at K by the host's
// worker. The decode rebuilds every index the job didn't hold, with the group's object (rigObject),
// or fails where fail says.
func decodeRig(t *testing.T, fail bool) *decodeHost {
	var h *decodeHost
	cfg := Config{Duties: map[TypeID]Duty{TypeColumn: DutyForward, TypeRow: DutyNone}, RNode: 2}
	r := newNodeRigWith(t, cfg, func(r *nodeRig) Host { h = &decodeHost{nodeRig: r}; return h },
		func() Queue { return NewQueue(16, nil) }, "p", "q")
	r.types, r.cells, r.count, r.threshold = []TypeID{TypeColumn, TypeRow}, true, 4, 2
	r.decode = func(g GroupID, held []IndexedChunk) func() DecodeResult {
		h.from = append(h.from, held)
		return func() DecodeResult { return rebuildRest(g, held, 4, fail, rigCell) }
	}
	return h
}

// decodedEvents is the payloads the host was handed for g.
func (h *decodeHost) decodedEvents(g GroupID) []any {
	var out []any
	for _, e := range h.events {
		if e.Kind == EventDecoded && e.Group == g {
			out = append(out, e.Payload)
		}
	}
	return out
}

func testColumn() GroupID {
	var key [32]byte
	key[0] = 9
	return NewGroupID(TypeColumn, key, 3)
}

// TestNodeDecodeRebuilds: cells 0 and 1 of column 3 come from p, and the column decodes at K = 2,
// from the two held. The decode rebuilds cells 2 and 3: the node stores them as rebuilt, each
// fills its row as rebuilt, and the column is complete; the host is handed the object once.
func TestNodeDecodeRebuilds(t *testing.T) {
	h := decodeRig(t, false)
	gc := testColumn()
	h.frame("p", rigCell(gc, 0), rigCell(gc, 1))
	if len(h.jobs) != 1 || len(h.from) != 1 {
		t.Fatalf("decode jobs: %+v, given %d held sets, want one each", h.jobs, len(h.from))
	}
	sameHeld := func(held []IndexedChunk) bool {
		return len(held) == 2 && held[0].Index == 0 && held[1].Index == 1 &&
			bytes.Equal(held[0].Chunk.Data, rigCell(gc, 0).Data) && bytes.Equal(held[1].Chunk.Data, rigCell(gc, 1).Data)
	}
	if !sameHeld(h.from[0]) || !sameHeld(h.jobs[0].job.Held) {
		t.Fatalf("the decode's held chunks: %+v, the job's: %+v; want cells 0 and 1 as received", h.from[0],
			h.jobs[0].job.Held)
	}
	h.finish(0)
	ce := nodeChunkEnv[string]{h.n}
	for i := range uint32(4) {
		row := NewGroupID(TypeRow, gc.Key(), uint16(i))
		if got, want := ce.Rebuilt(gc, i), i >= 2; got != want || ce.Rebuilt(row, 3) != want {
			t.Errorf("cell %d: rebuilt in the column %v and in its row %v, want %v", i, got, ce.Rebuilt(row, 3), want)
		}
	}
	if s := h.n.m.Lookup(gc); s == nil || s.State != groupComplete {
		t.Errorf("the column's state: %v, want complete", s)
	}
	if got := h.decodedEvents(gc); !slices.Equal(got, []any{"column 3"}) {
		t.Errorf("objects handed to the host: %v, want the column's, once", got)
	}
}

// TestNodeDecodeNothingNew: the column decodes at K from cells 0 and 1, and cells
// 2 and 3 arrive before the result. The decode has nothing new: nothing is stored or rebuilt, and
// no row is filled by it. The column is complete, and the host is handed the object once.
func TestNodeDecodeNothingNew(t *testing.T) {
	h := decodeRig(t, false)
	gc := testColumn()
	h.frame("p", rigCell(gc, 0), rigCell(gc, 1))
	h.frame("p", rigCell(gc, 2), rigCell(gc, 3))
	h.drain("p", nil)
	h.drain("q", nil)
	h.finish(0)
	if len(h.n.rebuilt) != 0 {
		t.Errorf("rebuilt: %v, want nothing", h.n.rebuilt)
	}
	if s := h.n.m.Lookup(gc); s == nil || s.State != groupComplete {
		t.Errorf("the column's state: %v, want complete", s)
	}
	if got := h.decodedEvents(gc); !slices.Equal(got, []any{"column 3"}) {
		t.Errorf("objects handed to the host: %v, want the column's, once", got)
	}
	if w := slices.Concat(h.drain("p", nil), h.drain("q", nil)); slices.ContainsFunc(w, func(s string) bool { return !strings.HasPrefix(s, "have:") }) {
		t.Errorf("written after the decode: %q, want holdings only", w)
	}
}

// TestNodeDecodeFailedWhileValidating: the host's pipeline holds cell 2 in
// validation while the column decodes from cells 0 and 1, and the decode fails: the column is
// INVALID, its pull stopped. The cell's accept then marks its id seen, and its fill stops at
// INVALID: the column stores nothing and forwards nothing, and stays INVALID.
func TestNodeDecodeFailedWhileValidating(t *testing.T) {
	h := decodeRig(t, true)
	gc := testColumn()
	h.frame("p", rigCell(gc, 0), rigCell(gc, 1))
	h.drain("p", nil)
	h.drain("q", nil)
	c := rigCell(gc, 2)
	id := h.ChunkID(c)
	adm, a := h.n.Admit(h.now, h.n.ends["p"], c, id)
	if adm != AdmitContinue {
		t.Fatalf("admission of cell 2: %v, want continue", adm)
	}
	h.finish(0)
	if s := h.n.m.Lookup(gc); s == nil || s.State != groupInvalid || !h.n.stopPull(gc) {
		t.Fatalf("the column after the failed decode: %+v, want INVALID with its pull stopped", s)
	}
	h.n.Validated(h.now, a, c, ObservedAccept)
	if h.n.PreDeliver(h.now, a, c) {
		h.n.Delivered(h.now, a, c)
	}
	if !h.n.isSeen(id) {
		t.Error("cell 2's id is not seen")
	}
	if _, ok := h.n.chunk(gc, 2); ok {
		t.Error("the column stored cell 2")
	}
	if w := h.drain("q", map[GroupID]string{gc: "c"}); slices.Contains(w, "c/2") {
		t.Errorf("written to q: %q, want no push of cell 2", w)
	}
	if s := h.n.m.Lookup(gc); s == nil || s.State != groupInvalid {
		t.Errorf("the column's state: %+v, want INVALID", s)
	}
	if got := h.decodedEvents(gc); len(got) != 0 {
		t.Errorf("objects handed to the host: %v, want none", got)
	}
}

// TestNodeCellFutureProjection: with a live window, a cell fills no group whose slot is ahead of
// the node's, as a cell of that group received directly fills none: the projection is skipped and
// counted (FutureProjection). The node is at slot 10, column 3 at slot 10.
//   - received: the cell at index 1 of column 3 comes from p, and row 1 is at slot 11. The column
//     holds the cell and is acknowledged, and q is pushed it; row 1 doesn't open, and nobody hears
//     of it. A cell of row 1 from p is dropped at admission too.
//   - rebuilt: column 3 decodes at K = 2 from cells 0 and 1, and rebuilds 2 and 3. Cell 2 fills
//     row 2, at slot 10; cell 3 skips row 3, at slot 11.
func TestNodeCellFutureProjection(t *testing.T) {
	var key [32]byte
	key[0] = 7
	gc := NewGroupID(TypeColumn, key, 3)
	cfg := Config{Duties: map[TypeID]Duty{TypeColumn: DutyForward, TypeRow: DutyNone}, RNode: 2, LiveWindow: 2}
	t.Run("received", func(t *testing.T) {
		r := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "p", "q")
		r.types, r.cells, r.count, r.threshold = []TypeID{TypeColumn, TypeRow}, true, 4, 1
		gr := NewGroupID(TypeRow, key, 1)
		r.slots = map[GroupID]uint64{gc: 10, gr: 11}
		rules := map[nodeRule]int{}
		r.n.hooks.rule = func(nr nodeRule) { rules[nr]++ }
		r.n.AdvanceSlot(r.now, 10)
		r.frame("p", rigCell(gc, 1))
		if _, ok := r.n.chunk(gc, 1); !ok {
			t.Fatal("column 3 doesn't hold the cell")
		}
		if _, ok := r.n.chunk(gr, 3); ok || r.n.open[gr] || rules[nrFutureProjection] != 1 {
			t.Errorf("row 1, of slot 11: holds the cell %v, opened %v, FutureProjection %d; want false, false, 1",
				ok, r.n.open[gr], rules[nrFutureProjection])
		}
		names := map[GroupID]string{gc: "c", gr: "r"}
		if w, want := r.drain("p", names), []string{"have:c[1]"}; !sameSet(w, want) {
			t.Errorf("written to p: %q, want %q", w, want)
		}
		if w, want := r.drain("q", names), []string{"have:c[1]", "c/1"}; !sameSet(w, want) {
			t.Errorf("written to q: %q, want %q", w, want)
		}
		c := rigCell(gr, 3)
		if adm, _ := r.n.Admit(r.now, r.n.ends["p"], c, r.ChunkID(c)); adm != AdmitDrop {
			t.Errorf("a cell of row 1 from p at admission: %v, want AdmitDrop", adm)
		}
	})
	t.Run("rebuilt", func(t *testing.T) {
		var h *decodeHost
		r := newNodeRigWith(t, cfg, func(r *nodeRig) Host { h = &decodeHost{nodeRig: r}; return h },
			func() Queue { return NewQueue(16, nil) }, "p", "q")
		r.types, r.cells, r.count, r.threshold = []TypeID{TypeColumn, TypeRow}, true, 4, 2
		r.decode = func(g GroupID, held []IndexedChunk) func() DecodeResult {
			return func() DecodeResult { return rebuildRest(g, held, 4, false, rigCell) }
		}
		row2, row3 := NewGroupID(TypeRow, key, 2), NewGroupID(TypeRow, key, 3)
		r.slots = map[GroupID]uint64{gc: 10, row2: 10, row3: 11}
		rules := map[nodeRule]int{}
		r.n.hooks.rule = func(nr nodeRule) { rules[nr]++ }
		r.n.AdvanceSlot(r.now, 10)
		h.frame("p", rigCell(gc, 0), rigCell(gc, 1))
		if len(h.jobs) != 1 {
			t.Fatalf("decode jobs: %+v, want one", h.jobs)
		}
		h.finish(0)
		if _, ok := r.n.chunk(row2, 3); !ok {
			t.Error("row 2, of slot 10, doesn't hold rebuilt cell 2")
		}
		if _, ok := r.n.chunk(row3, 3); ok || r.n.open[row3] || rules[nrFutureProjection] != 1 {
			t.Errorf("row 3, of slot 11: holds rebuilt cell 3 %v, opened %v, FutureProjection %d; want false, false, 1",
				ok, r.n.open[row3], rules[nrFutureProjection])
		}
	})
}
