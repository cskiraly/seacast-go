package seacast

import (
	"slices"
	"strings"
	"testing"
	"time"
)

// TestNodeGroupKnownDropsBeyond: p offers chunks 1 and 5 of g while g's count is unknown, and the
// node queues its asks of both. Then g's type learns the count, 4, and the host says g is known:
// the ask of chunk 5 leaves p's queue and p's offer of it goes, while chunk 1's stay.
func TestNodeGroupKnownDropsBeyond(t *testing.T) {
	r := newNodeRig(t, Config{AskOnOffer: true, Window: 200 * time.Millisecond}, func() Queue { return NewQueue(8, nil) }, "p")
	r.count = 0
	g := rigGroup(1)
	names := map[GroupID]string{g: "g"}
	r.frame("p", Have{Group: g, Bits: bitsOf(1, 5), Offer: true})
	if !r.n.offers.Offered("p", g, 1) || !r.n.offers.Offered("p", g, 5) {
		t.Fatal("p's offers of chunks 1 and 5 are not recorded")
	}
	r.count = 4
	r.n.GroupKnown(r.now, g)
	if !r.n.offers.Offered("p", g, 1) || r.n.offers.Offered("p", g, 5) {
		t.Errorf("p's offers after the count: of 1 %v, of 5 %v; want 1's only",
			r.n.offers.Offered("p", g, 1), r.n.offers.Offered("p", g, 5))
	}
	w := r.drain("p", names)
	if want := []string{"ask:g/1"}; !slices.Equal(w, want) {
		t.Errorf("written to p: %q, want %q", w, want)
	}
}

// TestNodeOpenDropsBeyond: as TestNodeGroupKnownDropsBeyond, but the count is learned with g's
// first chunk, chunk 2 from p, which opens g: the ask of chunk 5 leaves p's queue and p's offer of
// it goes (fill's drop_beyond at open_group).
func TestNodeOpenDropsBeyond(t *testing.T) {
	r := newNodeRig(t, Config{AskOnOffer: true, Window: 200 * time.Millisecond}, func() Queue { return NewQueue(8, nil) }, "p")
	r.count = 0
	g := rigGroup(1)
	r.frame("p", Have{Group: g, Bits: bitsOf(1, 5), Offer: true})
	r.count = 4
	r.frame("p", rigChunk(g, 2))
	if !r.n.offers.Offered("p", g, 1) || r.n.offers.Offered("p", g, 5) {
		t.Errorf("p's offers after the open: of 1 %v, of 5 %v; want 1's only",
			r.n.offers.Offered("p", g, 1), r.n.offers.Offered("p", g, 5))
	}
	if w := r.drain("p", map[GroupID]string{g: "g"}); slices.ContainsFunc(w, func(s string) bool { return strings.Contains(s, "ask:g/5") }) {
		t.Errorf("written to p: %q, want no ask of chunk 5", w)
	}
}

// TestNodeGateRetriesTiedGroup: p pushes chunks 0 and 1 of g while g's gate is shut. The node keeps
// chunk 0, and with its store for p full it ties p for chunk 1 without keeping it, so g has no
// offer. When g's shape is known, the release turns p's tie into an offer, and the node asks p for
// chunk 1: the ledger of every group the opening releases is retried (on_header_validated).
func TestNodeGateRetriesTiedGroup(t *testing.T) {
	cfg := askRigCfg()
	cfg.PendingPerPeer = 1
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "p")
	r.gateShut = true
	g := rigGroup(1)
	r.n.Known(r.now, g)
	c0, c1 := rigChunk(g, 0), rigChunk(g, 1)
	if adm, _ := r.n.Admit(r.now, r.n.ends["p"], c0, r.ChunkID(c0)); adm != AdmitKept {
		t.Fatalf("chunk 0 with its gate shut: %v, want kept", adm)
	}
	r.n.Admit(r.now, r.n.ends["p"], c1, r.ChunkID(c1))
	if r.n.pending.Has(r.ChunkID(c1)) || !r.n.ties.Tied("p", g, 1) || r.n.offers.Offered("p", g, 1) {
		t.Fatalf("chunk 1: kept %v, tied %v, offered %v; want tied only", r.n.pending.Has(r.ChunkID(c1)),
			r.n.ties.Tied("p", g, 1), r.n.offers.Offered("p", g, 1))
	}
	r.gateShut = false
	work := r.n.GroupKnown(r.now, g)
	for _, k := range work.Copies {
		if r.n.PreDeliver(r.now, k.Attempt, k.Chunk) {
			r.n.Delivered(r.now, k.Attempt, k.Chunk)
		}
	}
	r.n.FinishGate(r.now, work.Token)
	w := r.drain("p", map[GroupID]string{g: "g"})
	if !slices.Contains(w, "ask:g/1") {
		t.Errorf("written to p: %q, want the ask of chunk 1", w)
	}
}

// TestNodeHeaderDropsBeyond: p offers chunks 1 and 5 of a column g while g's header is unknown, so
// its count is too, and the node holds both offers back. The header gives g 4 cells: at its
// validation, the offer of chunk 5 goes before the gate opens (drop_beyond, as the gossipsub
// binding runs it first), and the node asks p for chunk 1 only.
func TestNodeHeaderDropsBeyond(t *testing.T) {
	cfg := askRigCfg()
	cfg.Duty, cfg.ForkDigest = DutyForward, [4]byte{1, 2, 3, 4}
	cfg.RelationParams = RelationParams{M: 1, FLo: 2, FHi: 3, DOut: 2, DOutFast: 2, DOutMax: 3, Symmetric: true}
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "p")
	r.n.cfg.Relations = true
	r.count, r.types, r.gateShut = 0, []TypeID{TypeColumn}, true
	r.frame("p", Join{ObjectType: TypeColumn, ForkDigest: cfg.ForkDigest, Interest: InterestAll, Duty: DutyForward,
		Colours: 1})
	r.drain("p", nil)
	root := [32]byte{1}
	g := NewGroupID(TypeColumn, root, 0)
	names := map[GroupID]string{g: "g"}
	r.frame("p", Have{Group: g, Bits: bitsOf(1, 5), Offer: true})
	if w := r.drain("p", names); len(w) != 0 {
		t.Fatalf("written to p with g's gate shut: %q, want nothing", w)
	}
	if !r.n.offers.Offered("p", g, 1) || !r.n.offers.Offered("p", g, 5) {
		t.Fatal("p's offers of chunks 1 and 5 are not recorded")
	}
	r.count, r.gateShut = 4, false
	r.n.FinishGate(r.now, r.n.HeaderValidated(r.now, root).Token)
	if w := r.drain("p", names); !slices.Equal(w, []string{"ask:g/1"}) {
		t.Errorf("written to p at the header: %q, want the ask of chunk 1 only", w)
	}
	if r.n.offers.Offered("p", g, 5) {
		t.Error("p's offer of chunk 5, beyond g's count, is still recorded")
	}
}

// TestNodeGroupKnownNothingMet: p offers chunks 0 and 1 of g, whose gate is open, in one frame. The
// frame's IHAVE allowance takes the ask of chunk 0 and holds chunk 1's back. Then g's shape is
// known: nothing met its gate shut, so nothing opens and no ledger is retried. The ask of chunk 1
// waits for the heartbeat, as in the gossipsub binding.
func TestNodeGroupKnownNothingMet(t *testing.T) {
	cfg := Config{AskOnOffer: true, IHaveLimits: true, MaxIHaveMessages: 10, MaxIHaveLength: 1,
		Window: 200 * time.Millisecond, Heartbeat: 700 * time.Millisecond}
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "p")
	g := rigGroup(1)
	names := map[GroupID]string{g: "g"}
	r.frame("p", Have{Group: g, Bits: bitsOf(0, 1), Offer: true})
	if w := r.drain("p", names); len(w) != 1 {
		t.Fatalf("written to p for the offer: %q, want one ask", w)
	}
	if work := r.n.GroupKnown(r.now, g); len(work.Copies) != 0 || work.Token != (GateToken{}) {
		t.Fatalf("GroupKnown on a gate nothing met: %+v, want no work", work)
	}
	if w := r.drain("p", names); len(w) != 0 {
		t.Errorf("written to p at GroupKnown: %q, want nothing before the heartbeat", w)
	}
}

// TestNodePublishAfterExpiry: g expired, and the host then submits a publication of it. The node
// publishes nothing: no chunk is held, no origin starts and nothing is written (publish: an expired
// group is not taken up again).
func TestNodePublishAfterExpiry(t *testing.T) {
	r := newNodeRig(t, Config{Paced: true}, func() Queue { return NewQueue(8, nil) }, "p")
	g := rigGroup(1)
	r.n.Known(r.now, g)
	r.n.Expire(r.now, g)
	r.n.Publish(r.now, PublishInput{Shards: []Chunk{rigChunk(g, 0), rigChunk(g, 1)}})
	if r.n.mine.Held(g, 0) || r.n.origin[g] != nil {
		t.Errorf("after publishing an expired group: held %v, origin %v; want neither", r.n.mine.Held(g, 0), r.n.origin[g])
	}
	if w := r.drain("p", nil); len(w) != 0 {
		t.Errorf("written to p: %q, want nothing", w)
	}
}

// TestNodeExpireForgetsIDs: the node stores chunk 0 of g, rejects chunk 1, and accepts a second copy
// of index 0 under another id, which it only acknowledges. At g's expiry all three ids go
// (seacast-lite.md §8.1: ids are kept per group), with the node's store and with the host's. Each
// later copy is then kept out by the tombstone, as before: nothing is sent for it.
func TestNodeExpireForgetsIDs(t *testing.T) {
	for _, hostStore := range []bool{false, true} {
		r := newNodeRig(t, Config{}, func() Queue { return NewQueue(8, nil) }, "p")
		if hostStore {
			r.n.store = mapStore{}
		}
		g := rigGroup(1)
		names := map[GroupID]string{g: "g"}
		r.n.Known(r.now, g)
		c0, c1, again := rigChunk(g, 0), rigChunk(g, 1), rigChunk(g, 0)
		again.Data = []byte("another copy of chunk 0")
		r.reject = func(c Chunk) bool { return c.Index == 1 }
		r.frame("p", c0, c1, again)
		r.drain("p", names)
		ids := map[string]string{"stored chunk 0": r.ChunkID(c0), "rejected chunk 1": r.ChunkID(c1),
			"chunk 0's other copy": r.ChunkID(again)}
		for name, id := range ids {
			if !r.n.isSeen(id) {
				t.Fatalf("host store %v: the id of %s is not seen before the expiry", hostStore, name)
			}
		}
		r.n.Expire(r.now, g)
		for name, id := range ids {
			if _, ok := r.n.ids[id]; ok {
				t.Errorf("host store %v: the id of %s stays after the expiry", hostStore, name)
			}
		}
		r.frame("p", c0, c1, again)
		if w := r.drain("p", names); len(w) != 0 {
			t.Errorf("host store %v: written to p for the later copies: %q, want nothing", hostStore, w)
		}
	}
}

// mapStore is a host's store that keeps what the node puts.
type mapStore map[chunkKey]Chunk

func (s mapStore) Put(g GroupID, i uint32, c Chunk) { s[chunkKey{g, i}] = c }
func (s mapStore) Get(g GroupID, i uint32) (Chunk, bool) {
	c, ok := s[chunkKey{g, i}]
	return c, ok
}
func (s mapStore) Drop(g GroupID) {
	for k := range s {
		if k.g == g {
			delete(s, k)
		}
	}
}

// TestNodeExpireKeepsIDStoredElsewhere: row 2's decode fails, so the row is INVALID. p's cell at
// index 3 of row 2 then fills column 3 only, since a fill stops at an INVALID group. When row 2
// expires, the cell's id stays, as column 3 still stores the cell: q's copy of it on column 3 is
// acknowledged as the copy of a stored id, with no level 1 again.
func TestNodeExpireKeepsIDStoredElsewhere(t *testing.T) {
	h := decodeRig(t, true)
	verifies := 0
	h.reject = func(Chunk) bool { verifies++; return false }
	key := testColumn().Key()
	row, col := NewGroupID(TypeRow, key, 2), NewGroupID(TypeColumn, key, 3)
	h.frame("p", rigCell(row, 0), rigCell(row, 1))
	h.finish(0, nil)
	if !h.n.invalid(row) {
		t.Fatal("row 2 isn't INVALID after its failed decode")
	}
	c := rigCell(row, 3)
	h.frame("p", c)
	if _, ok := h.n.chunk(col, 2); !ok {
		t.Fatal("column 3 doesn't store the cell")
	}
	h.drain("p", nil)
	h.drain("q", nil)
	h.n.Expire(h.now, row)
	if !h.n.ids[h.ChunkID(c)].stored {
		t.Error("the cell's id went with row 2, though column 3 stores the cell")
	}
	before := verifies
	h.frame("q", rigCell(col, 2))
	if verifies != before {
		t.Errorf("q's copy on column 3: level 1 ran %d times, want none", verifies-before)
	}
	if w := h.drain("q", map[GroupID]string{col: "c"}); !slices.Contains(w, "have:c[2]") {
		t.Errorf("written to q for its copy: %q, want the holding", w)
	}
}

// TestNodeKeptDroppedEvent: a copy of the host's pipeline kept at a shut gate, and gone with its
// group's expiry, is reported to the host under its id, once; a copy the opening hands back is not,
// nor one a frame brought, which the node kept for its own level 1.
func TestNodeKeptDroppedEvent(t *testing.T) {
	cfg := askRigCfg()
	cfg.PendingPerPeer = 4
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "p")
	r.gateShut = true
	g, h := rigGroup(1), rigGroup(2)
	r.n.Known(r.now, g)
	r.n.Known(r.now, h)
	c0, d0 := rigChunk(g, 0), rigChunk(h, 0)
	for _, c := range []Chunk{c0, d0} {
		if adm, _ := r.n.Admit(r.now, r.n.ends["p"], c, r.ChunkID(c)); adm != AdmitKept {
			t.Fatalf("chunk %v with its gate shut: %v, want kept", c.Group, adm)
		}
	}
	c1 := rigChunk(g, 1)
	r.frame("p", c1)
	if !r.n.pending.Has(r.ChunkID(c1)) {
		t.Fatal("chunk 1 of the frame with its gate shut: not kept")
	}
	dropped := func() []string {
		var ids []string
		for _, e := range r.events {
			if e.Kind == EventKeptDropped {
				ids = append(ids, e.ID)
			}
		}
		return ids
	}
	r.n.Expire(r.now, g)
	if got := dropped(); len(got) != 1 || got[0] != r.ChunkID(c0) {
		t.Fatalf("kept copies dropped at g's expiry: %q, want %q", got, r.ChunkID(c0))
	}
	r.n.Expire(r.now, g)
	r.n.Heartbeat(r.now, BeatLimits)
	if got := dropped(); len(got) != 1 {
		t.Fatalf("kept copies dropped after a second expiry and a heartbeat: %q, want one", got)
	}
	r.gateShut = false
	if work := r.n.GroupKnown(r.now, h); len(work.Copies) != 1 {
		t.Fatalf("h's opening hands back %d copies, want 1", len(work.Copies))
	}
	r.n.Expire(r.now, h)
	if got := dropped(); len(got) != 1 {
		t.Errorf("kept copies dropped after h's opening and expiry: %q, want only g's", got)
	}
}
