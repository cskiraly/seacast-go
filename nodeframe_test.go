package seacast

import (
	"strings"
	"testing"

	"github.com/cskiraly/seacast-go/wire"
)

// The node's frame against seacast.md §4's on_frame: the relations' handlers in its order and behind
// §4.1's joined, and a holding that reaches the writer only as on_holding accepts it.

func relRigCfg() Config {
	params := RelationParams{M: 1, FLo: 2, FHi: 3, DOut: 2, DOutFast: 2, DOutMax: 3, Symmetric: true}
	return Config{Duty: DutyForward, RelationParams: params, ForkDigest: [4]byte{1, 2, 3, 4}}
}

func theirJoin(cfg Config) Join {
	return Join{ObjectType: TypePayload, ForkDigest: cfg.ForkDigest, Interest: InterestAll, Duty: DutyForward, Colours: 1}
}

// owedRelations describes the relations the writer owes p, in order.
func (r *nodeRig) owedRelations(p string) string {
	var parts []string
	for _, it := range r.n.w.ends[r.n.ends[p]].owedRelations {
		parts = append(parts, describe(Entry{Items: []EntryItem{it}}))
	}
	return strings.Join(parts, " ")
}

// TestNodeGraftWhileJoinOwed: a GRAFT that comes while our JOIN is owed finds the link unjoined
// (§4.1's joined: ours queued, not owed). It opens nothing and owes no answer.
func TestNodeGraftWhileJoinOwed(t *testing.T) {
	q := NewQueue(1, nil)
	q.Push(Entry{ID: 100, Lane: LaneNormal, Items: []EntryItem{filler(100)}})
	cfg := relRigCfg()
	r := newNodeRig(t, cfg, func() Queue { return q }, "p")
	r.n.cfg.Relations = true // the link came up before the node ran its relations: its JOIN is an answer
	r.frame("p", theirJoin(cfg))
	if got := r.owedRelations("p"); got != "join" {
		t.Fatalf("owed %q, want our JOIN", got)
	}
	r.frame("p", Graft{ObjectType: TypePayload, Direction: DirectionBoth})
	if got := r.owedRelations("p"); got != "join" || r.n.rel.lookup("p", TypePayload).pushIn.has(0, 0) {
		t.Fatalf("after a GRAFT on the unjoined link: owed %q, relation held %v; want our JOIN alone, none",
			got, r.n.rel.lookup("p", TypePayload).pushIn.has(0, 0))
	}
}

// TestNodePruneThenGraft: a frame with a PRUNE and then a GRAFT of the same relation runs the
// GRAFT first and the PRUNE after it (§4's on_frame), so the relation ends closed.
func TestNodePruneThenGraft(t *testing.T) {
	cfg := relRigCfg()
	cfg.Relations = true
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(16, nil) }, "p")
	r.frame("p", theirJoin(cfg))
	if !r.n.joined("p", TypePayload) {
		t.Fatal("not joined")
	}
	r.frame("p", Prune{ObjectType: TypePayload, Direction: DirectionBoth}, Graft{ObjectType: TypePayload, Direction: DirectionBoth})
	if r.n.rel.lookup("p", TypePayload).pushIn.has(0, 0) {
		t.Fatal("the relation is open after a frame's PRUNE")
	}
}

// TestNodeHoldingToWriter: an invalid holding reaches the writer not at all, and a holding of an
// index the peer held already releases the room of a copy written to it since (§4.3's on_holding,
// without cancel).
func TestNodeHoldingToWriter(t *testing.T) {
	g := rigGroup(1)
	t.Run("invalid", func(t *testing.T) {
		r := newNodeRig(t, Config{}, func() Queue { return NewQueue(8, nil) }, "p")
		r.n.Known(r.now, g)
		r.frame("p", Have{Group: g, Bits: bitsOf(9)}) // the group has 8 indices
		if len(r.events) == 0 || r.n.w.peerHas[r.n.ends["p"]].has(g, 9) {
			t.Fatalf("events %v; the writer counts index 9 as p's: %v", r.events, r.n.w.peerHas[r.n.ends["p"]].has(g, 9))
		}
	})
	t.Run("again", func(t *testing.T) {
		price := func(End, Entry) int { return 500 }
		r := newNodeRig(t, Config{}, func() Queue { return NewQueue(8, price) }, "p")
		r.n.Known(r.now, g)
		r.frame("p", Have{Group: g, Bits: bitsOf(1)})
		r.n.push("p", rigChunk(g, 1))
		b, ok := r.pop("p")
		if !ok || !strings.HasSuffix(describe(b.Entry), "/1") {
			t.Fatalf("the push's pop %q %v", describe(b.Entry), ok)
		}
		r.done("p", b)
		room := r.n.w.room.(*byteRoom)
		if len(room.flights) != 1 {
			t.Fatalf("flights %d after the write, want 1", len(room.flights))
		}
		r.frame("p", Have{Group: g, Bits: bitsOf(1)})
		if len(room.flights) != 0 {
			t.Fatalf("flights %d after p's holding names the copy's index again, want 0", len(room.flights))
		}
	})
}

// projStore holds one chunk under several cells, as a store of projections does.
type projStore struct {
	c     Chunk
	cells map[chunkKey]bool
}

func (s projStore) Put(GroupID, uint32, Chunk) {}
func (s projStore) Get(g GroupID, i uint32) (Chunk, bool) {
	if s.cells[chunkKey{g, i}] {
		return s.c, true
	}
	return Chunk{}, false
}
func (s projStore) Drop(GroupID) {}

// TestNodeFrameAnswersAnIDOnce: two indices a frame's WANTs ask that resolve to one chunk are
// answered once, and counted once (seacast.md §4.5: an id is answered once a frame).
func TestNodeFrameAnswersAnIDOnce(t *testing.T) {
	g, h := rigGroup(1), rigGroup(2)
	c := rigChunk(g, 0)
	r := newNodeRig(t, Config{}, func() Queue { return NewQueue(8, nil) }, "B")
	r.n.store = projStore{c, map[chunkKey]bool{{g, 0}: true, {h, 0}: true}}
	r.n.Known(r.now, g)
	r.n.Known(r.now, h)
	r.frame("B", Want{Group: g, Bits: bitsOf(0)}, Want{Group: h, Bits: bitsOf(0)})
	got := r.drain("B", map[GroupID]string{g: "g", h: "h"})
	served := r.n.served.Of(g, "B") + r.n.served.Of(h, "B")
	if len(got) != 1 || served != 1 {
		t.Fatalf("written %q, served %d: want one answer, counted once", got, served)
	}
}

// twinStore holds copies of cells, each under its own cell.
type twinStore map[chunkKey]Chunk

func (s twinStore) Put(GroupID, uint32, Chunk) {}
func (s twinStore) Get(g GroupID, i uint32) (Chunk, bool) {
	c, ok := s[chunkKey{g, i}]
	return c, ok
}
func (s twinStore) Drop(GroupID) {}

// TestNodeFrameAnswersTwinsOnce: the node holds a cell twice, in its row and in its column. The
// two copies are one id (ChunkID), so a frame that asks for the cell in both is answered once, and
// counted once (seacast.md §4.5: an id is answered once a frame).
func TestNodeFrameAnswersTwinsOnce(t *testing.T) {
	root := key(5)
	row, col := NewGroupID(TypeRow, root, 3), NewGroupID(TypeColumn, root, 7)
	inRow, inCol := cell(row, 7, nil), cell(col, 3, nil)
	if a, b := r0ID(t, inRow), r0ID(t, inCol); a != b {
		t.Fatal("the twins have two ids")
	}
	cfg := Config{Duty: DutyForward, RelationParams: RelationParams{M: 1, FLo: 2, FHi: 3, DOut: 2, DOutFast: 2,
		DOutMax: 3, Symmetric: true}, ForkDigest: [4]byte{1, 2, 3, 4}}
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(16, nil) }, "B")
	r.n.cfg.Relations = true
	r.count, r.types = 8, []TypeID{TypeRow, TypeColumn}
	r.n.store = twinStore{{row, 7}: inRow, {col, 3}: inCol}
	join := Join{ForkDigest: cfg.ForkDigest, Interest: InterestAll, Duty: DutyForward, Colours: 1}
	jr, jc := join, join
	jr.ObjectType, jc.ObjectType = TypeRow, TypeColumn
	r.frame("B", jr, jc)
	if !r.n.joined("B", TypeRow) || !r.n.joined("B", TypeColumn) {
		t.Fatal("B's link is not joined for rows and columns")
	}
	r.n.Known(r.now, row)
	r.n.Known(r.now, col)
	r.frame("B", Want{Group: row, Bits: bitsOf(7)}, Want{Group: col, Bits: bitsOf(3)})
	got := strings.Join(r.drain("B", map[GroupID]string{row: "row", col: "col"}), " | ")
	served := r.n.served.Of(row, "B") + r.n.served.Of(col, "B")
	if strings.Count(got, ":answer") != 1 || served != 1 {
		t.Fatalf("written %q, served %d: want one answer, counted once", got, served)
	}
}

func r0ID(t *testing.T, c Chunk) string {
	id, err := wire.ChunkID(c)
	if err != nil {
		t.Fatal(err)
	}
	return id
}
