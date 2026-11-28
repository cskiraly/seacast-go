package seacast

import (
	"slices"
	"strings"
	"testing"
	"time"
)

// relateColumns gives r's node relations on the column type, as TestForkTraceKeptResumed's, and
// takes each of peers' JOIN to it: their WANTs of a column are answered.
func relateColumns(r *nodeRig, peers ...string) {
	r.n.cfg.ForkDigest = [4]byte{1, 2, 3, 4}
	r.n.cfg.RelationParams = RelationParams{M: 1, FLo: 2, FHi: 3, DOut: 2, DOutFast: 2, DOutMax: 3, Symmetric: true}
	r.n.cfg.Relations = true
	for _, p := range peers {
		r.frame(p, Join{ObjectType: TypeColumn, ForkDigest: r.n.cfg.ForkDigest, Interest: InterestAll,
			Duty: DutyForward, Colours: 1})
		r.drain(p, nil)
	}
}

// TestNodeRebuiltCopyForwarded: column 3 decodes from cells 0 and 1, and the node rebuilds cells 2
// and 3 without recording their ids. Then p pushes cell 2: it is not a duplicate, so it is
// validated, acknowledged, and forwarded on the column, where the node's duty is FORWARD: q is
// pushed it (seacast.md §4.6, decode_group stores without mark_seen).
func TestNodeRebuiltCopyForwarded(t *testing.T) {
	h := decodeRig(t, false)
	gc := testColumn()
	names := map[GroupID]string{gc: "c"}
	h.frame("p", rigCell(gc, 0), rigCell(gc, 1))
	h.finish(0, "column 3")
	h.drain("p", names)
	h.drain("q", names)
	c := rigCell(gc, 2)
	if h.n.isSeen(h.ChunkID(c)) {
		t.Fatal("the rebuilt cell 2's id is seen")
	}
	h.frame("p", c)
	if w := h.drain("q", names); !slices.Contains(w, "c/2") {
		t.Errorf("written to q after p's copy of the rebuilt cell 2: %q, want its push", w)
	}
}

// TestNodeDecodeClaims: column 3 holds cells 0 and 1 at K = 2 and decodes. While it decodes, its
// holding claims claim_all and complete; once the decode is done, the holding names all four
// cells, the rebuilt ones too (holding_of, as the gossipsub binding sets its claims).
func TestNodeDecodeClaims(t *testing.T) {
	h := decodeRig(t, false)
	gc := testColumn()
	h.frame("p", rigCell(gc, 0), rigCell(gc, 1))
	if hv := h.n.holding(gc); !hv.ClaimAll || !hv.Complete {
		t.Errorf("the holding while the column decodes: %+v, want claim_all and complete", hv)
	}
	h.finish(0, "column 3")
	hv := h.n.holding(gc)
	if !hv.ClaimAll || !hv.Complete || hv.Bits.Count() != 4 {
		t.Errorf("the holding after the decode: %+v, want all four cells, claim_all and complete", hv)
	}
}

// TestNodeFailedDecodeNotServed: column 3's decode fails, and the node drops the column. q's WANT
// of cell 0, which the node stored, is not answered: resolve returns nothing for a group the node
// dropped. Cell 2, which comes after, fills row 2, where the node's duty is FORWARD, but the
// dropped column does not go back into the gossip's history (seacast.md §4.4). The control is the
// same scene with a decode that succeeds: the WANT is answered.
func TestNodeFailedDecodeNotServed(t *testing.T) {
	for _, fail := range []bool{false, true} {
		h := decodeRig(t, fail)
		h.n.cfg.Gossip, h.n.cfg.Heartbeat = true, time.Second
		h.n.cfg.Duties[TypeRow] = DutyForward
		relateColumns(h.nodeRig, "q")
		gc := testColumn()
		names := map[GroupID]string{gc: "c"}
		h.frame("p", rigCell(gc, 0), rigCell(gc, 1))
		h.finish(0, nil)
		if s := h.n.m.Lookup(gc); (s != nil && s.State == Invalid) != fail {
			t.Fatalf("decode failing %v: the column's state %+v", fail, s)
		}
		h.drain("q", names)
		h.frame("q", Want{Group: gc, Bits: bitsOf(0)})
		w := h.drain("q", names)
		if answered := slices.ContainsFunc(w, func(s string) bool { return strings.HasPrefix(s, "c/0") }); answered == fail {
			t.Errorf("decode failing %v: written to q for its WANT of cell 0: %q, answered %v, want %v", fail, w,
				answered, !fail)
		}
		if !fail {
			continue
		}
		h.frame("p", rigCell(gc, 2))
		for _, gb := range h.n.history.Gossip() {
			if gb.Group == gc {
				t.Errorf("the gossip's history names the dropped column: %+v", gb)
			}
		}
	}
}

// TestNodeLateDecodeSettled: the node holds chunks 0 and 1 of g, and p's holding names 2 and 3.
// The subnet holds the group whole by their holdings (known_in_scope), so a later duty has nothing
// to rebuild; with p's holding at 2 alone it would.
func TestNodeLateDecodeSettled(t *testing.T) {
	r := newNodeRig(t, Config{}, func() Queue { return NewQueue(8, nil) }, "p")
	r.count = 4
	g := rigGroup(1)
	r.n.claim(g, 0)
	r.n.claim(g, 1)
	env := nodeEnv[string]{r.n}
	r.frame("p", Have{Group: g, Bits: bitsOf(2)})
	if env.SettleByClaims(g) {
		t.Error("settled with index 3 held by no one")
	}
	r.frame("p", Have{Group: g, Bits: bitsOf(2, 3)})
	if !env.SettleByClaims(g) {
		t.Error("not settled with every index held by the node or p")
	}
}

// TestNodePublishNoDecode: the node publishes the four cells of column 3, a type that decodes at K.
// The column is complete at once, its pull stopped, and the node starts no decode of it and hands
// the host no object (seacast.md's publish).
func TestNodePublishNoDecode(t *testing.T) {
	h := decodeRig(t, false)
	gc := testColumn()
	var shards []Chunk
	for i := range uint32(4) {
		shards = append(shards, rigCell(gc, i))
	}
	h.n.Publish(h.now, PublishInput{Shards: shards})
	if len(h.jobs) != 0 {
		t.Errorf("decode jobs after the publish: %d, want none", len(h.jobs))
	}
	if s := h.n.m.Lookup(gc); s == nil || s.State != Complete || !s.StopPull {
		t.Errorf("the column after the publish: %+v, want complete with its pull stopped", s)
	}
	if got := h.decodedEvents(gc); len(got) != 0 {
		t.Errorf("objects handed to the host: %v, want none", got)
	}
}
