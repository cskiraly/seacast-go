package seacast

import (
	"testing"
)

// TestNodeAsked: with KeepAsked, Asked holds from the queueing of an ask until its group expires,
// across the ask's write and its report, for that peer and index only.
func TestNodeAsked(t *testing.T) {
	g := rigGroup(1)
	cfg := askRigCfg()
	cfg.KeepAsked = true
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "B", "C")
	r.n.Known(r.now, g)
	if r.n.Asked("B", g, 0) {
		t.Fatal("asked before any ask")
	}
	r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
	if !r.n.Asked("B", g, 0) {
		t.Fatal("not asked once the ask is queued")
	}
	b, ok := r.pop("B")
	if !ok || describe(b.Entry) != "ask:"+string(g)+"/0" {
		t.Fatalf("the ask's pop %q %v", describe(b.Entry), ok)
	}
	b, _ = r.n.w.Finalize(r.refs["B"], b)
	r.n.w.Done(r.refs["B"], b, WriteOK, r.now)
	r.written()
	if !r.n.Asked("B", g, 0) {
		t.Fatal("not asked once the ask's write is reported")
	}
	if r.n.Asked("C", g, 0) || r.n.Asked("B", g, 1) {
		t.Fatalf("asked of C %v, asked of index 1 %v", r.n.Asked("C", g, 0), r.n.Asked("B", g, 1))
	}
	r.n.Expire(r.now, g)
	if r.n.Asked("B", g, 0) {
		t.Fatal("still asked once the group expired")
	}
}

// TestNodeAskedFailedWrite: an ask whose write failed still counts as asked: the record is kept from
// the queueing, whatever the write's fate.
func TestNodeAskedFailedWrite(t *testing.T) {
	g := rigGroup(1)
	cfg := askRigCfg()
	cfg.KeepAsked = true
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "B")
	r.n.Known(r.now, g)
	r.frame("B", Have{Group: g, Bits: bitsOf(0), Offer: true})
	b, ok := r.pop("B")
	if !ok || describe(b.Entry) != "ask:"+string(g)+"/0" {
		t.Fatalf("the ask's pop %q %v", describe(b.Entry), ok)
	}
	b, _ = r.n.w.Finalize(r.refs["B"], b)
	r.n.w.Done(r.refs["B"], b, WriteFailed, r.now)
	r.written()
	if r.n.outstanding("B", g, 0) {
		t.Fatal("the failed ask still outstanding: the write's failure not taken")
	}
	if !r.n.Asked("B", g, 0) {
		t.Fatal("not asked once the ask's write failed")
	}
}
