package seacast

import (
	"fmt"
	"iter"
	"slices"
	"testing"
)

// reverseScheduler records the pushes added and yields them in reverse order.
type reverseScheduler struct {
	ends    []End
	entries []Entry
}

func (s *reverseScheduler) Add(end End, _ string, e Entry) {
	s.ends, s.entries = append(s.ends, end), append(s.entries, e)
}

func (s *reverseScheduler) All() iter.Seq2[End, Entry] {
	return func(yield func(End, Entry) bool) {
		for k := len(s.entries) - 1; k >= 0; k-- {
			if !yield(s.ends[k], s.entries[k]) {
				return
			}
		}
	}
}

// pushLog is a queue that records, for each push of an entry with a chunk, the peer, the lead
// holding the entry carries before its chunk (if any) and the chunk's index.
type pushLog struct {
	Queue
	peer string
	log  *[]string
}

func (q *pushLog) Push(e Entry) PushResult {
	res := q.Queue.Push(e)
	if c := e.chunkItem(); c >= 0 {
		ch, _ := e.Items[c].chunk()
		lead := "-"
		if c > 0 {
			if h, ok := e.Items[0].Msg.(Have); ok {
				lead = fmt.Sprint(h.Bits.Indices())
			}
		}
		*q.log = append(*q.log, fmt.Sprintf("%s lead %s chunk %d stored %v", q.peer, lead, ch.Index, res.Stored))
	}
	return res
}

// TestPublishScheduler is a paced publish to B and C through a scheduler that yields the pushes in
// reverse: the pushes added are the ones a publish without a scheduler sends, in its order; they go
// to the writer in reverse; each peer's first entry carries its lead before its chunk, naming that
// chunk; a peer whose queue refuses everything isn't counted; and the record of what was pushed
// holds what each queue took.
func TestPublishScheduler(t *testing.T) {
	g := rigGroup(1)
	cfg := Config{Paced: true, SourceR: 2}
	shards := func() []Chunk {
		var cs []Chunk
		for i := range uint32(4) {
			cs = append(cs, rigChunk(g, i))
		}
		return cs
	}
	rig := func(capC int, log *[]string) *nodeRig {
		r := newNodeRig(t, cfg, nil)
		for _, p := range []string{"B", "C"} {
			capacity := 8
			if p == "C" {
				capacity = capC
			}
			r.refs[p] = r.n.AttachQueue(r.now, r.n.LinkUp(r.now, p, ConnUnknown, nil).End(),
				&pushLog{Queue: NewQueue(capacity, nil), peer: p, log: log})
		}
		return r
	}

	var plain []string // without a scheduler: SourcePlan's pushes, in its order
	pr := rig(8, &plain)
	if res := pr.n.Publish(pr.now, PublishInput{Shards: shards()}); res.PeersAdmitted != 2 {
		t.Fatalf("without a scheduler: %d peers admitted, want 2", res.PeersAdmitted)
	}

	var log []string
	r := rig(8, &log)
	s := &reverseScheduler{}
	res := r.n.Publish(r.now, PublishInput{Shards: shards(), Scheduler: s})
	var added []string
	for k, e := range s.entries {
		c, _ := e.Items[0].chunk()
		added = append(added, fmt.Sprintf("%s %d", r.n.endPeer[s.ends[k]], c.Index))
	}
	var planned []string
	for _, l := range plain {
		var p, lead string
		var i uint32
		var stored bool
		if _, err := fmt.Sscanf(l, "%s lead %s chunk %d stored %v", &p, &lead, &i, &stored); err != nil {
			t.Fatalf("%q: %v", l, err)
		}
		planned = append(planned, fmt.Sprintf("%s %d", p, i))
	}
	if !slices.Equal(added, planned) {
		t.Fatalf("pushes added %v, want SourcePlan's %v", added, planned)
	}
	if len(log) != len(added) {
		t.Fatalf("%d pushes sent, %d added: %v", len(log), len(added), log)
	}
	t.Logf("pushes sent: %v", log)
	count := map[string]int{}
	for _, a := range added {
		count[a[:1]]++
	}
	if count["B"] < 2 || count["C"] < 2 {
		t.Fatalf("the scene: pushes per peer %v, want two or more each, so that a later push is checked", count)
	}
	led := map[string]bool{}
	for k, l := range log {
		var p, lead string
		var i uint32
		var stored bool
		if _, err := fmt.Sscanf(l, "%s lead %s chunk %d stored %v", &p, &lead, &i, &stored); err != nil {
			t.Fatalf("%q: %v", l, err)
		}
		if want := added[len(added)-1-k]; fmt.Sprintf("%s %d", p, i) != want {
			t.Fatalf("push %d sent %q, want %q (the scheduler's reverse order): %v", k, l, want, log)
		}
		switch {
		case !led[p] && lead != fmt.Sprint([]uint32{i}):
			t.Fatalf("%s's first push %q: its lead names %s, want [%d]", p, l, lead, i)
		case led[p] && lead != "-":
			t.Fatalf("%s's later push %q carries a lead", p, l)
		}
		led[p] = true
	}
	if res.PeersAdmitted != 2 {
		t.Fatalf("%d peers admitted, want 2", res.PeersAdmitted)
	}
	pushed := func(r *nodeRig, p string) []uint32 {
		if e := r.n.pushed.Of(p, g); e != nil {
			return e.Bits.Indices()
		}
		return nil
	}
	if b, c := pushed(r, "B"), pushed(r, "C"); len(b) != 4 || len(c) != 4 {
		t.Fatalf("recorded as pushed: B %v, C %v; want every chunk to each", b, c)
	}

	var refused []string
	rr := rig(0, &refused)
	if res := rr.n.Publish(rr.now, PublishInput{Shards: shards(), Scheduler: &reverseScheduler{}}); res.PeersAdmitted != 1 {
		t.Fatalf("C's queue refusing everything: %d peers admitted, want 1: %v", res.PeersAdmitted, refused)
	}
	if b, c := pushed(rr, "B"), pushed(rr, "C"); len(b) != 4 || len(c) != 0 {
		t.Fatalf("C's queue refusing everything: recorded as pushed B %v, C %v; want every chunk to B, none to C", b, c)
	}
}

// TestPublishSchedulerCells: the node publishes column 3's four cells through a scheduler, to B and
// to C, whose queue refuses everything. Each cell is recorded as pushed to B under the column and
// under its row (R4), nothing to C under either, and only B is counted.
func TestPublishSchedulerCells(t *testing.T) {
	cfg := Config{Duties: map[TypeID]Duty{TypeColumn: DutyForward, TypeRow: DutyNone}, RNode: 2}
	r := newNodeRig(t, cfg, nil)
	r.types, r.cells, r.count, r.threshold = []TypeID{TypeColumn, TypeRow}, true, 4, 1
	for p, capacity := range map[string]int{"B": 16, "C": 0} {
		r.refs[p] = r.n.AttachQueue(r.now, r.n.LinkUp(r.now, p, ConnUnknown, nil).End(), NewQueue(capacity, nil))
	}
	var key [32]byte
	key[0] = 7
	gc := NewGroupID(TypeColumn, key, 3)
	var cells []Chunk
	for i := range uint32(4) {
		cells = append(cells, rigCell(gc, i))
	}
	res := r.n.Publish(r.now, PublishInput{Shards: cells, Scheduler: &reverseScheduler{}})
	has := func(p string, x Projection) bool {
		e := r.n.pushed.Of(p, x.Group)
		return e != nil && e.Bits.Has(x.Index)
	}
	for j := range uint16(4) {
		i := uint32(j)
		for _, x := range []Projection{{gc, i}, {NewGroupID(TypeRow, key, j), 3}} {
			if !has("B", x) {
				t.Errorf("B's push of chunk %d of %x is not recorded", x.Index, x.Group.Type())
			}
			if has("C", x) {
				t.Errorf("C's refused push of chunk %d of %x is recorded", x.Index, x.Group.Type())
			}
		}
	}
	if res.PeersAdmitted != 1 {
		t.Errorf("%d peers admitted, want 1 (B)", res.PeersAdmitted)
	}
}
