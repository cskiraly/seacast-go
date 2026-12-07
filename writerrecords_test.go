package seacast

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// The writer's records of what it pushed and probed, against the pops and discards that change them.

// TestWriterProjectionSurvivingPush: a projected push with another push of the chunk still queued is
// not unpushed: the offer of the chunk is owed once, when the last copy is projected.
func TestWriterProjectionSurvivingPush(t *testing.T) {
	const g = GroupID("g")
	r := newWriterRig(t, wideRoom, WriterConfig{Project: true, Need: func(GroupID) int { return 2 }})
	e, q := r.end(1, NewQueue(4, nil))
	r.w.notePeerHas(e, g, bitsOf(5, 6)) // the peer reaches g's threshold without index 1
	r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{pushOf(1, g, 1), {ID: 2, Msg: Graft{}}}})
	r.w.Enqueue(e, Entry{ID: 2, Items: []EntryItem{pushOf(3, g, 1)}})
	var order []string
	for {
		b, ok := r.poll(q)
		if !ok {
			break
		}
		order = append(order, describe(b.Entry))
	}
	if got := strings.Join(order, " | "); got != "graft | offer:g[1]" {
		t.Fatalf("written %q", got)
	}
}

// TestWriterDiscardUnpushes: a push that discard_queued takes out of the queue is no longer pushed.
func TestWriterDiscardUnpushes(t *testing.T) {
	const g = GroupID("g")
	r := newWriterRig(t, wideRoom, WriterConfig{})
	e, _ := r.end(1, NewQueue(4, nil))
	r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{pushOf(1, g, 1)}})
	r.w.discardQueued(g, false)
	if r.w.pushedTo(e, g, 1) {
		t.Fatal("a push discarded unwritten is still recorded as pushed")
	}
}

// TestWriterLiveProbes: a probe is live in a successful write's report only while unsettled at the
// write; a failed report names no live probe.
func TestWriterLiveProbes(t *testing.T) {
	const g = GroupID("g")
	probe := func(id ItemID, i uint32) EntryItem {
		it := askOf(id, g, i)
		it.Ask.Ask.Flags.Probe = true
		return it
	}
	live := func(rep Report) []uint32 {
		var out []uint32
		rep.LiveProbes(func(a AskItem) { out = append(out, a.Ask.Cell.Index) })
		return out
	}
	r := newWriterRig(t, wideRoom, WriterConfig{})
	e, q := r.end(1, NewQueue(4, nil))
	r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{probe(1, 1), probe(2, 2)}})
	b, ok, err := r.w.Poll(q)
	if !ok || err != nil {
		t.Fatal("the probes' pop")
	}
	b, _ = r.w.Finalize(q, b)
	r.w.settleProbe(e, g, 2) // settled after Finalize, before the write ends
	r.w.Done(q, b, WriteOK, r.now)
	if got := live(r.reports[len(r.reports)-1]); len(got) != 1 || got[0] != 1 {
		t.Fatalf("live probes of the write: %v, want [1]", got)
	}
	r.w.Enqueue(e, Entry{ID: 2, Items: []EntryItem{probe(3, 3)}})
	b, _, _ = r.w.Poll(q)
	r.w.settleProbe(e, g, 3) // settled before Finalize: taken out, reported failed
	r.w.Finalize(q, b)
	if rep := r.reports[len(r.reports)-1]; rep.Kind != ReportFailed || len(live(rep)) != 0 {
		t.Fatalf("the dropped probe's report: %v, live %v", rep.Kind, live(rep))
	}
}

// TestWriterDropQueuedAsks: at a group's completion the node's asks of it leave every queue, but a
// probe's; the host's asks stay, and an entry keeps what else it carries. The asks taken are
// returned with their ends.
func TestWriterDropQueuedAsks(t *testing.T) {
	const g, h = GroupID("g"), GroupID("h")
	probe := askOf(3, g, 2)
	probe.Ask.Ask.Flags.Probe = true
	stock := EntryItem{ID: 4, Ask: &AskItem{Item: 4, Ask: WireAsk{WireID: "m", Stock: true, Cell: Projection{Group: g, Index: 3}}}}
	queued := func(q Queue) string {
		q.Lock()
		defer q.Unlock()
		var parts []string
		for _, l := range [...]Lane{LaneUrgent, LaneNormal} {
			for k := range q.Len(l) {
				parts = append(parts, describe(q.At(l, k)))
			}
		}
		return strings.Join(parts, " | ")
	}
	r := newWriterRig(t, wideRoom, WriterConfig{})
	q1, q2 := NewQueue(8, nil), NewQueue(8, nil)
	e1, _ := r.end(1, q1)
	e2, _ := r.end(2, q2)
	r.w.Enqueue(e1, Entry{ID: 1, Items: []EntryItem{askOf(1, g, 0), askOf(2, h, 0)}})
	r.w.Enqueue(e1, Entry{ID: 2, Items: []EntryItem{probe, stock}})
	r.w.Enqueue(e2, Entry{ID: 3, Items: []EntryItem{askOf(5, g, 1)}})
	taken := map[ItemID]End{}
	for _, d := range r.w.dropQueuedAsks(g) {
		taken[d.ask.Item] = d.end
	}
	if got, want := queued(q1), "ask:h/0 | ask:g/2 ask:g/3"; got != want {
		t.Errorf("queued to 1: %q, want %q", got, want)
	}
	if got := queued(q2); got != "" {
		t.Errorf("queued to 2: %q, want nothing", got)
	}
	if len(taken) != 2 || taken[1] != e1 || taken[5] != e2 {
		t.Errorf("asks taken: %v", taken)
	}
}

// stockWire is a test host's own part: the stock ids it asks.
type stockWire []string

// TestWriterDropStockAsks: the host drops the asks of a stock message still queued to a peer, as when
// it drops the offer they answered. Each stock ask of the id leaves with its item, and the host's own
// parts lose the id's asks through its strip; an item left with nothing goes, and an entry left with
// no item. The node's own ask by the same id stays, as does what else an entry carries, and another
// peer's queue.
func TestWriterDropStockAsks(t *testing.T) {
	const g = GroupID("g")
	stock := func(id ItemID, wid string) EntryItem {
		return EntryItem{ID: id, Ask: &AskItem{Item: id, Ask: WireAsk{WireID: wid, Stock: true}, Purpose: AskOnOffer}}
	}
	own := askOf(5, g, 0)
	own.Ask.Ask.WireID, own.Ask.Ask.ByIndex = "m", false // the node's ask by the chunk's id
	strip := func(w any) (any, int) {
		ids, ok := w.(stockWire)
		if !ok {
			return w, 0
		}
		var rest stockWire
		for _, id := range ids {
			if id != "m" {
				rest = append(rest, id)
			}
		}
		if len(rest) == len(ids) {
			return w, 0
		}
		if len(rest) == 0 {
			return nil, len(ids)
		}
		return rest, len(ids) - len(rest)
	}
	queued := func(q Queue) string {
		q.Lock()
		defer q.Unlock()
		var entries []string
		for _, l := range [...]Lane{LaneUrgent, LaneNormal} {
			for k := range q.Len(l) {
				var parts []string
				for _, it := range q.At(l, k).Items {
					switch {
					case it.Ask != nil && it.Ask.Ask.Stock:
						parts = append(parts, "stock:"+it.Ask.Ask.WireID)
					case it.Wire != nil:
						parts = append(parts, fmt.Sprintf("wire:%v", it.Wire))
					default:
						parts = append(parts, describe(Entry{Items: []EntryItem{it}}))
					}
				}
				entries = append(entries, strings.Join(parts, " "))
			}
		}
		return strings.Join(entries, " | ")
	}
	fill := func(r *writerRig, e1, e2 End) {
		r.w.Enqueue(e1, Entry{ID: 1, Items: []EntryItem{stock(1, "m"), stock(2, "o")}})
		r.w.Enqueue(e1, Entry{ID: 2, Items: []EntryItem{{ID: 3, Wire: stockWire{"m", "o"}}}})
		r.w.Enqueue(e1, Entry{ID: 3, Items: []EntryItem{{ID: 4, Wire: stockWire{"m"}}}})
		r.w.Enqueue(e1, Entry{ID: 4, Items: []EntryItem{own, pushOf(6, g, 1)}})
		r.w.Enqueue(e2, Entry{ID: 5, Items: []EntryItem{stock(7, "m")}})
	}

	r := newWriterRig(t, wideRoom, WriterConfig{})
	q1, q2 := NewQueue(8, nil), NewQueue(8, nil)
	e1, _ := r.end(1, q1)
	e2, _ := r.end(2, q2)
	fill(r, e1, e2)
	if n := r.w.DropStockAsks(e1, "m", strip); n != 3 {
		t.Errorf("asks taken: %d, want 3", n)
	}
	if got, want := queued(q1), "stock:o | wire:[o] | ask:g/0 g/1"; got != want {
		t.Errorf("queued to 1: %q, want %q", got, want)
	}
	if got, want := queued(q2), "stock:m"; got != want {
		t.Errorf("queued to 2: %q, want %q", got, want)
	}
	if n := r.w.DropStockAsks(e1, "m", strip); n != 0 {
		t.Errorf("a second drop took %d, want 0", n)
	}
	if n := r.w.DropStockAsks(End{kind: ExchangeLink, number: 9, generation: 1}, "m", strip); n != 0 {
		t.Errorf("a drop at an unknown end took %d, want 0", n)
	}

	// Without a strip, only the typed stock asks go.
	r = newWriterRig(t, wideRoom, WriterConfig{})
	q1, q2 = NewQueue(8, nil), NewQueue(8, nil)
	e1, _ = r.end(1, q1)
	e2, _ = r.end(2, q2)
	fill(r, e1, e2)
	if n := r.w.DropStockAsks(e1, "m", nil); n != 1 {
		t.Errorf("asks taken without a strip: %d, want 1", n)
	}
	if got, want := queued(q1), "stock:o | wire:[m o] | wire:[m] | ask:g/0 g/1"; got != want {
		t.Errorf("queued to 1 without a strip: %q, want %q", got, want)
	}
}

// TestWriterPopStamp: with the host's PopStamp, each pop takes the host's stamp under the writer's
// lock, and the batch's report carries it, a failed report as a written one; without it a report
// carries 0.
func TestWriterPopStamp(t *testing.T) {
	const g = GroupID("g")
	stamp := uint64(100)
	r := newWriterRig(t, wideRoom, WriterConfig{PopStamp: func() uint64 { stamp++; return stamp }})
	e, q := r.end(1, NewQueue(4, nil))
	last := func() Report { return r.reports[len(r.reports)-1] }
	for k, want := range []uint64{101, 102} {
		r.w.Enqueue(e, Entry{ID: EntryID(k + 1), Items: []EntryItem{{ID: ItemID(k + 1), Msg: Graft{}}}})
		if _, ok := r.poll(q); !ok {
			t.Fatalf("pop %d: nothing popped", k+1)
		}
		if rep := last(); rep.Kind != ReportWritten || rep.PopStamp != want || rep.PopOrder != uint64(k+1) {
			t.Errorf("pop %d's report: kind %v, stamp %d, order %d; want written, %d, %d", k+1, rep.Kind, rep.PopStamp,
				rep.PopOrder, want, k+1)
		}
	}
	// A probe settled before Finalize: taken out, its batch reported failed, with its pop's stamp.
	probe := askOf(3, g, 3)
	probe.Ask.Ask.Flags.Probe = true
	r.w.Enqueue(e, Entry{ID: 3, Items: []EntryItem{probe}})
	b, ok, err := r.w.Poll(q)
	if !ok || err != nil {
		t.Fatal("the probe's pop")
	}
	r.w.settleProbe(e, g, 3)
	r.w.Finalize(q, b)
	if rep := last(); rep.Kind != ReportFailed || rep.PopStamp != 103 {
		t.Errorf("the dropped probe's report: kind %v, stamp %d; want failed, 103", rep.Kind, rep.PopStamp)
	}

	r = newWriterRig(t, wideRoom, WriterConfig{})
	e, q = r.end(1, NewQueue(4, nil))
	r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{{ID: 1, Msg: Graft{}}}})
	r.poll(q)
	if rep := last(); rep.PopStamp != 0 {
		t.Errorf("without PopStamp: stamp %d, want 0", rep.PopStamp)
	}
}

// TestWriterDropStockAsksOwed: an owed answer or relation the queue refused keeps its binding part
// for its replay; DropStockAsks strips the id's asks from it too, keeping the item and its id.
func TestWriterDropStockAsksOwed(t *testing.T) {
	const g = GroupID("g")
	strip := func(w any) (any, int) {
		ids, _ := w.(stockWire)
		rest := slices.DeleteFunc(slices.Clone(ids), func(id string) bool { return id == "m" })
		if len(rest) == len(ids) {
			return w, 0
		}
		if len(rest) == 0 {
			return nil, len(ids)
		}
		return rest, len(ids) - len(rest)
	}
	r := newWriterRig(t, wideRoom, WriterConfig{})
	e, _ := r.end(1, NewQueue(4, nil))
	we := r.w.ends[e]
	ans := answer(1, g, 0)
	ans.Wire = stockWire{"m", "o"}
	we.mu.Lock()
	we.owedAnswers = []EntryItem{ans}
	we.owedRelations = []EntryItem{{ID: 2, Msg: Graft{}, Wire: stockWire{"m"}}}
	we.mu.Unlock()
	if n := r.w.DropStockAsks(e, "m", strip); n != 2 {
		t.Errorf("asks taken: %d, want 2", n)
	}
	we.mu.Lock()
	defer we.mu.Unlock()
	if len(we.owedAnswers) != 1 || we.owedAnswers[0].ID != 1 || we.owedAnswers[0].Msg == nil ||
		fmt.Sprint(we.owedAnswers[0].Wire) != "[o]" {
		t.Errorf("owed answers: %+v; want item 1, its chunk, wire [o]", we.owedAnswers)
	}
	if len(we.owedRelations) != 1 || we.owedRelations[0].ID != 2 || we.owedRelations[0].Msg == nil ||
		we.owedRelations[0].Wire != nil {
		t.Errorf("owed relations: %+v; want item 2, its graft, no wire", we.owedRelations)
	}
}

// TestWriterDropWakes: a drop that takes something out of a queue wakes the writer, which may wait
// for room the entry no longer needs; a drop that takes nothing doesn't. So do the node's own drops.
func TestWriterDropWakes(t *testing.T) {
	const g = GroupID("g")
	r := newWriterRig(t, wideRoom, WriterConfig{})
	e, _ := r.end(1, NewQueue(8, nil))
	we := r.w.ends[e]
	drain := func() {
		select {
		case <-we.wake:
		default:
		}
	}
	stock := EntryItem{ID: 1, Ask: &AskItem{Item: 1, Ask: WireAsk{WireID: "m", Stock: true}}}
	r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{stock, pushOf(2, g, 1)}})
	drain()
	r.w.DropStockAsks(e, "m", nil)
	if len(we.wake) != 1 {
		t.Error("a stock drop that took an ask left no wake")
	}
	drain()
	r.w.DropStockAsks(e, "m", nil)
	if len(we.wake) != 0 {
		t.Error("a stock drop that took nothing left a wake")
	}
	r.w.Enqueue(e, Entry{ID: 2, Items: []EntryItem{askOf(3, g, 2), pushOf(4, g, 3)}})
	drain()
	r.w.dropQueuedAsks(g)
	if len(we.wake) != 1 {
		t.Error("the node's drop that took an ask left no wake")
	}
}

// TestWriterForgetGroup: at g's expiry the writer forgets, at each end, the peer's holding of g,
// what it sent the peer of g and what it offered it (seacast-lite.md §8.1), and a room that keeps
// its own copy of the holdings is told; h's records stay.
func TestWriterForgetGroup(t *testing.T) {
	const g, h = GroupID("g"), GroupID("h")
	var room *forgetRoom
	r := newWriterRig(t, func(now func() time.Time) Room {
		room = &forgetRoom{Room: wideRoom(now)}
		return room
	}, WriterConfig{Project: true, Need: func(GroupID) int { return 4 }})
	e, q := r.end(1, NewQueue(8, nil))
	for k, x := range []GroupID{g, h} {
		id := ItemID(10 * (k + 1))
		r.w.notePeerHas(e, x, bitsOf(5))
		r.w.Enqueue(e, Entry{ID: EntryID(id), Items: []EntryItem{pushOf(id+1, x, 1)}})
		r.w.Enqueue(e, Entry{ID: EntryID(id + 2), Items: []EntryItem{{ID: id + 3, Msg: Have{Group: x, Bits: bitsOf(2), Offer: true}}}})
	}
	for {
		if _, ok := r.poll(q); !ok {
			break
		}
	}
	we := r.w.ends[e]
	records := func(x GroupID) string {
		return fmt.Sprintf("has %v, sent %v, offered %v", r.w.peerHas[e][x].Indices(), we.sentTo[x].Indices(),
			we.offeredTo[x].Indices())
	}
	const kept = "has [5], sent [1], offered [2]"
	if records(g) != kept || records(h) != kept || len(room.forgot) != 0 {
		t.Fatalf("before g's expiry: g %s, h %s, room told %v; want %s for each, the room told nothing",
			records(g), records(h), room.forgot, kept)
	}
	r.w.forgetGroup(g)
	if got := records(g); got != "has [], sent [], offered []" {
		t.Errorf("g's records after its expiry: %s, want none", got)
	}
	if got := records(h); got != kept {
		t.Errorf("h's records after g's expiry: %s, want %s", got, kept)
	}
	if !slices.Equal(room.forgot, []GroupID{g}) {
		t.Errorf("room told %v, want [g]", room.forgot)
	}
}

// TestWriterSendOnce: with SendOnce, a chunk is written to an end once, pushed or served. Chunk 1 is
// pushed to the peer, then the peer's ask of it is answered and it is pushed again: one copy is
// written and two are dropped; without SendOnce all three are. SentOnce counts each copy dropped.
// The record is per end: another peer is still served chunk 1, and the peer chunk 2. Two copies in
// one entry write one. A chunk the binding left unwritten (Unwritten) is no longer recorded, so the
// next copy goes. Project keeps the same record: alone it drops nothing here, and with SendOnce the
// counts are SendOnce's (no projection: Need is high).
func TestWriterSendOnce(t *testing.T) {
	const g = GroupID("g")
	for _, c := range []struct {
		name              string
		cfg               WriterConfig
		copies, sentOnce  int
		pair, afterUnsent string
	}{
		{"without", WriterConfig{}, 3, 0, "g/4 | g/4:answer", "g/3:answer"},
		{"Project alone", WriterConfig{Project: true, Need: func(GroupID) int { return 100 }}, 3, 0, "g/4 | g/4:answer", "g/3:answer"},
		{"SendOnce", WriterConfig{SendOnce: true}, 1, 3, "g/4", "g/3:answer"},
		{"SendOnce with Project", WriterConfig{SendOnce: true, Project: true, Need: func(GroupID) int { return 100 }}, 1, 3, "g/4", "g/3:answer"},
	} {
		t.Run(c.name, func(t *testing.T) {
			sentOnce := 0
			c.cfg.Counted = func(n Counter) {
				if n == nrSentOnce {
					sentOnce++
				}
			}
			r := newWriterRig(t, wideRoom, c.cfg)
			e1, q1 := r.end(1, NewQueue(8, nil))
			e2, q2 := r.end(2, NewQueue(8, nil))
			written := func(q QueueRef) string {
				t.Helper()
				var out []string
				for {
					b, ok := r.poll(q)
					if !ok {
						break
					}
					out = append(out, describe(b.Entry))
				}
				return strings.Join(out, " | ")
			}
			copies := 0
			for k, it := range []EntryItem{pushOf(1, g, 1), answer(2, g, 1), pushOf(3, g, 1)} {
				r.w.Enqueue(e1, Entry{ID: EntryID(k + 1), Items: []EntryItem{it}})
				if written(q1) != "" {
					copies++
				}
			}
			if copies != c.copies {
				t.Errorf("chunk 1 written to the peer %d times, want %d", copies, c.copies)
			}
			r.w.Enqueue(e2, Entry{ID: 10, Items: []EntryItem{answer(10, g, 1)}})
			if got := written(q2); got != "g/1:answer" {
				t.Errorf("another peer's answer of chunk 1: written %q", got)
			}
			r.w.Enqueue(e1, Entry{ID: 11, Items: []EntryItem{answer(11, g, 2)}})
			if got := written(q1); got != "g/2:answer" {
				t.Errorf("the peer's answer of chunk 2: written %q", got)
			}
			r.w.Enqueue(e1, Entry{ID: 12, Items: []EntryItem{pushOf(12, g, 4), answer(13, g, 4)}})
			if got := written(q1); got != c.pair {
				t.Errorf("two copies of chunk 4 in one entry: written %q, want %q", got, c.pair)
			}
			r.w.Enqueue(e1, Entry{ID: 14, Items: []EntryItem{pushOf(14, g, 3)}})
			b, ok := r.poll(q1)
			if !ok || describe(b.Entry) != "g/3" {
				t.Fatalf("the push of chunk 3: %q, %v", describe(b.Entry), ok)
			}
			r.w.Unwritten(q1, b, []Projection{{g, 3}}, r.now)
			r.w.Enqueue(e1, Entry{ID: 15, Items: []EntryItem{answer(15, g, 3)}})
			if got := written(q1); got != c.afterUnsent {
				t.Errorf("chunk 3 after it was left unwritten: written %q, want %q", got, c.afterUnsent)
			}
			if sentOnce != c.sentOnce {
				t.Errorf("SentOnce counted %d, want %d", sentOnce, c.sentOnce)
			}
		})
	}
}

// TestWriterSendOnceProjected: with SendOnce and Project, a push the projection drops was never
// written, so it is not recorded as sent: the peer's later ask of the chunk is answered.
func TestWriterSendOnceProjected(t *testing.T) {
	const g = GroupID("g")
	r := newWriterRig(t, wideRoom, WriterConfig{SendOnce: true, Project: true, Need: func(GroupID) int { return 2 }})
	e, q := r.end(1, NewQueue(4, nil))
	r.w.notePeerHas(e, g, bitsOf(5, 6)) // the peer reaches g's threshold without index 1
	r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{pushOf(1, g, 1)}})
	r.w.Enqueue(e, Entry{ID: 2, Items: []EntryItem{answer(2, g, 1)}})
	var order []string
	for {
		b, ok := r.poll(q)
		if !ok {
			break
		}
		order = append(order, describe(b.Entry))
	}
	if got := strings.Join(order, " | "); got != "g/1:answer" {
		t.Fatalf("written %q, want the answer alone (the push projected)", got)
	}
}

// TestWriterSendOnceFailed: with SendOnce, a chunk whose write failed, or was aborted, was not sent,
// so its next copy to the peer is written; one written is not, even when the binding then reports no
// chunk of the batch unwritten (Unwritten with none named).
func TestWriterSendOnceFailed(t *testing.T) {
	const g = GroupID("g")
	for _, c := range []struct {
		outcome   WriteOutcome
		unwritten bool
		want      string
	}{{WriteFailed, false, "g/1:answer"}, {WriteAborted, false, "g/1:answer"}, {WriteOK, false, ""}, {WriteOK, true, ""}} {
		r := newWriterRig(t, wideRoom, WriterConfig{SendOnce: true})
		e, q := r.end(1, NewQueue(4, nil))
		r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{pushOf(1, g, 1)}})
		b, ok, err := r.w.Poll(q)
		if !ok || err != nil {
			t.Fatalf("outcome %d: the push's pop: %v, %v", c.outcome, ok, err)
		}
		b, _ = r.w.Finalize(q, b)
		r.w.Done(q, b, c.outcome, r.now)
		if c.unwritten {
			r.w.Unwritten(q, b, nil, r.now)
		}
		r.w.Enqueue(e, Entry{ID: 2, Items: []EntryItem{answer(2, g, 1)}})
		got := ""
		if b, ok := r.poll(q); ok {
			got = describe(b.Entry)
		}
		if got != c.want {
			t.Errorf("outcome %d (Unwritten of none %v), then the peer's ask: written %q, want %q", c.outcome, c.unwritten, got, c.want)
		}
	}
}
