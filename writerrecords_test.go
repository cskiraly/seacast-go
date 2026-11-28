package seacast

import (
	"strings"
	"testing"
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
	r.w.discardQueued(g)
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
