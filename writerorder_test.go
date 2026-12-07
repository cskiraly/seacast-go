package seacast

import (
	"strings"
	"testing"
)

// TestWriterStockDataNotABarrier: a binding's data entry (MarkData, a stock publish) at the head is
// not control-only (seacast.md §4.12): a source's own chunk behind it goes first, and so does the
// rarest chunk, the scan passing over the data entry, which is no candidate. A control-only entry
// still stops the scan, and the head goes then.
func TestWriterStockDataNotABarrier(t *testing.T) {
	const g = GroupID("g")
	stock := func(id int) Entry {
		return Entry{ID: EntryID(id), Items: []EntryItem{{ID: ItemID(id), Wire: "stock publish", Marks: MarkData}}}
	}
	own := EntryItem{ID: 3, Msg: chunkOf(g, 5), Marks: MarkPush | MarkOweOffer | MarkOwn}
	for _, c := range []struct {
		name    string
		cfg     WriterConfig
		entries []Entry
		want    string
	}{
		{"own behind stock", WriterConfig{}, []Entry{stock(1), {ID: 3, Items: []EntryItem{own}}}, "g/5 | stock"},
		{"rarest past stock", WriterConfig{Pick: PickRarest},
			[]Entry{stock(1), {ID: 2, Items: []EntryItem{pushOf(2, g, 1)}}, {ID: 4, Items: []EntryItem{pushOf(4, g, 2)}}},
			"g/2 | g/1 | stock"},
		{"stopped at control", WriterConfig{Pick: PickRarest},
			[]Entry{stock(1), {ID: 5, Items: []EntryItem{{ID: 5, Msg: Graft{}}}}, {ID: 4, Items: []EntryItem{pushOf(4, g, 2)}}},
			"stock | graft | g/2"},
	} {
		r := newWriterRig(t, wideRoom, c.cfg)
		e, q := r.end(1, NewQueue(8, nil))
		other, _ := r.end(2, NewQueue(4, nil))
		r.w.notePeerHas(other, g, bitsOf(1)) // g/1 has a holder, g/2 none: g/2 is the rarer
		for _, en := range c.entries {
			r.w.Enqueue(e, en)
		}
		var order []string
		for {
			b, ok := r.poll(q)
			if !ok {
				break
			}
			d := describe(b.Entry)
			if d == "" {
				d = "stock"
			}
			order = append(order, d)
		}
		if got := strings.Join(order, " | "); got != c.want {
			t.Errorf("%s: written %q, want %q", c.name, got, c.want)
		}
	}
}

// TestWriterRelationsKeepOrder: §4.12's choice moves a chunk ahead of entries before it, a
// source's own or the rarest, but never a relation ahead of an earlier one, whatever entries carry
// them (seacast.md §4.1: the queue keeps control in its order).
func TestWriterRelationsKeepOrder(t *testing.T) {
	const g = GroupID("g")
	for _, c := range []struct {
		name string
		cfg  WriterConfig
		two  EntryItem // the second entry's chunk, which §4.12 would take first
	}{
		{"own", WriterConfig{}, EntryItem{ID: 3, Msg: chunkOf(g, 2), Marks: MarkPush | MarkOweOffer | MarkOwn}},
		{"rarest", WriterConfig{Pick: PickRarest}, pushOf(3, g, 2)},
		{"rarest by the deprecated Rarest", WriterConfig{Rarest: true}, pushOf(3, g, 2)},
	} {
		r := newWriterRig(t, wideRoom, c.cfg)
		e, q := r.end(1, NewQueue(4, nil))
		other, _ := r.end(2, NewQueue(4, nil))
		r.w.notePeerHas(other, g, bitsOf(1)) // g/1 has a holder, g/2 none: g/2 is the rarer
		r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{pushOf(1, g, 1), {ID: 2, Msg: Graft{}}}})
		r.w.Enqueue(e, Entry{ID: 2, Items: []EntryItem{c.two, {ID: 4, Msg: Prune{}}}})
		var order []string
		for {
			b, ok := r.poll(q)
			if !ok {
				break
			}
			order = append(order, describe(b.Entry))
		}
		if got := strings.Join(order, " | "); got != "g/1 graft | g/2 prune" {
			t.Errorf("%s: written %q", c.name, got)
		}
	}
}

// TestWriterSurvivingPush: a push that leaves the queue unwritten, evicted or refused, while
// another push of the same chunk to the peer is still queued, is not unpushed: the queued copy
// stays pushed, and no offer of the chunk is owed.
func TestWriterSurvivingPush(t *testing.T) {
	const g = GroupID("g")
	t.Run("evicted", func(t *testing.T) {
		r := newWriterRig(t, wideRoom, WriterConfig{})
		e, q := r.end(1, newEvictQueue(2))
		r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{pushOf(1, g, 1)}})
		r.w.Enqueue(e, Entry{ID: 2, Items: []EntryItem{pushOf(2, g, 1)}})
		r.w.Enqueue(e, Entry{ID: 3, Lane: LaneUrgent, Items: []EntryItem{holdingOf(3, g)}}) // evicts the second
		we := r.w.ends[e]
		if !we.pushed[g].Has(1) || we.owed[g].Has(1) {
			t.Fatalf("pushed %v, owed %v", we.pushed[g], we.owed[g])
		}
		var order []string
		for {
			b, ok := r.poll(q)
			if !ok {
				break
			}
			order = append(order, describe(b.Entry))
		}
		if got := strings.Join(order, " | "); got != "have:g[0] | g/1" {
			t.Fatalf("written %q", got)
		}
	})
	t.Run("refused", func(t *testing.T) {
		r := newWriterRig(t, wideRoom, WriterConfig{})
		e, _ := r.end(1, NewQueue(1, nil))
		r.w.Enqueue(e, Entry{ID: 1, Items: []EntryItem{pushOf(1, g, 1)}})
		a := r.w.Enqueue(e, Entry{ID: 2, Items: []EntryItem{pushOf(2, g, 1)}})
		we := r.w.ends[e]
		if a.Items[0].Fate != QueueFull || a.Items[0].Recovery != RecoverNone || !we.pushed[g].Has(1) || we.owed[g].Has(1) {
			t.Fatalf("receipt %s, pushed %v, owed %v", receipts(a), we.pushed[g], we.owed[g])
		}
	})
}
