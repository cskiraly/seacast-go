package seacast

import (
	"cmp"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"
)

// splitPusher is a FragmentPusher that puts each item of an entry as a fragment of its own.
type splitPusher struct{ Queue }

func (q *splitPusher) PushParts(e Entry, put func(Entry) Admitted) Admitted {
	out := Admitted{RPCOK: true}
	for _, it := range e.Items {
		a := put(Entry{Lane: e.Lane, Items: []EntryItem{it}})
		out.Items = append(out.Items, a.Items...)
		out.RPCOK = out.RPCOK && a.RPCOK
	}
	return out
}

// dropEvictQueue is a queue of capacity places that, full, makes room for a normal entry by evicting
// its oldest normal entry, and refuses an urgent one.
type dropEvictQueue struct {
	sync.Mutex
	capacity int
	lanes    [2][]Entry
}

func (q *dropEvictQueue) Len(lane Lane) int         { return len(q.lanes[lane]) }
func (q *dropEvictQueue) At(lane Lane, i int) Entry { return q.lanes[lane][i] }
func (q *dropEvictQueue) Push(e Entry) PushResult {
	var res PushResult
	if len(q.lanes[LaneNormal])+len(q.lanes[LaneUrgent]) >= q.capacity {
		if e.Lane != LaneNormal || len(q.lanes[LaneNormal]) == 0 {
			return res
		}
		res.Evicted = []Entry{q.Remove(LaneNormal, 0)}
	}
	q.lanes[e.Lane] = append(q.lanes[e.Lane], e)
	res.Stored = true
	return res
}
func (q *dropEvictQueue) Remove(lane Lane, i int) Entry {
	e := q.lanes[lane][i]
	q.lanes[lane] = slices.Delete(q.lanes[lane], i, i+1)
	return e
}
func (q *dropEvictQueue) Replace(lane Lane, i int, e Entry) { q.lanes[lane][i] = e }
func (q *dropEvictQueue) WireSize(End, Entry) int           { return 0 }

// testQueue is a queue of kind 0 (the library's), 1 (splitPusher over it) or 2 (dropEvictQueue).
func testQueue(kind, capacity int) Queue {
	switch kind {
	case 1:
		return &splitPusher{NewQueue(capacity, nil)}
	case 2:
		return &dropEvictQueue{capacity: capacity}
	}
	return NewQueue(capacity, nil)
}

// TestDropStopAsksMatchesScan runs two writers through the same random operations: sends of asks
// (the host's stock asks and probes among them), chunks and relations, on both lanes; pops; the
// drops of a group's and of a cell's asks, and of a tie's; queues attached (the library's, one
// that splits entries itself, and one that evicts; some with entries already), detached and
// closed; expiries and their window's end. One writer drops a group's and a cell's asks by asked,
// the other by scanning every queue, as dropQueuedAsks and dropCellAsks did before asked
// (dropAsks with their old predicates). Each drop must take the same asks, and after each operation
// the two writers' queues must hold the same items. Each queue's asked must hold the group of every
// ask it holds that stop-pull drops, and lose a group at its expiry when it holds no such ask of it.
func TestDropStopAsksMatchesScan(t *testing.T) {
	defer func(n int) { askedRebuild = n }(askedRebuild)
	askedRebuild = 2 // so that the expiries reach the rebuild with the few groups drawn
	rng := rand.New(rand.NewPCG(649, 2))
	clock := func() time.Time { return time.Unix(100, 0) }
	var stats struct{ drops, took, passed, prefilled, pruned, kept, split, evicting, rebuilt int }
	for trial := range 300 {
		ws := [2]*Writer{} // 0 by asked, 1 by the scan
		for k := range ws {
			ws[k] = NewWriter(wideRoom(clock), clock, func(End, Report) {}, WriterConfig{Pick: PickRarest, Cancel: true})
		}
		groups := make([]GroupID, 1+rng.IntN(4))
		for j := range groups {
			groups[j] = rigGroup(byte(j))
		}
		ends := make([]End, 1+rng.IntN(5))
		refs := make([][2]QueueRef, len(ends))
		attach := func(e int, prefill bool) {
			var it EntryItem
			prefillLane := LaneNormal
			if prefill {
				it = randAsk(rng, groups, ItemID(1<<40+rng.IntN(1<<20)))
				if rng.IntN(3) == 0 {
					prefillLane = LaneUrgent
				}
				stats.prefilled++
			}
			capacity, kind := 2+rng.IntN(8), rng.IntN(3)
			switch kind {
			case 1:
				stats.split++
			case 2:
				stats.evicting++
			}
			for k, w := range ws {
				q := testQueue(kind, capacity)
				if prefill {
					q.Push(Entry{ID: EntryID(it.ID), Lane: prefillLane, Items: ownItems([]EntryItem{it})})
				}
				refs[e][k] = w.attach(ends[e], q)
			}
		}
		for e := range ends {
			ends[e] = End{kind: ExchangeLink, number: uint64(e + 1), generation: 1}
			attach(e, false)
		}
		var nextID ItemID
		for op := range 120 {
			g := groups[rng.IntN(len(groups))]
			i := uint32(rng.IntN(6))
			e := rng.IntN(len(ends))
			what := ""
			switch r := rng.IntN(100); {
			case r < 40:
				what = "send"
				var items []EntryItem
				for range 1 + rng.IntN(3) {
					nextID++
					switch rng.IntN(5) {
					case 0:
						items = append(items, EntryItem{ID: nextID, Msg: rigChunk(g, i), Marks: MarkSolicited})
					case 1:
						items = append(items, EntryItem{ID: nextID, Msg: Prune{ObjectType: TypePayload}})
					default:
						items = append(items, randAsk(rng, groups, nextID))
					}
				}
				lane := LaneNormal
				if rng.IntN(5) == 0 {
					lane = LaneUrgent
				}
				for _, w := range ws {
					w.Enqueue(ends[e], Entry{ID: EntryID(nextID), Lane: lane, Items: ownItems(items)})
				}
			case r < 55:
				what = "pop"
				for k, w := range ws {
					if b, ok, err := w.Poll(refs[e][k]); err == nil && ok {
						b, mode := w.Finalize(refs[e][k], b)
						if mode == WriteBytes {
							w.Done(refs[e][k], b, WriteOK, clock())
						}
					}
				}
			case r < 67:
				what = "drop the group's asks"
				a := ws[0].dropQueuedAsks(g)
				b := dropAsks(ws[1].endList(), func(a AskItem) bool { return a.Ask.Cell.Group == g && !a.Ask.Flags.Probe })
				sameAsks(t, trial, op, what, a, b)
				stats.drops++
				stats.took += len(a)
			case r < 74:
				what = "drop the cell's asks"
				a := ws[0].dropCellAsks(g, i)
				b := dropAsks(ws[1].endList(), func(a AskItem) bool {
					return a.Ask.Cell.Group == g && a.Ask.Cell.Index == i && !a.Ask.Flags.Probe
				})
				sameAsks(t, trial, op, what, a, b)
				stats.drops++
				stats.took += len(a)
			case r < 78:
				what = "drop the tie's asks"
				sameAsks(t, trial, op, what, ws[0].dropTiedAsks(ends[e], g, i), ws[1].dropTiedAsks(ends[e], g, i))
			case r < 82:
				what = "the node holds the cell"
				for _, w := range ws {
					w.noteHeld(g, i)
				}
			case r < 86:
				what = "attach"
				attach(e, rng.IntN(2) == 0)
			case r < 89:
				what = "detach"
				for k, w := range ws {
					w.detach(refs[e][k])
				}
			case r < 91:
				what = "close"
				for _, w := range ws {
					w.close(ends[e])
				}
			case r < 96:
				what = "expire"
				had := map[End]bool{}
				for _, we := range ws[0].endList() {
					we.mu.Lock()
					_, had[we.end] = we.asked[g]
					if len(we.asked) > max(askedRebuild, 2*we.askedKept) {
						stats.rebuilt++
					}
					we.mu.Unlock()
				}
				for _, w := range ws {
					w.noteExpired(g)
					w.forgetGroup(g)
				}
				// asked keeps g only where the queue still holds an ask of g that stop-pull drops.
				for _, we := range ws[0].endList() {
					we.mu.Lock()
					_, in := we.asked[g]
					holds := holdsStopAsk(we.q, g)
					we.mu.Unlock()
					if in && !holds {
						t.Fatalf("trial %d op %d: end %d's asked keeps %x past its expiry with no ask of it queued", trial, op, we.end.number, g)
					}
					switch {
					case in:
						stats.kept++
					case had[we.end]:
						stats.pruned++
					}
				}
			default:
				what = "the window passes"
				for _, w := range ws {
					w.forgetExpired(g)
				}
			}
			// The same items queued at both writers, and asked holding every group asked.
			for x := range ends {
				qa, qb := queueItems(ws[0], ends[x]), queueItems(ws[1], ends[x])
				if qa != qb {
					t.Fatalf("trial %d op %d (%s): end %d's queue by asked %s, by the scan %s", trial, op, what, x+1, qa, qb)
				}
				we := ws[0].endOfEnd(ends[x])
				if we == nil {
					continue
				}
				we.mu.Lock()
				for _, gg := range groups {
					_, in := we.asked[gg]
					if holdsStopAsk(we.q, gg) && !in {
						we.mu.Unlock()
						t.Fatalf("trial %d op %d (%s): end %d's queue holds an ask of %x that asked lacks", trial, op, what, x+1, gg)
					}
					if !in && we.q != nil {
						stats.passed++
					}
				}
				we.mu.Unlock()
			}
		}
	}
	t.Logf("drops %d, asks they took %d; queue-groups asked lacks (passed by) %d; queues attached prefilled %d, splitting %d, evicting %d; at an expiry, groups asked had taken out %d, kept %d, sets made again %d",
		stats.drops, stats.took, stats.passed, stats.prefilled, stats.split, stats.evicting, stats.pruned, stats.kept, stats.rebuilt)
	if stats.drops < 1000 || stats.took < 1000 || stats.passed < 1000 || stats.prefilled < 100 || stats.split < 100 ||
		stats.evicting < 100 || stats.pruned < 100 || stats.kept < 10 || stats.rebuilt < 50 {
		t.Fatalf("the draw reached too few of the cases it names: %+v", stats)
	}
}

// TestAskedRebuild checks that an end's asked, full of groups whose asks a pop took out, is made
// again from its queue at an expiry once it holds more than askedRebuild groups, keeping the groups
// of the asks still queued, and that below that size an expiry takes out only its own group.
func TestAskedRebuild(t *testing.T) {
	clock := func() time.Time { return time.Unix(100, 0) }
	w := NewWriter(wideRoom(clock), clock, func(End, Report) {}, WriterConfig{})
	end := End{kind: ExchangeLink, number: 1, generation: 1}
	ref := w.attach(end, NewQueue(1000, nil))
	group := func(k int) GroupID { return NewGroupID(TypePayload, [32]byte{byte(k), byte(k >> 8)}, 0) }
	ask := func(id ItemID, g GroupID) Entry {
		return Entry{ID: EntryID(id), Lane: LaneNormal, Items: []EntryItem{{ID: id,
			Ask: &AskItem{Item: id, Ask: WireAsk{ByIndex: true, Cell: Projection{Group: g, Index: 1}}, Purpose: AskOnOffer}}}}
	}
	size := func() int {
		we := w.endOfEnd(end)
		we.mu.Lock()
		defer we.mu.Unlock()
		return len(we.asked)
	}
	for k := range askedRebuild { // asks that pops take out
		w.Enqueue(end, ask(ItemID(k+1), group(k)))
	}
	for {
		if _, ok, err := w.Poll(ref); err != nil || !ok {
			break
		}
	}
	if n := size(); n != askedRebuild {
		t.Fatalf("after the pops asked holds %d groups, want %d (the drops alone take groups out)", n, askedRebuild)
	}
	w.forgetGroup(group(5000)) // an expiry at the bound: only its own group would go
	if n := size(); n != askedRebuild {
		t.Fatalf("an expiry at the bound left %d groups, want %d", n, askedRebuild)
	}
	w.Enqueue(end, ask(5001, group(5001))) // one more popped, and two left queued, one on each lane
	w.Poll(ref)
	w.Enqueue(end, ask(5002, group(5002)))
	urgent := ask(5003, group(5003))
	urgent.Lane = LaneUrgent
	w.Enqueue(end, urgent)
	w.forgetGroup(group(5000))
	we := w.endOfEnd(end)
	we.mu.Lock()
	_, kept := we.asked[group(5002)]
	_, keptUrgent := we.asked[group(5003)]
	n := len(we.asked)
	we.mu.Unlock()
	if n != 2 || !kept || !keptUrgent {
		t.Fatalf("past the bound, an expiry left %d groups (the queued asks' kept: normal %v, urgent %v), want 2, true and true", n, kept, keptUrgent)
	}
}

// TestForgetExpiredTakesNoEndLock checks that the window's end of a group's expiry waits for no
// end's lock: a dispatch paused under an end's lock does not hold up the node's goroutine there, so
// the holding the node takes next can still reach the dispatch's filter. The end's queue holds an
// ask of the group, which put the group in its asked.
func TestForgetExpiredTakesNoEndLock(t *testing.T) {
	clock := func() time.Time { return time.Unix(100, 0) }
	w := NewWriter(wideRoom(clock), clock, func(End, Report) {}, WriterConfig{})
	end := End{kind: ExchangeLink, number: 1, generation: 1}
	w.attach(end, NewQueue(10, nil))
	g, other := NewGroupID(TypePayload, [32]byte{7}, 0), NewGroupID(TypePayload, [32]byte{8}, 0)
	w.Enqueue(end, Entry{ID: 1, Lane: LaneNormal, Items: []EntryItem{{ID: 1,
		Ask: &AskItem{Item: 1, Ask: WireAsk{ByIndex: true, Cell: Projection{Group: g, Index: 1}}, Purpose: AskOnOffer}}}})
	w.noteExpired(g)
	w.noteExpired(other)
	we := w.endOfEnd(end)
	we.mu.Lock() // a dispatch paused under the end's lock
	done := make(chan struct{})
	go func() {
		w.forgetExpired(g)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		we.mu.Unlock()
		<-done
		t.Fatal("forgetExpired waited for the end's lock")
	}
	we.mu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.expired[g] {
		t.Fatal("forgetExpired kept the expiry")
	}
	if !w.expired[other] {
		t.Fatal("forgetExpired dropped another group's expiry")
	}
}

// randAsk is a node's ask of a random cell of groups, with id: one in six the host's stock ask, one
// in five a probe.
func randAsk(rng *rand.Rand, groups []GroupID, id ItemID) EntryItem {
	a := WireAsk{ByIndex: true, Cell: Projection{Group: groups[rng.IntN(len(groups))], Index: uint32(rng.IntN(6))}}
	switch {
	case rng.IntN(6) == 0:
		a.Stock, a.WireID, a.ByIndex = true, fmt.Sprintf("m%d", id), false
	case rng.IntN(5) == 0:
		a.Flags.Probe = true
	}
	return EntryItem{ID: id, Ask: &AskItem{Item: id, Ask: a, Purpose: AskOnOffer}}
}

// ownItems is a copy of items with its own asks, so that the two writers share no item.
func ownItems(items []EntryItem) []EntryItem {
	out := slices.Clone(items)
	for k := range out {
		if a := out[k].Ask; a != nil {
			c := *a
			out[k].Ask = &c
		}
	}
	return out
}

// sameAsks fails the test unless a and b took the same asks from the same ends, in any order.
func sameAsks(t *testing.T, trial, op int, what string, a, b []endAsk) {
	t.Helper()
	key := func(x, y endAsk) int {
		return cmp.Or(cmp.Compare(x.ask.Item, y.ask.Item), cmp.Compare(x.end.number, y.end.number))
	}
	slices.SortFunc(a, key)
	slices.SortFunc(b, key)
	if fmt.Sprint(a) != fmt.Sprint(b) {
		t.Fatalf("trial %d op %d (%s): by asked %v, by the scan %v", trial, op, what, a, b)
	}
}

// queueItems is end's queue at w as text: each lane's entries' item ids.
func queueItems(w *Writer, end End) string {
	we := w.endOfEnd(end)
	if we == nil {
		return "no end"
	}
	we.mu.Lock()
	defer we.mu.Unlock()
	if we.q == nil {
		return "no queue"
	}
	we.q.Lock()
	defer we.q.Unlock()
	s := ""
	for _, lane := range [2]Lane{LaneUrgent, LaneNormal} {
		s += fmt.Sprintf("lane %d:", lane)
		for k := range we.q.Len(lane) {
			for _, it := range we.q.At(lane, k).Items {
				s += fmt.Sprintf(" %d", it.ID)
			}
			s += ";"
		}
	}
	return s
}
