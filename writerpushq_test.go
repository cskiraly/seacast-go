package seacast

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"
)

// pushQueuedScan is pushQueued as it was before pushQ: a scan of both lanes of we's queue for a
// push of chunk i of g. Under we's lock.
func pushQueuedScan(we *writerEnd, g GroupID, i uint32) bool {
	q := we.q
	if q == nil {
		return false
	}
	q.Lock()
	defer q.Unlock()
	for _, l := range [...]Lane{LaneUrgent, LaneNormal} {
		for k := range q.Len(l) {
			for _, it := range q.At(l, k).Items {
				if c, ok := it.chunk(); ok && it.Marks&MarkPush != 0 && c.Group == g && c.Index == i {
					return true
				}
			}
		}
	}
	return false
}

// fillPushQ sets every index below top of each of groups in every end's pushQ at w, so that w's
// pushQueued scans the queue for each of them, as it did before pushQ.
func fillPushQ(w *Writer, groups []GroupID, top uint32) {
	for _, we := range w.endList() {
		we.mu.Lock()
		for _, g := range groups {
			for i := range top {
				we.pushQ.set(g, i)
			}
		}
		we.mu.Unlock()
	}
}

// reportText is r as text, without what tells the two writers apart (the time, the queue's ref).
func reportText(end End, r Report) string {
	ids := func(es []Entry) []ItemID {
		var out []ItemID
		for _, e := range es {
			for _, it := range e.Items {
				out = append(out, it.ID)
			}
		}
		return out
	}
	var written []ItemID
	for _, it := range r.Written {
		written = append(written, it.ID)
	}
	return fmt.Sprintf("end %d kind %d entry %d entries %v evicted %v relation %v unpushed %v written %v",
		end.number, r.Kind, r.Entry, r.Entries, ids(r.Evicted), r.RelationEvicted, r.Unpushed, written)
}

// TestPushQueuedMatchesScan runs two writers, with the harness's cards (cancel, rarest, project),
// through the same random operations: sends of pushes (some owing an offer, some an answer as well),
// answers, relations and asks, on both lanes, into small queues (the library's, one that splits
// entries itself, and one that evicts), so that the queues refuse and evict pushes; pops, which
// project pushes away once the peer's holdings reach the group's need; the peer's holdings; queues
// attached (some with pushes already), detached and closed; expiries, whose rebuild of pushQ the
// test reaches with askedRebuild at 2; their window's end; and the discards of a group's queued
// items. Writer 0 answers pushQueued by pushQ; writer 1 has pushQ filled with every chunk drawn
// before each operation, so it scans the queue for each, as pushQueued did before pushQ. After each
// operation the two must have given the same receipts and reports, hold the same items queued, and
// count the same chunks as pushed to each end; writer 0's pushQ must hold every chunk of which a
// queue holds a push; and now and then writer 0's pushQueued, called for a random chunk, must answer
// as a scan does.
func TestPushQueuedMatchesScan(t *testing.T) {
	defer func(n int) { askedRebuild = n }(askedRebuild)
	askedRebuild = 2 // so that the expiries reach pushQ's rebuild with the few groups drawn
	rng := rand.New(rand.NewPCG(649, 4))
	clock := func() time.Time { return time.Unix(100, 0) }
	const top = 6 // the indices drawn
	var stats struct {
		lacked, found, missed            int // the direct calls: answered by pushQ alone, by the scan
		kept, unpushed, prefilled, built int // refused pushes kept pushed by a queued copy, or unpushed
		projected, evicting, split, gone int
	}
	for trial := range 400 {
		var reports [2][]string
		ws := [2]*Writer{}
		for k := range ws {
			cfg := WriterConfig{Cancel: true, Pick: PickRarest, Project: true, FanIn: 1, Need: func(GroupID) int { return 4 }}
			ws[k] = NewWriter(wideRoom(clock), clock, func(end End, r Report) {
				reports[k] = append(reports[k], reportText(end, r))
				if k == 0 && r.Kind == ReportUnpushed {
					stats.projected++
				}
			}, cfg)
		}
		groups := make([]GroupID, 1+rng.IntN(3))
		for j := range groups {
			groups[j] = rigGroup(byte(j))
		}
		var nextID ItemID
		randItem := func() EntryItem {
			nextID++
			g, i := groups[rng.IntN(len(groups))], uint32(rng.IntN(top))
			switch r := rng.IntN(20); {
			case r < 9:
				return EntryItem{ID: nextID, Msg: rigChunk(g, i), Marks: MarkPush}
			case r < 13:
				return EntryItem{ID: nextID, Msg: rigChunk(g, i), Marks: MarkPush | MarkOweOffer}
			case r < 15:
				return EntryItem{ID: nextID, Msg: rigChunk(g, i), Marks: MarkSolicited}
			case r < 17:
				return EntryItem{ID: nextID, Msg: rigChunk(g, i), Marks: MarkSolicited | MarkPush}
			case r < 18:
				return EntryItem{ID: nextID, Msg: Prune{ObjectType: TypePayload}}
			}
			return randAsk(rng, groups, nextID)
		}
		ends := make([]End, 1+rng.IntN(4))
		refs := make([][2]QueueRef, len(ends))
		attach := func(e int, prefill int) {
			var pre []Entry
			for range prefill {
				lane := LaneNormal
				if rng.IntN(4) == 0 {
					lane = LaneUrgent
				}
				it := randItem()
				pre = append(pre, Entry{ID: EntryID(it.ID), Lane: lane, Items: []EntryItem{it}})
				if it.Marks&MarkPush != 0 {
					stats.prefilled++
				}
			}
			capacity, kind := 2+rng.IntN(6), rng.IntN(3)
			switch kind {
			case 1:
				stats.split++
			case 2:
				stats.evicting++
			}
			for k, w := range ws {
				q := testQueue(kind, capacity)
				for _, e := range pre {
					e.Items = ownItems(e.Items)
					q.Push(e)
				}
				refs[e][k] = w.attach(ends[e], q)
			}
		}
		for e := range ends {
			ends[e] = End{kind: ExchangeLink, number: uint64(e + 1), generation: 1}
			attach(e, 0)
		}
		for op := range 150 {
			fillPushQ(ws[1], groups, top)
			g := groups[rng.IntN(len(groups))]
			e := rng.IntN(len(ends))
			what := ""
			var got [2]string
			switch r := rng.IntN(100); {
			case r < 40:
				what = "send"
				var items []EntryItem
				for range 1 + rng.IntN(3) {
					items = append(items, randItem())
				}
				lane := LaneNormal
				if rng.IntN(5) == 0 {
					lane = LaneUrgent
				}
				for k, w := range ws {
					a := w.Enqueue(ends[e], Entry{ID: EntryID(nextID), Lane: lane, Items: ownItems(items)})
					got[k] = fmt.Sprint(a)
					if k != 0 {
						continue
					}
					for j, rc := range a.Items {
						if items[j].Marks&MarkPush == 0 || items[j].Marks&MarkSolicited != 0 || rc.Fate != QueueFull {
							continue
						}
						if rc.Recovery == RecoverNone {
							stats.kept++
						} else {
							stats.unpushed++
						}
					}
				}
			case r < 58:
				what = "pop"
				for k, w := range ws {
					if b, ok, err := w.Poll(refs[e][k]); err == nil && ok {
						b, mode := w.Finalize(refs[e][k], b)
						if mode == WriteBytes {
							w.Done(refs[e][k], b, WriteOK, clock())
						}
					}
				}
			case r < 68:
				what = "holding"
				b := randBits(rng)
				for _, w := range ws {
					w.notePeerHas(ends[e], g, b)
				}
			case r < 76:
				what = "call pushQueued"
				i := uint32(rng.IntN(top))
				we := ws[0].endOfEnd(ends[e])
				if we == nil {
					continue
				}
				we.mu.Lock()
				had := we.pushQ.has(g, i)
				want := pushQueuedScan(we, g, i)
				if got := ws[0].pushQueued(we, g, i); got != want {
					we.mu.Unlock()
					t.Fatalf("trial %d op %d: end %d chunk %x/%d: pushQueued %v, the scan %v", trial, op, e+1, g, i, got, want)
				}
				switch {
				case !had:
					stats.lacked++
				case want:
					stats.found++
				default:
					stats.missed++
					if we.pushQ.has(g, i) {
						we.mu.Unlock()
						t.Fatalf("trial %d op %d: end %d chunk %x/%d: pushQ keeps a chunk the scan found no push of", trial, op, e+1, g, i)
					}
				}
				we.mu.Unlock()
			case r < 81:
				what = "attach"
				attach(e, rng.IntN(4))
			case r < 84:
				what = "detach"
				for k, w := range ws {
					w.detach(refs[e][k])
				}
			case r < 86:
				what = "close"
				for _, w := range ws {
					w.close(ends[e])
				}
			case r < 92:
				what = "expire"
				for _, we := range ws[0].endList() {
					we.mu.Lock()
					if len(we.pushQ) > max(askedRebuild, 2*we.pushQKept) {
						stats.built++
					}
					we.mu.Unlock()
				}
				for _, w := range ws {
					w.noteExpired(g)
					w.forgetGroup(g)
				}
			case r < 96:
				what = "the window passes"
				for _, w := range ws {
					w.forgetExpired(g)
				}
			default:
				what = "discard"
				holdings := rng.IntN(2) == 0
				for k, w := range ws {
					n := w.discardQueued(g, holdings)
					got[k] = fmt.Sprint(n)
					if k == 0 && n > 0 {
						stats.gone++
					}
				}
			}
			if got[0] != got[1] {
				t.Fatalf("trial %d op %d (%s): by pushQ %s, by the scan %s", trial, op, what, got[0], got[1])
			}
			if a, b := fmt.Sprint(reports[0]), fmt.Sprint(reports[1]); a != b {
				t.Fatalf("trial %d op %d (%s): reports by pushQ %s, by the scan %s", trial, op, what, a, b)
			}
			for k := range reports {
				reports[k] = reports[k][:0]
			}
			for x := range ends {
				if qa, qb := queueItems(ws[0], ends[x]), queueItems(ws[1], ends[x]); qa != qb {
					t.Fatalf("trial %d op %d (%s): end %d's queue by pushQ %s, by the scan %s", trial, op, what, x+1, qa, qb)
				}
				for _, gg := range groups {
					for i := range uint32(top) {
						if a, b := ws[0].pushedTo(ends[x], gg, i), ws[1].pushedTo(ends[x], gg, i); a != b {
							t.Fatalf("trial %d op %d (%s): end %d chunk %x/%d pushed %v by pushQ, %v by the scan", trial, op, what, x+1, gg, i, a, b)
						}
					}
				}
				we := ws[0].endOfEnd(ends[x])
				if we == nil {
					continue
				}
				we.mu.Lock()
				for _, gg := range groups {
					for i := range uint32(top) {
						if pushQueuedScan(we, gg, i) && !we.pushQ.has(gg, i) {
							we.mu.Unlock()
							t.Fatalf("trial %d op %d (%s): end %d's queue holds a push of %x/%d that pushQ lacks", trial, op, what, x+1, gg, i)
						}
					}
				}
				we.mu.Unlock()
			}
		}
	}
	t.Logf("pushQueued called: %d answered by pushQ alone, %d found by the scan, %d not (pushQ let go of them); refused pushes kept pushed by a queued copy %d, unpushed %d; pops that unpushed projected pushes %d; pushes prefilled %d; pushQ made again %d; queues splitting %d, evicting %d; discards that took entries %d",
		stats.lacked, stats.found, stats.missed, stats.kept, stats.unpushed, stats.projected, stats.prefilled, stats.built, stats.split, stats.evicting, stats.gone)
	if stats.lacked < 500 || stats.found < 200 || stats.missed < 100 || stats.kept < 100 || stats.unpushed < 500 || stats.projected < 100 ||
		stats.prefilled < 100 || stats.built < 50 || stats.split < 50 || stats.evicting < 50 || stats.gone < 50 {
		t.Fatalf("the draw reached too few of the cases it names: %+v", stats)
	}
}
