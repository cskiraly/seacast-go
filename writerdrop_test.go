package seacast

import (
	"cmp"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

// TestDropStopAsksMatchesScan runs two writers through the same random operations: sends of asks
// (the host's stock asks and probes among them), chunks and relations; pops; the drops of a group's
// and of a cell's asks, and of a tie's; queues attached (some with entries already), detached and
// closed; expiries and their window's end. One writer drops a group's and a cell's asks by asked,
// the other by scanning every queue, as dropQueuedAsks and dropCellAsks did before asked
// (dropAsks with their old predicates). Each drop must take the same asks, and after each operation
// the two writers' queues must hold the same items. Each queue's asked must hold the group of every
// ask it holds that stop-pull drops, and lose a group at its window's end once it holds none of it.
func TestDropStopAsksMatchesScan(t *testing.T) {
	rng := rand.New(rand.NewPCG(649, 2))
	clock := func() time.Time { return time.Unix(100, 0) }
	var stats struct{ drops, took, passed, prefilled, pruned, kept int }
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
			capacity := 2 + rng.IntN(8)
			for k, w := range ws {
				q := NewQueue(capacity, nil)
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
				for _, w := range ws {
					w.noteExpired(g)
					w.forgetGroup(g)
				}
			default:
				what = "the window passes"
				for _, w := range ws {
					w.forgetExpired(g)
				}
				// asked keeps g only where the queue still holds an ask of g that stop-pull drops.
				for _, we := range ws[0].endList() {
					we.mu.Lock()
					_, in := we.asked[g]
					holds := holdsStopAsk(we.q, g)
					we.mu.Unlock()
					if in && !holds {
						t.Fatalf("trial %d op %d: end %d's asked keeps %x past the window with no ask of it queued", trial, op, we.end.number, g)
					}
					if in {
						stats.kept++
					} else {
						stats.pruned++
					}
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
	t.Logf("drops %d, asks they took %d; queue-groups asked lacks (passed by) %d; prefilled queues %d; at the window's end, groups taken out %d, kept %d",
		stats.drops, stats.took, stats.passed, stats.prefilled, stats.pruned, stats.kept)
	if stats.drops < 1000 || stats.took < 1000 || stats.passed < 1000 || stats.prefilled < 100 || stats.pruned < 100 || stats.kept < 10 {
		t.Fatalf("the draw reached too few of the cases it names: %+v", stats)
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
