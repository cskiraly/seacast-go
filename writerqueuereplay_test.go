package seacast

import (
	"fmt"
	"math/rand/v2"
	"testing"
)

// scanQueue is the library's queue as it was before it counted its replays: a full queue's Push
// scans the normal lane for them. It is the reference of TestBoundedQueueMatchesScan.
type scanQueue struct {
	capacity int
	lanes    [2][]Entry
}

func (q *scanQueue) Push(e Entry) PushResult {
	if n := len(q.lanes[LaneNormal]) + len(q.lanes[LaneUrgent]); n >= q.capacity {
		if e.replay() {
			return PushResult{}
		}
		for _, x := range q.lanes[LaneNormal] {
			if x.replay() {
				n--
			}
		}
		if n >= q.capacity {
			return PushResult{}
		}
	}
	q.lanes[e.Lane] = append(q.lanes[e.Lane], e)
	return PushResult{Stored: true}
}

func (q *scanQueue) Remove(lane Lane, i int) Entry {
	e := q.lanes[lane][i]
	q.lanes[lane] = append(q.lanes[lane][:i:i], q.lanes[lane][i+1:]...)
	return e
}

func (q *scanQueue) Replace(lane Lane, i int, e Entry) { q.lanes[lane][i] = e }

// TestBoundedQueueMatchesScan drives the library's queue and scanQueue through the same random
// pushes (replays and not, on both lanes, entries with no item, and entries mixing replayed and
// other items), removals and replacements (which may make an entry a replay or stop it being one),
// and checks that every push gets the same answer, that the lanes hold the same entries, and that
// the queue's count of replays equals a count of its normal lane.
func TestBoundedQueueMatchesScan(t *testing.T) {
	rng := rand.New(rand.NewPCG(649, 5))
	entry := func(id int) Entry {
		e := Entry{ID: EntryID(id), Lane: LaneNormal}
		if rng.IntN(4) == 0 {
			e.Lane = LaneUrgent
		}
		switch rng.IntN(5) {
		case 0: // no item
		case 1, 2: // a replay: every item marked
			for range 1 + rng.IntN(2) {
				e.Items = append(e.Items, EntryItem{ID: ItemID(id), Marks: MarkReplay})
			}
		case 3: // replayed and not
			e.Items = []EntryItem{{ID: ItemID(id), Marks: MarkReplay}, {ID: ItemID(id)}}
		default:
			e.Items = []EntryItem{{ID: ItemID(id), Marks: MarkSolicited}}
		}
		return e
	}
	text := func(lanes [2][]Entry) string {
		return fmt.Sprint(lanes[0], lanes[1])
	}
	var stored, refused, full, fullStored int
	for trial := range 500 {
		capacity := 1 + rng.IntN(6)
		q := NewQueue(capacity, nil).(*boundedQueue)
		ref := &scanQueue{capacity: capacity}
		for op := range 60 {
			id := trial*1000 + op
			switch r := rng.IntN(10); {
			case r < 6:
				e := entry(id)
				atFull := len(q.lanes[0])+len(q.lanes[1]) >= capacity
				a, b := q.Push(e), ref.Push(e)
				if a.Stored != b.Stored || len(a.Evicted) != 0 {
					t.Fatalf("trial %d op %d: push %+v: stored %v, the scan %v", trial, op, e, a.Stored, b.Stored)
				}
				if atFull {
					full++
					if a.Stored {
						fullStored++ // the replays left room
					}
				}
				if a.Stored {
					stored++
				} else {
					refused++
				}
			case r < 8:
				lane := Lane(rng.IntN(2))
				if n := len(ref.lanes[lane]); n > 0 {
					i := rng.IntN(n)
					if a, b := q.Remove(lane, i), ref.Remove(lane, i); fmt.Sprint(a) != fmt.Sprint(b) {
						t.Fatalf("trial %d op %d: Remove gave %+v, the scan %+v", trial, op, a, b)
					}
				}
			default:
				lane := Lane(rng.IntN(2))
				if n := len(ref.lanes[lane]); n > 0 {
					i := rng.IntN(n)
					e := entry(id)
					e.Lane = lane
					q.Replace(lane, i, e)
					ref.Replace(lane, i, e)
				}
			}
			if a, b := text(q.lanes), text(ref.lanes); a != b {
				t.Fatalf("trial %d op %d: lanes %s, the scan's %s", trial, op, a, b)
			}
			n := 0
			for _, x := range q.lanes[LaneNormal] {
				if x.replay() {
					n++
				}
			}
			if q.replays != n {
				t.Fatalf("trial %d op %d: replays %d, the normal lane holds %d", trial, op, q.replays, n)
			}
		}
	}
	t.Logf("pushes stored %d, refused %d; at a full queue %d, of which stored past the replays %d", stored, refused, full, fullStored)
	if stored < 1000 || refused < 1000 || full < 2000 || fullStored < 300 {
		t.Fatalf("the draw reached too few of the cases it names: stored %d, refused %d, full %d, stored at full %d", stored, refused, full, fullStored)
	}
}
