package seacast

import "sync"

// Queue is an end's passive storage: two lanes of physical entries and the rule that decides
// whether a push takes a place. Only the writer calls it, under the queue's own lock (the writer's
// peer lock): no method takes the lock again.
type Queue interface {
	sync.Locker
	// Len is the number of entries on lane.
	Len(lane Lane) int
	// At is the entry at position i of lane, the entries kept in the order they were pushed. It
	// shares its items with the stored entry: a caller changes an entry only through Replace, never
	// its items in place. At is a pure read, which the writer calls as often as it needs.
	At(lane Lane, i int) Entry
	// Push stores one physical entry on its lane, or refuses it.
	Push(e Entry) PushResult
	// Remove takes the entry at position i of lane out of the queue and returns it.
	Remove(lane Lane, i int) Entry
	// Replace puts e in place of the entry at position i of lane.
	Replace(lane Lane, i int, e Entry)
	// WireSize is the bytes e takes on the wire to end, with the header a write to end would carry.
	WireSize(end End, e Entry) int
}

// NewQueue is the library's queue: capacity places over both lanes, refused when full, nothing
// evicted. An owed answer the writer replays (MarkReplay) is admitted only below capacity in all,
// and takes no place from another entry: the others are counted without it, by a count Push, Remove
// and Replace keep (At's contract). wireSize prices an entry for the byte room; nil prices every
// entry at zero.
func NewQueue(capacity int, wireSize func(End, Entry) int) Queue {
	q := &boundedQueue{capacity: capacity, wireSize: wireSize}
	for l := range q.lanes {
		q.lanes[l] = make([]Entry, 0, min(capacity, 8))
	}
	return q
}

type boundedQueue struct {
	sync.Mutex
	capacity int
	lanes    [2][]Entry
	// replays is how many of the normal lane's entries are owed answers replayed (Entry.replay),
	// which a full queue's Push counts the others without. Push, Remove and Replace keep it.
	replays  int
	wireSize func(End, Entry) int
}

func (q *boundedQueue) Len(lane Lane) int         { return len(q.lanes[lane]) }
func (q *boundedQueue) At(lane Lane, i int) Entry { return q.lanes[lane][i] }

func (q *boundedQueue) Push(e Entry) PushResult {
	if n := len(q.lanes[LaneNormal]) + len(q.lanes[LaneUrgent]); n >= q.capacity {
		if e.replay() || n-q.replays >= q.capacity {
			return PushResult{}
		}
	}
	q.lanes[e.Lane] = append(q.lanes[e.Lane], e)
	q.countReplay(e.Lane, e, 1)
	return PushResult{Stored: true}
}

func (q *boundedQueue) Remove(lane Lane, i int) Entry {
	l := q.lanes[lane]
	e := l[i]
	copy(l[i:], l[i+1:])
	l[len(l)-1] = Entry{}
	q.lanes[lane] = l[:len(l)-1]
	q.countReplay(lane, e, -1)
	return e
}

func (q *boundedQueue) Replace(lane Lane, i int, e Entry) {
	q.countReplay(lane, q.lanes[lane][i], -1)
	q.lanes[lane][i] = e
	q.countReplay(lane, e, 1)
}

// countReplay adds d to replays when e, on lane, is a replay on the normal lane.
func (q *boundedQueue) countReplay(lane Lane, e Entry, d int) {
	if lane == LaneNormal && e.replay() {
		q.replays += d
	}
}

func (q *boundedQueue) WireSize(end End, e Entry) int {
	if q.wireSize == nil {
		return 0
	}
	return q.wireSize(end, e)
}
