package seacast

// The byte room before its timers became a heap, kept as the reference that TestByteRoomMatchesReference
// (writerroomdiff_test.go) holds the room to. It is room.go at seacast-go 6007582 from NewByteRoom to the
// end, with its names changed and nothing else (then gofmt, which realigns one comment):
//
//	git show 6007582:room.go | awk '/^\/\/ NewByteRoom is/{p=1} p' | sed -E 's/\bNewByteRoom\b/newRefByteRoom/g;
//	  s/\bbyteRoom\b/refByteRoom/g; s/\broomEnd\b/refRoomEnd/g; s/\broomTimer\b/refRoomTimer/g;
//	  s/\bbyteGrant\b/refByteGrant/g; s/\broomEnv\b/refRoomEnv/g'

import (
	"cmp"
	"slices"
	"sync"
	"time"
)

// newRefByteRoom is seacast.md §4.11's window: bytes of chunks in flight to all peers together (W_BYTES),
// each copy's room back at the peer's holding or after timeout (WINDOW_TIMEOUT) on now's clock.
// deadlineChanged, when given, is called when the earliest deadline changes; it must not block.
func newRefByteRoom(bytes int, timeout time.Duration, now func() time.Time, deadlineChanged func()) TimedRoom {
	return &refByteRoom{w: NewWindow[uint64](bytes, timeout), now: now, changed: deadlineChanged,
		keys: map[QueueRef]uint64{}, ends: map[uint64]*refRoomEnd{}, flights: map[windowKey[uint64]]Flight{}}
}

type refByteRoom struct {
	mu      sync.Mutex
	w       *Window[uint64]
	now     func() time.Time
	changed func()
	keys    map[QueueRef]uint64
	ends    map[uint64]*refRoomEnd
	next    uint64
	timers  []refRoomTimer               // armed, in the order armed
	flights map[windowKey[uint64]]Flight // each copy in flight, as it left
	at      time.Time                    // the time the window's env reports while a call settles
	current uint64                       // the end whose timer Tick is running
}

type refRoomEnd struct {
	events  RoomEvents
	writing bool
}

type refRoomTimer struct {
	due time.Time
	t   WindowTimer[uint64]
}

// refByteGrant is the bytes a writer took.
type refByteGrant int

func (r *refByteRoom) Open(q QueueRef, events RoomEvents) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.keys[q]; ok {
		return
	}
	r.next++
	r.keys[q] = r.next
	r.ends[r.next] = &refRoomEnd{events: events}
}

func (r *refByteRoom) Before(QueueRef, bool) RoomWait { return nil }

func (r *refByteRoom) Take(q QueueRef, _ Grant, need int) (Grant, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	k, ok := r.keys[q]
	if !ok {
		return nil, false
	}
	if need == 0 {
		return refByteGrant(0), true // nothing to reserve: an entry priced at nothing takes no room
	}
	r.at = r.now()
	if !r.w.AcquireRoom(refRoomEnv{r}, k, need) {
		return nil, false
	}
	return refByteGrant(need), true
}

func (r *refByteRoom) Settle(q QueueRef, grant Grant, sent []Flight, at time.Time) {
	g, _ := grant.(refByteGrant)
	r.mu.Lock()
	defer r.mu.Unlock()
	before, had := r.deadline()
	k, ok := r.keys[q]
	r.at = at
	left := int(g)
	if ok {
		for _, f := range sent {
			if f.Bytes == 0 {
				continue // priced at nothing: not in flight
			}
			key := windowKey[uint64]{k, f.Group, f.Index}
			if _, dup := r.w.sent[key]; !dup {
				r.flights[key] = f
			}
			r.w.TrackInFlight(refRoomEnv{r}, k, f.Group, f.Index, f.Bytes)
			left -= f.Bytes
		}
	}
	if left > 0 {
		r.w.FreeRoom(refRoomEnv{r}, left)
	}
	r.notify(before, had)
}

func (r *refByteRoom) Leave(q QueueRef) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if k, ok := r.keys[q]; ok {
		r.w.LeaveLine(refRoomEnv{r}, k)
	}
}

func (r *refByteRoom) Writing(q QueueRef, pending bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	k, ok := r.keys[q]
	if !ok {
		return
	}
	r.ends[k].writing = pending
	if pending {
		r.w.WriteWaits(refRoomEnv{r}, k)
	} else {
		r.w.wakeFront(refRoomEnv{r})
	}
}

func (r *refByteRoom) Release(q QueueRef, g GroupID, indices []uint32, at time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	k, ok := r.keys[q]
	if !ok {
		return
	}
	before, had := r.deadline()
	r.at = at
	for _, i := range indices {
		r.w.Release(refRoomEnv{r}, k, g, i)
		delete(r.flights, windowKey[uint64]{k, g, i})
	}
	r.notify(before, had)
}

func (r *refByteRoom) Close(q QueueRef) {
	r.mu.Lock()
	defer r.mu.Unlock()
	k, ok := r.keys[q]
	if !ok {
		return
	}
	before, had := r.deadline()
	r.at = r.now()
	r.w.Close(refRoomEnv{r}, k)
	var out []windowKey[uint64]
	for key := range r.flights {
		if key.p == k {
			out = append(out, key)
		}
	}
	slices.SortFunc(out, func(a, b windowKey[uint64]) int {
		return cmp.Or(cmp.Compare(a.g, b.g), cmp.Compare(a.i, b.i))
	})
	en := r.ends[k]
	for _, key := range out {
		f := r.flights[key]
		delete(r.flights, key)
		if en != nil && en.events.TimedOut != nil {
			en.events.TimedOut(f, r.at)
		}
	}
	delete(r.keys, q)
	delete(r.ends, k)
	r.notify(before, had)
}

// Deadline is the earliest timeout of a copy still in flight.
func (r *refByteRoom) Deadline() (time.Time, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.deadline()
}

func (r *refByteRoom) deadline() (time.Time, bool) {
	var at time.Time
	ok := false
	for _, t := range r.timers {
		if r.live(t) && (!ok || t.due.Before(at)) {
			at, ok = t.due, true
		}
	}
	return at, ok
}

// live says whether t's copy is still in flight, sent at the time t names.
func (r *refByteRoom) live(t refRoomTimer) bool {
	c, ok := r.w.sent[windowKey[uint64]{t.t.Peer, t.t.Group, t.t.Index}]
	return ok && c.at.Equal(t.t.At)
}

// Tick runs the timeouts due by now, earliest first, in the order armed on a tie.
func (r *refByteRoom) Tick(now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	before, had := r.deadline()
	var due, rest []refRoomTimer
	for _, t := range r.timers {
		switch {
		case !r.live(t):
		case !t.due.After(now):
			due = append(due, t)
		default:
			rest = append(rest, t)
		}
	}
	r.timers = rest
	slices.SortStableFunc(due, func(a, b refRoomTimer) int { return a.due.Compare(b.due) })
	for _, t := range due {
		r.at, r.current = t.due, t.t.Peer
		r.w.Timer(refRoomEnv{r}, t.t)
	}
	r.notify(before, had)
}

func (r *refByteRoom) notify(before time.Time, had bool) {
	if r.changed == nil {
		return
	}
	after, has := r.deadline()
	if had != has || !before.Equal(after) {
		r.changed()
	}
}

// refRoomEnv is the window's view of the room, under the room's lock.
type refRoomEnv struct{ r *refByteRoom }

func (e refRoomEnv) Now() time.Time { return e.r.at }
func (e refRoomEnv) After(d time.Duration, t WindowTimer[uint64]) {
	e.r.timers = append(e.r.timers, refRoomTimer{t.At.Add(d), t})
}
func (e refRoomEnv) Writing(k uint64) bool { return e.r.ends[k] != nil && e.r.ends[k].writing }
func (e refRoomEnv) Wake(k uint64) {
	if en := e.r.ends[k]; en != nil && en.events.Wake != nil {
		en.events.Wake()
	}
}
func (e refRoomEnv) TimedOut(g GroupID, i uint32) {
	// The window calls this from Timer only, for the timer Tick is running.
	key := windowKey[uint64]{e.r.current, g, i}
	f := e.r.flights[key]
	delete(e.r.flights, key)
	if en := e.r.ends[e.r.current]; en != nil && en.events.TimedOut != nil {
		en.events.TimedOut(f, e.r.at)
	}
}
