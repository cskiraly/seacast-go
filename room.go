package seacast

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"time"
)

// Room is what the writers of one node share before they write data: the window of seacast.md
// §4.11 in bytes, or a binding's own (Prysm's hose). The writer calls it under its peer lock, and a
// room takes its own lock inside that one; a room never calls back into a writer except through
// the events an end opened it with, which neither block nor lock a peer.
//
// A grant Before returned stays with the writer while it writes an urgent entry that came meanwhile,
// and goes back at its next pop or when its queue closes. With a room shared by count (a hose), a
// write that never ends would keep that grant from every other peer, so a binding that uses one
// bounds its writes in time, as Prysm's does with its stream's write deadline.
type Room interface {
	// Open starts an attached queue's use of the room.
	Open(q QueueRef, events RoomEvents)
	// Before is a wait to run, without locks, before data is chosen; nil when the room prices the
	// chosen entry instead (Take).
	Before(q QueueRef, eligibleData bool) RoomWait
	// Take reserves need bytes for the entry chosen, or puts the writer in line, keeping its
	// place; held is a grant Before returned.
	Take(q QueueRef, held Grant, need int) (Grant, bool)
	// Settle records what left with a grant: its unused part goes back. It copies what it keeps of
	// sent, which the writer reuses.
	Settle(q QueueRef, grant Grant, sent []Flight, at time.Time)
	// Leave takes an idle writer out of the line.
	Leave(q QueueRef)
	// Writing says whether the queue's writer has a write the transport has not completed.
	Writing(q QueueRef, pending bool)
	// Release is the peer holding chunks of group, from anyone: their flights end.
	Release(q QueueRef, group GroupID, indices []uint32, at time.Time)
	// Close ends the queue's use of the room: its waiters leave and its flights' room goes back. Each
	// flight still out times out at once (TimedOut): the close counts as its timeout, which a source
	// counts as the chunk's acknowledgement.
	Close(q QueueRef)
}

// ForgettingRoom is a room that keeps its own copy of what each peer holds, as a room that releases on
// newly held indices only does: Forget drops q's copy of g when the node forgets the peer's holding
// of g, so that a later holding names its indices anew.
type ForgettingRoom interface {
	Room
	Forget(q QueueRef, g GroupID)
}

// TimedRoom is a room whose timeouts run on the driver's clock: Tick runs the timeouts due by now,
// and Deadline is the earliest still live.
type TimedRoom interface {
	Room
	Deadline() (at time.Time, ok bool)
	Tick(now time.Time)
}

// Grant is a room's reservation, owned by the room; nil when none is held.
type Grant any

// RoomEvents are an end's callbacks: Wake makes its writer try again; TimedOut tells of a flight
// whose room went back with no holding in time, at its timeout or at its end's Close.
type RoomEvents struct {
	Wake     func()
	TimedOut func(Flight, time.Time)
}

// RoomWait waits for a grant, an urgent entry or the context's end.
type RoomWait func(ctx context.Context, urgent <-chan struct{}) (Grant, bool, error)

// Flight is one chunk that left with a grant.
type Flight struct {
	Item  ItemID
	Group GroupID
	Index uint32
	Bytes int
	Marks ChunkMarks
}

// NewByteRoom is seacast.md §4.11's window: bytes of chunks in flight to all peers together (W_BYTES),
// each copy's room back at the peer's holding or after timeout (WINDOW_TIMEOUT) on now's clock.
// deadlineChanged, when given, is called when the earliest deadline changes; it must not block.
func NewByteRoom(bytes int, timeout time.Duration, now func() time.Time, deadlineChanged func()) TimedRoom {
	return &byteRoom{w: NewWindow[uint64](bytes, timeout), now: now, changed: deadlineChanged,
		keys: map[QueueRef]uint64{}, ends: map[uint64]*roomEnd{}, flights: map[windowKey[uint64]]Flight{}}
}

type byteRoom struct {
	mu      sync.Mutex
	w       *Window[uint64]
	now     func() time.Time
	changed func()
	keys    map[QueueRef]uint64
	ends    map[uint64]*roomEnd
	next    uint64
	timers  []roomTimer                  // armed, in the order armed
	flights map[windowKey[uint64]]Flight // each copy in flight, as it left
	at      time.Time                    // the time the window's env reports while a call settles
	current uint64                       // the end whose timer Tick is running
}

type roomEnd struct {
	events  RoomEvents
	writing bool
}

type roomTimer struct {
	due time.Time
	t   WindowTimer[uint64]
}

// byteGrant is the bytes a writer took.
type byteGrant int

func (r *byteRoom) Open(q QueueRef, events RoomEvents) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.keys[q]; ok {
		return
	}
	r.next++
	r.keys[q] = r.next
	r.ends[r.next] = &roomEnd{events: events}
}

func (r *byteRoom) Before(QueueRef, bool) RoomWait { return nil }

func (r *byteRoom) Take(q QueueRef, _ Grant, need int) (Grant, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	k, ok := r.keys[q]
	if !ok {
		return nil, false
	}
	if need == 0 {
		return byteGrant(0), true // nothing to reserve: an entry priced at nothing takes no room
	}
	r.at = r.now()
	if !r.w.AcquireRoom(roomEnv{r}, k, need) {
		return nil, false
	}
	return byteGrant(need), true
}

func (r *byteRoom) Settle(q QueueRef, grant Grant, sent []Flight, at time.Time) {
	g, _ := grant.(byteGrant)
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
			r.w.TrackInFlight(roomEnv{r}, k, f.Group, f.Index, f.Bytes)
			left -= f.Bytes
		}
	}
	if left > 0 {
		r.w.FreeRoom(roomEnv{r}, left)
	}
	r.notify(before, had)
}

func (r *byteRoom) Leave(q QueueRef) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if k, ok := r.keys[q]; ok {
		r.w.LeaveLine(roomEnv{r}, k)
	}
}

func (r *byteRoom) Writing(q QueueRef, pending bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	k, ok := r.keys[q]
	if !ok {
		return
	}
	r.ends[k].writing = pending
	if pending {
		r.w.WriteWaits(roomEnv{r}, k)
	} else {
		r.w.wakeFront(roomEnv{r})
	}
}

func (r *byteRoom) Release(q QueueRef, g GroupID, indices []uint32, at time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	k, ok := r.keys[q]
	if !ok {
		return
	}
	before, had := r.deadline()
	r.at = at
	for _, i := range indices {
		r.w.Release(roomEnv{r}, k, g, i)
		delete(r.flights, windowKey[uint64]{k, g, i})
	}
	r.notify(before, had)
}

func (r *byteRoom) Close(q QueueRef) {
	r.mu.Lock()
	defer r.mu.Unlock()
	k, ok := r.keys[q]
	if !ok {
		return
	}
	before, had := r.deadline()
	r.at = r.now()
	r.w.Close(roomEnv{r}, k)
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
func (r *byteRoom) Deadline() (time.Time, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.deadline()
}

func (r *byteRoom) deadline() (time.Time, bool) {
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
func (r *byteRoom) live(t roomTimer) bool {
	c, ok := r.w.sent[windowKey[uint64]{t.t.Peer, t.t.Group, t.t.Index}]
	return ok && c.at.Equal(t.t.At)
}

// Tick runs the timeouts due by now, earliest first, in the order armed on a tie.
func (r *byteRoom) Tick(now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	before, had := r.deadline()
	var due, rest []roomTimer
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
	slices.SortStableFunc(due, func(a, b roomTimer) int { return a.due.Compare(b.due) })
	for _, t := range due {
		r.at, r.current = t.due, t.t.Peer
		r.w.Timer(roomEnv{r}, t.t)
	}
	r.notify(before, had)
}

func (r *byteRoom) notify(before time.Time, had bool) {
	if r.changed == nil {
		return
	}
	after, has := r.deadline()
	if had != has || !before.Equal(after) {
		r.changed()
	}
}

// roomEnv is the window's view of the room, under the room's lock.
type roomEnv struct{ r *byteRoom }

func (e roomEnv) Now() time.Time { return e.r.at }
func (e roomEnv) After(d time.Duration, t WindowTimer[uint64]) {
	e.r.timers = append(e.r.timers, roomTimer{t.At.Add(d), t})
}
func (e roomEnv) Writing(k uint64) bool { return e.r.ends[k] != nil && e.r.ends[k].writing }
func (e roomEnv) Wake(k uint64) {
	if en := e.r.ends[k]; en != nil && en.events.Wake != nil {
		en.events.Wake()
	}
}
func (e roomEnv) TimedOut(g GroupID, i uint32) {
	// The window calls this from Timer only, for the timer Tick is running.
	key := windowKey[uint64]{e.r.current, g, i}
	f := e.r.flights[key]
	delete(e.r.flights, key)
	if en := e.r.ends[e.r.current]; en != nil && en.events.TimedOut != nil {
		en.events.TimedOut(f, e.r.at)
	}
}
