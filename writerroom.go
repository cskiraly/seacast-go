package seacast

import (
	"cmp"
	"container/heap"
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
		keys: map[QueueRef]uint64{}, ends: map[uint64]*roomEnd{}, flights: map[windowKey[uint64]]Flight{},
		owner: map[windowKey[uint64]]roomTimer{}, ghosts: map[windowKey[uint64]][]roomTimer{}, compactAt: 64}
}

// The room's timers. A copy's timer is live while the copy is in flight; Deadline is the earliest live
// timer's due time, and Tick runs the live ones due, earliest first and in the order armed on a tie.
// The timers are a heap on (due, order armed). A dead timer leaves it when it comes to the top, and when
// the entries beyond the live timers are most the heap is rebuilt without them, so each timer costs a
// push, a pop and a share of a rebuild.
//
// The room behaves as the list it replaced (every timer in the order armed, the dead dropped at each
// Tick, Deadline the first earliest live one), given that every time it is given comes from one clock,
// all carrying a monotonic reading or none (time.Now in a process, or in a synctest bubble), so that
// time.Compare orders them, its due times too (time.Add keeps a monotonic reading unless the timeout
// nears a Duration's limit, about 292 years), and that its callbacks return.
//
// Which timer runs a copy's timeout is the first armed among the live timers naming it. A copy sent
// again at the very time of an earlier copy of the same chunk to the same peer has the same due time,
// and the earlier copy's timer, which the list kept until the next Tick, names it too: that timer runs
// the timeout. owner holds the timer that runs each copy's timeout, and ghosts holds, for each copy that
// ended by its peer's holding since the last Tick, the timer that would have run its timeout; a copy
// sent again at the same time takes that timer back. Tick ends every ghost, as the list dropped every
// dead timer at a Tick.
type byteRoom struct {
	mu        sync.Mutex
	w         *Window[uint64]
	now       func() time.Time
	changed   func()
	keys      map[QueueRef]uint64
	ends      map[uint64]*roomEnd
	next      uint64
	timers    roomTimers                        // armed: earliest due first, then the order armed
	compactAt int                               // the entries beyond the live timers, above half the heap, that make it rebuild
	armed     uint64                            // the timers armed so far: the next one's place in that order
	owner     map[windowKey[uint64]]roomTimer   // each copy in flight: the timer that runs its timeout
	ghosts    map[windowKey[uint64]][]roomTimer // copies released since the last Tick: their timers
	flights   map[windowKey[uint64]]Flight      // each copy in flight, as it left
	at        time.Time                         // the time the window's env reports while a call settles
	current   uint64                            // the end whose timer Tick is running
}

type roomEnd struct {
	events  RoomEvents
	writing bool
}

type roomTimer struct {
	due time.Time
	seq uint64 // its place in the order armed
	t   WindowTimer[uint64]
}

func (t roomTimer) key() windowKey[uint64] { return windowKey[uint64]{t.t.Peer, t.t.Group, t.t.Index} }

// roomTimers is container/heap's: the earliest due first, the first armed on a tie.
type roomTimers []roomTimer

func (h roomTimers) Len() int { return len(h) }
func (h roomTimers) Less(i, j int) bool {
	if c := h[i].due.Compare(h[j].due); c != 0 {
		return c < 0
	}
	return h[i].seq < h[j].seq
}
func (h roomTimers) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *roomTimers) Push(x any)   { *h = append(*h, x.(roomTimer)) }
func (h *roomTimers) Pop() any {
	old := *h
	t := old[len(old)-1]
	old[len(old)-1] = roomTimer{}
	*h = old[:len(old)-1]
	return t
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
		key := windowKey[uint64]{k, g, i}
		if _, ok := r.w.sent[key]; ok {
			if t, ok := r.owner[key]; ok {
				r.ghosts[key] = append(r.ghosts[key], t)
			}
			delete(r.owner, key)
		}
		r.w.Release(roomEnv{r}, k, g, i)
		delete(r.flights, key)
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
		delete(r.owner, key) // k is never used again, so no copy of this key is sent again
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

// deadline drops the dead timers at the heap's top, or all of them once they are most; the one left at
// the top is the earliest live. Each copy in flight has one owner and its timer in the heap, so the
// heap's entries beyond the owners are dead timers or second copies of a timer taken back.
func (r *byteRoom) deadline() (time.Time, bool) {
	if extra := len(r.timers) - len(r.owner); extra > r.compactAt && extra > len(r.timers)/2 {
		r.compact()
	}
	for len(r.timers) > 0 && !r.live(r.timers[0]) {
		heap.Pop(&r.timers)
	}
	if len(r.timers) == 0 {
		return time.Time{}, false
	}
	return r.timers[0].due, true
}

// compact rebuilds the heap from its live timers, one entry each. A dead timer dropped is never needed
// again, since a copy sent again takes a ghost's timer back by pushing it anew. That push leaves two
// equal entries when the first was still in the heap; Tick may run both, and the second finds the copy
// already timed out, as the list's second timer for it did.
func (r *byteRoom) compact() {
	kept := r.timers[:0]
	seen := make(map[uint64]struct{}, len(r.owner))
	for _, t := range r.timers {
		if _, dup := seen[t.seq]; !dup && r.live(t) {
			seen[t.seq] = struct{}{}
			kept = append(kept, t)
		}
	}
	clear(r.timers[len(kept):])
	r.timers = kept
	heap.Init(&r.timers)
}

// live says whether t's copy is still in flight, sent at the time t names, and t runs its timeout.
func (r *byteRoom) live(t roomTimer) bool {
	key := t.key()
	c, ok := r.w.sent[key]
	if !ok || !c.at.Equal(t.t.At) {
		return false
	}
	o, ok := r.owner[key]
	return ok && o.seq == t.seq
}

// Tick runs the timeouts due by now, earliest first, in the order armed on a tie.
func (r *byteRoom) Tick(now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	before, had := r.deadline()
	if len(r.ghosts) > 0 {
		r.ghosts = map[windowKey[uint64]][]roomTimer{}
	}
	var due []roomTimer
	for len(r.timers) > 0 {
		t := r.timers[0]
		if !r.live(t) {
			heap.Pop(&r.timers)
			continue
		}
		if t.due.After(now) {
			break
		}
		due = append(due, t)
		heap.Pop(&r.timers)
	}
	for _, t := range due {
		r.at, r.current = t.due, t.t.Peer
		r.w.Timer(roomEnv{r}, t.t)
		if _, ok := r.w.sent[t.key()]; !ok {
			delete(r.owner, t.key())
		}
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

// After arms t's timer, or takes back the timer of a copy of the same chunk to the same peer sent at the
// same time and released since the last Tick: the first armed of those runs the timeout.
func (e roomEnv) After(d time.Duration, t WindowTimer[uint64]) {
	r := e.r
	rt := roomTimer{t.At.Add(d), r.armed, t}
	r.armed++
	key := rt.key()
	if gs := r.ghosts[key]; len(gs) > 0 {
		kept := gs[:0]
		found := false
		for _, g := range gs {
			if !g.t.At.Equal(t.At) {
				kept = append(kept, g)
				continue
			}
			if !found || g.seq < rt.seq {
				rt, found = g, true
			}
		}
		if len(kept) == 0 {
			delete(r.ghosts, key)
		} else {
			r.ghosts[key] = kept
		}
	}
	r.owner[key] = rt
	heap.Push(&r.timers, rt)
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
