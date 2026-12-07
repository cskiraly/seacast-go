package seacast

import (
	"cmp"
	"slices"
	"time"
)

// The window, in bytes (seacast.md §4.11, on seacast-lite.md §7.1's line): one window per node
// over the chunk bytes in flight to all its peers together, about one round trip of its uplink. A
// peer's writer chooses its entry first, then takes room for the chunk's bytes on the wire
// (AcquireRoom); the room then travels with the chunk (TrackInFlight) until the peer is known to
// hold it (Release), WINDOW_TIMEOUT passes (Timer), or the connection closes (Close). Control
// takes no room, and an empty window always takes one chunk, so a chunk larger than the window is
// not stuck. The writers waiting for room form one line over the peers, first come first served,
// and keep their place while they wait; a writer whose write has not completed keeps its place
// but not the front (front), so a peer that stops reading cannot hold every free byte.
//
// The writer itself (§4.11's next_to_send: the queues, the choice of §4.12, filter_entry) is not
// here. Every call, and every timer's return, comes on one goroutine.

// WindowEnv is what the window reads of the writers and asks of the binding.
type WindowEnv[P cmp.Ordered] interface {
	Now() time.Time
	// After calls Window.Timer(t) on the window's goroutine once d has passed.
	After(d time.Duration, t WindowTimer[P])
	// Writing says whether p's writer has a write that has not completed (seacast-lite.md §7.3's
	// writing).
	Writing(p P) bool
	// Wake makes p's writer try again.
	Wake(p P)
	// TimedOut tells of a copy whose room timed out: at its source that acknowledges the chunk
	// (§4.7's origin_acked, for a group it publishes).
	TimedOut(g GroupID, i uint32)
}

// WindowTimer names a copy's WINDOW_TIMEOUT: the binding calls Window.Timer with it after the
// delay WindowEnv.After got.
type WindowTimer[P cmp.Ordered] struct {
	Peer  P
	Group GroupID
	Index uint32
	At    time.Time // when the copy was sent: a later copy's timer is another
}

type windowKey[P cmp.Ordered] struct {
	p P
	g GroupID
	i uint32
}

type windowCopy struct {
	at   time.Time
	need int
}

// Window is the node's window in bytes.
type Window[P cmp.Ordered] struct {
	bytes    int           // W_BYTES
	timeout  time.Duration // WINDOW_TIMEOUT
	inFlight int
	waiters  []P
	sent     map[windowKey[P]]windowCopy
}

// NewWindow is an empty window of wBytes (W_BYTES: seacast-lite.md's W slots of CHUNK_BYTES) whose
// copies time out after timeout (WINDOW_TIMEOUT).
func NewWindow[P cmp.Ordered](wBytes int, timeout time.Duration) *Window[P] {
	return &Window[P]{bytes: wBytes, timeout: timeout, sent: map[windowKey[P]]windowCopy{}}
}

// InFlight is the bytes taken: held by a writer for the chunk it is about to send, or travelling.
func (w *Window[P]) InFlight() int { return w.inFlight }

// Waiting says whether p's writer is in the line.
func (w *Window[P]) Waiting(p P) bool { return slices.Contains(w.waiters, p) }

// front is seacast-lite.md §7.1's: the first in line whose writer can write.
func (w *Window[P]) front(env WindowEnv[P]) (P, bool) {
	for _, q := range w.waiters {
		if !env.Writing(q) {
			return q, true
		}
	}
	var none P
	return none, false
}

// wakeFront: room is free, so the first in line that can write tries again.
func (w *Window[P]) wakeFront(env WindowEnv[P]) {
	if w.inFlight >= w.bytes {
		return
	}
	if q, ok := w.front(env); ok {
		env.Wake(q)
	}
}

// WriteWaits is write_waits: p's write has not completed, so the line skips p, and the first
// writer in line that can write tries again, if room is free.
func (w *Window[P]) WriteWaits(env WindowEnv[P], p P) {
	if w.Waiting(p) {
		w.wakeFront(env)
	}
}

// AcquireRoom is acquire_room: true when p's writer may send need bytes now, false when it waits
// in line, keeping its place.
func (w *Window[P]) AcquireRoom(env WindowEnv[P], p P, need int) bool {
	fits := w.inFlight+need <= w.bytes || w.inFlight == 0
	if q, ok := w.front(env); fits && (!ok || q == p) {
		w.remove(p)
		w.inFlight += need
		w.wakeFront(env) // room remains: the next in line tries too
		return true
	}
	if !w.Waiting(p) {
		w.waiters = append(w.waiters, p)
	}
	return false
}

func (w *Window[P]) remove(p P) bool {
	i := slices.Index(w.waiters, p)
	if i < 0 {
		return false
	}
	w.waiters = slices.Delete(w.waiters, i, i+1)
	return true
}

// LeaveLine is leave_line: p's writer has nothing to send now.
func (w *Window[P]) LeaveLine(env WindowEnv[P], p P) {
	if w.remove(p) {
		w.wakeFront(env)
	}
}

// TrackInFlight is track_in_flight: the room now travels with chunk i of g, sent to p. A second
// copy still in flight gives its room back at once.
func (w *Window[P]) TrackInFlight(env WindowEnv[P], p P, g GroupID, i uint32, need int) {
	k := windowKey[P]{p, g, i}
	if _, ok := w.sent[k]; ok {
		w.FreeRoom(env, need)
		return
	}
	now := env.Now()
	w.sent[k] = windowCopy{now, need}
	env.After(w.timeout, WindowTimer[P]{p, g, i, now})
}

// Release is window_release: p holds chunk i of g, from anyone (§4.3).
func (w *Window[P]) Release(env WindowEnv[P], p P, g GroupID, i uint32) {
	k := windowKey[P]{p, g, i}
	if e, ok := w.sent[k]; ok {
		delete(w.sent, k)
		w.FreeRoom(env, e.need)
	}
}

// Timer is window_timeout: no holding came for the copy in time, so its room goes back.
func (w *Window[P]) Timer(env WindowEnv[P], t WindowTimer[P]) {
	k := windowKey[P]{t.Peer, t.Group, t.Index}
	if e, ok := w.sent[k]; ok && e.at.Equal(t.At) {
		delete(w.sent, k)
		w.FreeRoom(env, e.need)
		env.TimedOut(t.Group, t.Index)
	}
}

// FreeRoom is free_room: need bytes back, and the first writer in line that can write tries again.
func (w *Window[P]) FreeRoom(env WindowEnv[P], need int) {
	w.inFlight -= need
	w.wakeFront(env)
}

// Close is p's connection closing: its writer leaves the line, and the room of its copies in
// flight goes back (seacast-lite.md §7.1).
func (w *Window[P]) Close(env WindowEnv[P], p P) {
	w.LeaveLine(env, p)
	var ks []windowKey[P]
	for k := range w.sent {
		if k.p == p {
			ks = append(ks, k)
		}
	}
	slices.SortFunc(ks, func(a, b windowKey[P]) int {
		return cmp.Or(cmp.Compare(a.g, b.g), cmp.Compare(a.i, b.i))
	})
	for _, k := range ks {
		e := w.sent[k]
		delete(w.sent, k)
		w.FreeRoom(env, e.need)
	}
}
