package seacast

import (
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestByteRoomMatchesReference drives the byte room and its reference (writerroomref_test.go, the room
// before its timers became a heap) through the same random sequences of Open, Take, Settle, Release,
// Writing, Leave, Close, Tick and Deadline, and requires the same answers and the same events at every
// step: each Take's grant, each Deadline's time, each Wake, each TimedOut with its flight and time, and
// each call of deadlineChanged, in order, each callback named by its queue's attachment. A time is
// compared whole: its String (the wall reading, the zone's name and offset, the monotonic reading) and
// its location's identity.
//
// The room promises the reference's behaviour for times from one clock (writerroom.go), so each sequence
// keeps to one: in half the seeds every time is wall-only (as a synctest bubble's clock gives them), in
// the other half every time carries a monotonic reading (as time.Now gives them in a process).
//
// The sequences reach what a writer seldom does, so that a difference anywhere shows: few chunks, so that
// a copy is sent again to the same peer, also at the very time of an earlier copy and after its release;
// times that stand still and step back, Tick's too; wall-only times in another location, two of them
// with the same name and offset; flights priced at nothing; a grant left unused, overspent or kept across
// its queue's close; a queue closed and opened again. Odd seeds ask the deadline after every call, even
// ones only now and then, so that dead timers also pile up unasked; in every third seed the room
// rebuilds its heap as soon as the dead timers are most, where at the default it needs more than 64.
func TestByteRoomMatchesReference(t *testing.T) {
	seeds, steps := 6000, 400
	if testing.Short() {
		seeds = 300
	}
	for seed := 1; seed <= seeds; seed++ {
		roomDiffRun(t, int64(seed), steps, seed%4 >= 2)
	}
}

// roomDiffSide is one room under test with what it has told so far.
type roomDiffSide struct {
	room   TimedRoom
	log    []string
	grants map[QueueRef]Grant
}

func (s *roomDiffSide) events(q QueueRef, attachment int) RoomEvents {
	return RoomEvents{
		Wake: func() { s.log = append(s.log, fmt.Sprintf("wake %d#%d", q.generation, attachment)) },
		TimedOut: func(f Flight, at time.Time) {
			s.log = append(s.log, fmt.Sprintf("timedout %d#%d %+v at %s", q.generation, attachment, f, fmtTime(at)))
		},
	}
}

// fmtTime is a time whole: its String, and its location's identity, which String does not tell apart
// for two zones of one name and offset.
func fmtTime(t time.Time) string { return fmt.Sprintf("%s @%p", t, t.Location()) }

func grantBytes(g Grant) string {
	switch v := g.(type) {
	case nil:
		return "nil"
	case byteGrant:
		return fmt.Sprintf("bytes %d", int(v))
	case refByteGrant:
		return fmt.Sprintf("bytes %d", int(v))
	default:
		return fmt.Sprintf("%T", g)
	}
}

func roomDiffRun(t *testing.T, seed int64, steps int, monotonic bool) {
	t.Helper()
	rng := rand.New(rand.NewSource(seed))
	t0 := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	if monotonic {
		t0 = time.Now() // every later time is t0.Add(d), which keeps the monotonic reading
	}
	zones := []*time.Location{time.FixedZone("elsewhere", 3600), time.FixedZone("elsewhere", 3600), time.FixedZone("east", 7200)}
	now := t0
	clock := func() time.Time { return now }
	timeout := 100 * time.Millisecond
	bytes := 2000 + rng.Intn(6000)
	sides := [2]*roomDiffSide{{grants: map[QueueRef]Grant{}}, {grants: map[QueueRef]Grant{}}}
	sides[0].room = NewByteRoom(bytes, timeout, clock, func() { sides[0].log = append(sides[0].log, "changed") })
	sides[1].room = newRefByteRoom(bytes, timeout, clock, func() { sides[1].log = append(sides[1].log, "changed") })
	everyStep := seed%2 == 1
	if seed%3 == 0 {
		sides[0].room.(*byteRoom).compactAt = 0 // the heap rebuilt as soon as its dead timers are most
	}

	queues := make([]QueueRef, 1+rng.Intn(4))
	attachments := map[QueueRef]int{}
	for i := range queues {
		queues[i] = QueueRef{generation: uint64(i + 1)}
	}
	groups := []GroupID{"g0", "g1", "g2"}[:1+rng.Intn(3)]
	indices := uint32(1 + rng.Intn(4))
	// at picks a time for a call: now mostly, else one of a few instants near it (earlier ones too, and
	// the very instants copies were sent at); a wall-only time sometimes in another location.
	at := func() time.Time {
		var a time.Time
		switch rng.Intn(4) {
		case 0, 1:
			a = now
		case 2:
			a = t0.Add(time.Duration(rng.Intn(int(now.Sub(t0)/(25*time.Millisecond))+1)) * 25 * time.Millisecond)
		default:
			a = now.Add(-time.Duration(rng.Intn(3)) * time.Millisecond)
		}
		if !monotonic && rng.Intn(8) == 0 {
			a = a.In(zones[rng.Intn(len(zones))])
		}
		return a
	}
	var ops []string
	for step := 0; step < steps; step++ {
		q := queues[rng.Intn(len(queues))]
		var op string
		var do func(s *roomDiffSide)
		switch k := rng.Intn(20); {
		case k < 2:
			attachments[q]++
			a := attachments[q]
			op = fmt.Sprintf("open %d#%d", q.generation, a)
			do = func(s *roomDiffSide) { s.room.Open(q, s.events(q, a)) }
		case k < 5:
			need := []int{0, 300, 700, 1500, 3000}[rng.Intn(5)]
			op = fmt.Sprintf("take %d %d", q.generation, need)
			do = func(s *roomDiffSide) {
				g, ok := s.room.Take(q, nil, need)
				if ok {
					s.grants[q] = g
				}
				s.log = append(s.log, fmt.Sprintf("take -> %s %v", grantBytes(g), ok))
			}
		case k < 9:
			var sent []Flight
			for n := rng.Intn(4); n > 0; n-- {
				f := Flight{Group: groups[rng.Intn(len(groups))], Index: uint32(rng.Intn(int(indices))),
					Bytes: []int{0, 300, 700, 1500}[rng.Intn(4)]}
				f.Item = ItemID(1 + rng.Intn(1000))
				sent = append(sent, f)
			}
			a := at()
			op = fmt.Sprintf("settle %d %+v at %s", q.generation, sent, fmtTime(a))
			do = func(s *roomDiffSide) {
				g := s.grants[q]
				delete(s.grants, q)
				s.room.Settle(q, g, slices.Clone(sent), a)
			}
		case k < 13:
			g := groups[rng.Intn(len(groups))]
			var is []uint32
			for n := 1 + rng.Intn(3); n > 0; n-- {
				is = append(is, uint32(rng.Intn(int(indices))))
			}
			a := at()
			op = fmt.Sprintf("release %d %s %v at %s", q.generation, g, is, fmtTime(a))
			do = func(s *roomDiffSide) { s.room.Release(q, g, slices.Clone(is), a) }
		case k < 14:
			pending := rng.Intn(2) == 0
			op = fmt.Sprintf("writing %d %v", q.generation, pending)
			do = func(s *roomDiffSide) { s.room.Writing(q, pending) }
		case k < 15:
			op = fmt.Sprintf("leave %d", q.generation)
			do = func(s *roomDiffSide) { s.room.Leave(q) }
		case k < 16:
			keep := rng.Intn(3) == 0 // the grant outlives the close, to be settled on a reopened queue
			op = fmt.Sprintf("close %d (grant kept %v)", q.generation, keep)
			do = func(s *roomDiffSide) {
				s.room.Close(q)
				if !keep {
					delete(s.grants, q)
				}
			}
		case k < 19:
			// The clock moves on, by nothing, a little, or a timeout, and the room's timeouts run, now
			// and then at a time behind the clock.
			now = now.Add([]time.Duration{0, time.Millisecond, 25 * time.Millisecond, timeout}[rng.Intn(4)])
			tick := now
			if rng.Intn(6) == 0 {
				tick = at()
			} else if !monotonic && rng.Intn(8) == 0 {
				tick = tick.In(zones[rng.Intn(len(zones))])
			}
			op = fmt.Sprintf("tick %s", fmtTime(tick))
			do = func(s *roomDiffSide) { s.room.Tick(tick) }
		default:
			op = "deadline"
			do = func(s *roomDiffSide) {
				d, ok := s.room.Deadline()
				s.log = append(s.log, fmt.Sprintf("deadline %s %v", fmtTime(d), ok))
			}
		}
		ops = append(ops, op)
		for _, s := range sides {
			do(s)
			if everyStep {
				d, ok := s.room.Deadline()
				s.log = append(s.log, fmt.Sprintf("deadline %s %v", fmtTime(d), ok))
			}
		}
		if !slices.Equal(sides[0].log, sides[1].log) {
			from := max(0, len(ops)-12)
			t.Fatalf("seed %d (monotonic %v), step %d (%s): the room and its reference differ\nlast ops:\n  %s\nroom:      %q\nreference: %q",
				seed, monotonic, step, op, strings.Join(ops[from:], "\n  "), tail(sides[0].log, 8), tail(sides[1].log, 8))
		}
	}
	d0, ok0 := sides[0].room.Deadline()
	d1, ok1 := sides[1].room.Deadline()
	if fmtTime(d0) != fmtTime(d1) || ok0 != ok1 {
		t.Fatalf("seed %d: final deadline %s %v, reference %s %v", seed, fmtTime(d0), ok0, fmtTime(d1), ok1)
	}
}

func tail(s []string, n int) []string { return s[max(0, len(s)-n):] }

// TestByteRoomDropsDeadTimers checks the heap's rebuild: one early copy stays in flight while many later
// ones are sent and released between Ticks that run nothing, and the heap stays near the live timers'
// count, where without the rebuild it would keep every dead one under the early copy's timer.
func TestByteRoomDropsDeadTimers(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	room := NewByteRoom(1<<30, time.Second, func() time.Time { return now }, nil).(*byteRoom)
	q := QueueRef{generation: 1}
	room.Open(q, RoomEvents{})
	room.Settle(q, byteGrant(100), []Flight{{Group: "early", Bytes: 100}}, now)
	for i := 0; i < 10000; i++ {
		now = now.Add(10 * time.Microsecond)
		room.Settle(q, byteGrant(100), []Flight{{Group: "late", Index: uint32(i), Bytes: 100}}, now)
		room.Release(q, "late", []uint32{uint32(i)}, now)
		room.Tick(now)
	}
	if n := len(room.timers); n > 200 {
		t.Fatalf("heap holds %d timers with one copy in flight", n)
	}
	if at, ok := room.Deadline(); !ok || !at.Equal(time.Date(2026, 12, 6, 12, 0, 1, 0, time.UTC)) {
		t.Fatalf("deadline %v %v, want the early copy's", at, ok)
	}
}

// TestByteRoomDropsTakenBackTimers checks the rebuild where a copy is sent again at the very time of its
// released copy, a thousand times: each takes the first copy's timer back and pushes it anew, so the heap
// holds equal entries of one timer, which the rebuild keeps once.
func TestByteRoomDropsTakenBackTimers(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	room := NewByteRoom(1<<30, time.Second, func() time.Time { return now }, nil).(*byteRoom)
	q := QueueRef{generation: 1}
	room.Open(q, RoomEvents{})
	room.Settle(q, byteGrant(100), []Flight{{Group: "early", Bytes: 100}}, now)
	at := now.Add(time.Millisecond)
	most := 0
	for i := 0; i < 1000; i++ {
		room.Settle(q, byteGrant(100), []Flight{{Group: "late", Bytes: 100}}, at)
		most = max(most, len(room.timers))
		room.Release(q, "late", []uint32{0}, at)
		most = max(most, len(room.timers))
	}
	// Up to compactAt entries beyond the live timers wait for the next rebuild.
	if most > 2*room.compactAt+4 || len(room.timers) > room.compactAt+2 {
		t.Fatalf("heap held up to %d timers, %d at the end, with at most two copies in flight", most, len(room.timers))
	}
	if at, ok := room.Deadline(); !ok || !at.Equal(now.Add(time.Second)) {
		t.Fatalf("deadline %v %v, want the early copy's", at, ok)
	}
}

// TestByteRoomKeepsExtraEntriesFew checks the rebuild's promise after every call: once Deadline has run,
// the heap's entries beyond the copies in flight are at most compactAt or at most half the heap. Two
// ways to break it: second entries of a timer taken back while its copy is in flight (the rebuild must
// keep one), and many copies released between Ticks (their ghosts must not count as live).
func TestByteRoomKeepsExtraEntriesFew(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	room := NewByteRoom(1<<30, time.Second, func() time.Time { return now }, nil).(*byteRoom)
	q := QueueRef{generation: 1}
	room.Open(q, RoomEvents{})
	check := func(what string) {
		t.Helper()
		room.Deadline()
		extra := len(room.timers) - len(room.owner)
		if extra > room.compactAt && extra > len(room.timers)/2 {
			t.Fatalf("after %s: %d entries, %d copies in flight", what, len(room.timers), len(room.owner))
		}
	}
	for i := 0; i < 100; i++ {
		room.Settle(q, byteGrant(100), []Flight{{Group: "live", Index: uint32(i), Bytes: 100}}, now)
	}
	// One copy sent again and again at its first time, its timer due after the others'. Its entries pile
	// up beneath them: 100 rounds bring them to 101 without a rebuild, since a rebuild while the copy is
	// released drops them all, and then the releases of the others make the rebuild run while it is in
	// flight.
	at := now.Add(time.Millisecond)
	room.Settle(q, byteGrant(100), []Flight{{Group: "late", Bytes: 100}}, at)
	for i := 0; i < 100; i++ {
		room.Release(q, "late", []uint32{0}, at)
		check(fmt.Sprintf("release %d", i))
		room.Settle(q, byteGrant(100), []Flight{{Group: "late", Bytes: 100}}, at)
		check(fmt.Sprintf("resend %d", i))
	}
	for i := 0; i < 100; i++ {
		room.Release(q, "live", []uint32{uint32(i)}, now)
		check(fmt.Sprintf("release live %d", i))
	}
	// Many copies released with no Tick between, so their ghosts stay.
	for i := 0; i < 200; i++ {
		room.Settle(q, byteGrant(100), []Flight{{Group: "gone", Index: uint32(i), Bytes: 100}}, now)
	}
	for i := 0; i < 200; i++ {
		room.Release(q, "gone", []uint32{uint32(i)}, now)
		check(fmt.Sprintf("release gone %d", i))
	}
}

// BenchmarkByteRoomRelease is the cost that made the room slow in 100-node simulations of a full slot:
// n copies in flight on one queue, each settled and then released, with the room's deadline asked
// after every call as the driver does. The reference's deadline scans every timer armed since the last
// Tick, so its time per copy grows with n; the heap's does not.
func BenchmarkByteRoomRelease(b *testing.B) {
	for _, n := range []int{100, 1000, 4000} {
		for _, impl := range []struct {
			name string
			make func(func() time.Time) TimedRoom
		}{
			{"heap", func(c func() time.Time) TimedRoom { return NewByteRoom(1<<30, time.Second, c, nil) }},
			{"reference", func(c func() time.Time) TimedRoom { return newRefByteRoom(1<<30, time.Second, c, nil) }},
		} {
			b.Run(fmt.Sprintf("%s/n=%d", impl.name, n), func(b *testing.B) {
				now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
				q := QueueRef{generation: 1}
				for b.Loop() {
					r := impl.make(func() time.Time { return now })
					r.Open(q, RoomEvents{})
					for i := 0; i < n; i++ {
						g, _ := r.Take(q, nil, 100)
						r.Settle(q, g, []Flight{{Group: "g", Index: uint32(i), Bytes: 100}}, now)
						r.Deadline()
					}
					for i := 0; i < n; i++ {
						r.Release(q, "g", []uint32{uint32(i)}, now)
						r.Deadline()
					}
				}
			})
		}
	}
}
