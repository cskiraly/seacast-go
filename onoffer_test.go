package seacast

import (
	"slices"
	"testing"
	"time"
)

// TestAsks: may_ask's window, per chunk and not per peer; tried per peer; Forget.
func TestAsks(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{4}, 0)
	t0, w := time.Unix(100, 0), 200*time.Millisecond
	var a Asks[string]
	for _, c := range []struct {
		name string
		i    uint32
		p    string
		at   time.Duration
		want bool
	}{
		{"the first ask", 1, "x", 0, true},
		{"in flight, the same peer", 1, "x", 100 * time.Millisecond, false},
		{"in flight, another peer", 1, "y", 199 * time.Millisecond, false},
		{"another chunk", 2, "y", 199 * time.Millisecond, true},
		{"the window closed", 1, "y", 200 * time.Millisecond, true},
		{"in flight again", 1, "x", 399 * time.Millisecond, false},
	} {
		if got := a.MayAsk(g, c.i, c.p, t0.Add(c.at), w); got != c.want {
			t.Fatalf("%s: %v, want %v", c.name, got, c.want)
		}
	}
	for _, c := range []struct {
		i    uint32
		p    string
		at   time.Duration
		seen bool
	}{{1, "x", 0, true}, {1, "y", 200 * time.Millisecond, true}, {2, "y", 199 * time.Millisecond, true}, {2, "x", 0, false}} {
		at, ok := a.Tried(g, c.i, c.p)
		if ok != c.seen || ok && !at.Equal(t0.Add(c.at)) {
			t.Fatalf("tried %d of %s: %v %v, want %v at +%v", c.i, c.p, at, ok, c.seen, c.at)
		}
	}
	a.Forget(g, 1)
	if _, ok := a.Tried(g, 1, "x"); ok || !a.MayAsk(g, 1, "z", t0.Add(201*time.Millisecond), w) {
		t.Fatalf("after Forget: tried kept, or the ask still in flight")
	}
	if _, ok := a.Tried(g, 2, "y"); !ok {
		t.Fatalf("Forget of chunk 1 dropped chunk 2's")
	}
}

// TestAsksForgetGroupAndSweep: a group's expiry drops its chunks' asks and no other group's; the sweep
// drops a try ttl after it was made, and a chunk's time asked once the window has run and no try of it
// is left, never while one is.
func TestAsksForgetGroupAndSweep(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{4}, 0)
	h := NewGroupID(TypePayload, [32]byte{5}, 0)
	t0, w, ttl := time.Unix(100, 0), 200*time.Millisecond, 30*time.Second
	var a Asks[string]
	a.MayAsk(g, 1, "x", t0, w)
	a.MayAsk(h, 1, "x", t0, w)
	a.MayAsk(h, 2, "y", t0.Add(time.Second), w)
	a.ForgetGroup(g)
	if _, ok := a.Tried(g, 1, "x"); ok || len(a.Beyond(g, 0)) != 0 || !slices.Equal(a.Beyond(h, 0), []uint32{1, 2}) {
		t.Fatalf("g expired: g's try kept %v, g asked %v, h asked %v; want false, none, [1 2]", ok, a.Beyond(g, 0), a.Beyond(h, 0))
	}
	a.Sweep(t0.Add(ttl-time.Nanosecond), w, ttl)
	if _, ok := a.Tried(h, 1, "x"); !ok || !slices.Equal(a.Beyond(h, 0), []uint32{1, 2}) {
		t.Fatalf("swept before ttl: h1's try %v, h asked %v; want true, [1 2]", ok, a.Beyond(h, 0))
	}
	a.Sweep(t0.Add(ttl), w, ttl)
	if _, ok := a.Tried(h, 1, "x"); ok || !slices.Equal(a.Beyond(h, 0), []uint32{2}) {
		t.Fatalf("swept at h1's ttl: h1's try %v, h asked %v; want false, [2]", ok, a.Beyond(h, 0))
	}
	a.ForgetPeer("y")
	a.Sweep(t0.Add(time.Second+w-time.Nanosecond), w, ttl)
	if !slices.Equal(a.Beyond(h, 0), []uint32{2}) {
		t.Fatalf("no try left, within the window: h asked %v; want [2]", a.Beyond(h, 0))
	}
	a.Sweep(t0.Add(time.Second+w), w, ttl)
	if len(a.Beyond(h, 0)) != 0 {
		t.Fatalf("no try left, the window run: h asked %v; want none", a.Beyond(h, 0))
	}
}

// TestOwnOrder: by rank, larger first, then the larger peer.
func TestOwnOrder(t *testing.T) {
	rank := map[string]uint64{"a": 1, "b": 3, "c": 3, "d": 0, "e": 1}
	got := ownOrder([]string{"a", "b", "c", "d", "e"}, func(p string) uint64 { return rank[p] })
	if want := []string{"c", "b", "e", "a", "d"}; !slices.Equal(got, want) {
		t.Fatalf("%v, want %v", got, want)
	}
}

// fakeOfferEnv is a node for onOffer, over a group of 8 indices. draws are Intn's answers in turn;
// without them Intn keeps the order. limit is the asks after which the offerer is over an IHAVE
// limit; 0 is none.
type fakeOfferEnv struct {
	expired, refused, deferred, parked bool
	unwanted, held, gated, tied, open  []uint32
	draws                              []int
	limit, asked, deferCalls           int
	added, lastResort, heldBack        []uint32
	faults                             []Fault
}

func (e *fakeOfferEnv) Expired(GroupID) bool          { return e.expired }
func (e *fakeOfferEnv) IndexCount(GroupID) int        { return 8 }
func (e *fakeOfferEnv) Admitted(string, GroupID) bool { return !e.refused }
func (e *fakeOfferEnv) Deferred(string, Have) bool {
	e.deferCalls++
	return e.deferred
}
func (e *fakeOfferEnv) Wants(_ GroupID, i uint32) bool { return !slices.Contains(e.unwanted, i) }
func (e *fakeOfferEnv) Holds(_ GroupID, i uint32) bool { return slices.Contains(e.held, i) }
func (e *fakeOfferEnv) AddOffer(_ string, _ GroupID, i uint32) {
	e.added = append(e.added, i)
}
func (e *fakeOfferEnv) Gated(_ GroupID, i uint32) bool          { return slices.Contains(e.gated, i) }
func (e *fakeOfferEnv) Tied(_ string, _ GroupID, i uint32) bool { return slices.Contains(e.tied, i) }
func (e *fakeOfferEnv) Parked(string, GroupID) bool             { return e.parked }
func (e *fakeOfferEnv) LastResort(_ GroupID, i uint32) {
	e.lastResort = append(e.lastResort, i)
}
func (e *fakeOfferEnv) Outstanding(_ string, _ GroupID, i uint32) bool {
	return slices.Contains(e.open, i)
}
func (e *fakeOfferEnv) Intn(n int) int {
	if len(e.draws) == 0 {
		return n - 1
	}
	d := e.draws[0]
	e.draws = e.draws[1:]
	return d % n
}
func (e *fakeOfferEnv) OverLimits(string) bool { return e.limit > 0 && e.asked >= e.limit }
func (e *fakeOfferEnv) HoldBack(_ string, _ GroupID, i uint32) {
	e.heldBack = append(e.heldBack, i)
}
func (e *fakeOfferEnv) Asked(string)            { e.asked++ }
func (e *fakeOfferEnv) Fault(_ string, f Fault) { e.faults = append(e.faults, f) }

// TestOnOffer: on_offer's checks in the spec's order, each against the one before it, the
// candidates' draw, the IHAVE limit and may_ask. Every case is an offer from a.
func TestOnOffer(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{5}, 0)
	now, w := time.Unix(100, 0), 200*time.Millisecond
	type c struct {
		name       string
		env        fakeOfferEnv
		before     []uint32      // indices asked of b before
		beforeAt   time.Duration // that long before now
		offer      []uint32
		asks       []uint32
		added      []uint32
		lastResort []uint32
		heldBack   []uint32
		faults     int
		deferCalls int
	}
	for _, k := range []c{
		{name: "expired, before the check", env: fakeOfferEnv{expired: true}, offer: []uint32{1, 9}},
		{name: "invalid", offer: []uint32{1, 8}, faults: 1},
		{name: "invalid, before the admission", env: fakeOfferEnv{refused: true}, offer: []uint32{8}, faults: 1},
		{name: "not admitted, before the deferral", env: fakeOfferEnv{refused: true}, offer: []uint32{1}},
		{name: "deferred", env: fakeOfferEnv{deferred: true}, offer: []uint32{1}, deferCalls: 1},
		{name: "plain: not wanted, held", env: fakeOfferEnv{unwanted: []uint32{5}, held: []uint32{4}},
			offer: []uint32{1, 2, 3, 4, 5, 6}, asks: []uint32{1, 2, 3, 6}, added: []uint32{1, 2, 3, 6}, deferCalls: 1},
		{name: "the draw", env: fakeOfferEnv{draws: []int{0, 0, 0}}, offer: []uint32{1, 2, 3, 6},
			asks: []uint32{2, 3, 6, 1}, added: []uint32{1, 2, 3, 6}, deferCalls: 1},
		{name: "gated, tied, open: recorded, not asked",
			env:   fakeOfferEnv{gated: []uint32{1}, tied: []uint32{2}, open: []uint32{3}},
			offer: []uint32{1, 2, 3, 6}, asks: []uint32{6}, added: []uint32{1, 2, 3, 6}, deferCalls: 1},
		{name: "parked: the last resort", env: fakeOfferEnv{parked: true}, offer: []uint32{1, 2},
			added: []uint32{1, 2}, lastResort: []uint32{1, 2}, deferCalls: 1},
		{name: "the IHAVE limit", env: fakeOfferEnv{limit: 2}, offer: []uint32{1, 2, 3},
			asks: []uint32{1, 2}, added: []uint32{1, 2, 3}, heldBack: []uint32{3}, deferCalls: 1},
		{name: "in flight", before: []uint32{2}, beforeAt: 100 * time.Millisecond, offer: []uint32{1, 2},
			asks: []uint32{1}, added: []uint32{1, 2}, deferCalls: 1},
		{name: "the window closed", before: []uint32{2}, beforeAt: 200 * time.Millisecond, offer: []uint32{1, 2},
			asks: []uint32{1, 2}, added: []uint32{1, 2}, deferCalls: 1},
	} {
		var asks Asks[string]
		for _, i := range k.before {
			asks.MayAsk(g, i, "b", now.Add(-k.beforeAt), w)
		}
		env := k.env
		got := onOffer(&env, &asks, "a", Have{Group: g, Bits: holdBits(k.offer...), Offer: true}, now, w)
		var faults []Fault
		for range k.faults {
			faults = append(faults, FaultInvalidOffer)
		}
		var tried []uint32
		for i := range uint32(8) {
			if _, ok := asks.Tried(g, i, "a"); ok {
				tried = append(tried, i)
			}
		}
		if !slices.Equal(got, k.asks) || !slices.Equal(env.added, k.added) || !slices.Equal(env.lastResort, k.lastResort) ||
			!slices.Equal(env.heldBack, k.heldBack) || !slices.Equal(env.faults, faults) || env.deferCalls != k.deferCalls ||
			env.asked != len(k.asks) || !slices.Equal(tried, slices.Sorted(slices.Values(k.asks))) {
			t.Errorf("%s: asks %v (want %v), added %v (want %v), last resort %v (want %v), held back %v (want %v), "+
				"faults %v (want %v), deferrals %d (want %d), counted %d, tried %v",
				k.name, got, k.asks, env.added, k.added, env.lastResort, k.lastResort, env.heldBack, k.heldBack,
				env.faults, faults, env.deferCalls, k.deferCalls, env.asked, tried)
		}
	}
}
