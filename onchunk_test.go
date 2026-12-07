package seacast

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// fakeChunkEnv is a node for onChunk over two groups, col and row: a chunk of col fills index 3 of
// col and, when cell is set, index 5 of row too. Its effects are logged in order.
type fakeChunkEnv struct {
	seen, pending, accepted, notLive, cell      bool
	verdict                                     Verdict
	expired, closed, invalid, received, rebuilt map[GroupID]bool
	claimed                                     map[GroupID]bool // claimed before
	forwards                                    map[GroupID]bool
	invalidOnOpen                               bool
	log                                         []string
}

var (
	ccol = NewGroupID(TypeColumn, [32]byte{6}, 3)
	crow = NewGroupID(TypeRow, [32]byte{6}, 5)
)

func cname(g GroupID) string {
	if g == ccol {
		return "col"
	}
	return "row"
}

func (e *fakeChunkEnv) note(f string, a ...any) { e.log = append(e.log, fmt.Sprintf(f, a...)) }

func (e *fakeChunkEnv) Seen(string) bool     { return e.seen }
func (e *fakeChunkEnv) Pending(string) bool  { return e.pending }
func (e *fakeChunkEnv) Accepted(string) bool { return e.accepted }
func (e *fakeChunkEnv) Tie(p string, c Chunk) {
	e.note("tie %s %s/%d", p, cname(c.Group), c.Index)
}
func (e *fakeChunkEnv) Project(c Chunk) []Projection {
	if e.cell {
		return []Projection{{c.Group, c.Index}, {crow, 5}}
	}
	return []Projection{{c.Group, c.Index}}
}
func (e *fakeChunkEnv) ProbeAnswer(g GroupID, i uint32, p string) {
	e.note("probe %s/%d %s", cname(g), i, p)
}
func (e *fakeChunkEnv) Expired(g GroupID) bool { return e.expired[g] }
func (e *fakeChunkEnv) Live(Chunk) bool        { return !e.notLive }
func (e *fakeChunkEnv) Verify(Chunk) Verdict {
	e.note("verify")
	return e.verdict
}
func (e *fakeChunkEnv) Defer(p string, _ Chunk)           { e.note("defer %s", p) }
func (e *fakeChunkEnv) MarkSeen(mid string)               { e.note("seen %s", mid) }
func (e *fakeChunkEnv) Fault(p string, f Fault)           { e.note("fault %s %d", p, f) }
func (e *fakeChunkEnv) Opened(g GroupID) bool             { return !e.closed[g] }
func (e *fakeChunkEnv) Invalid(g GroupID) bool            { return e.invalid[g] }
func (e *fakeChunkEnv) Received(g GroupID, _ uint32) bool { return e.received[g] }
func (e *fakeChunkEnv) Rebuilt(g GroupID, _ uint32) bool  { return e.rebuilt[g] }
func (e *fakeChunkEnv) Open(g GroupID, _ Chunk) {
	e.note("open %s", cname(g))
	delete(e.closed, g)
	if e.invalidOnOpen {
		e.invalid[g] = true
	}
}
func (e *fakeChunkEnv) Store(g GroupID, i uint32, _ Chunk, net bool) {
	e.note("store %s/%d %v", cname(g), i, net)
}
func (e *fakeChunkEnv) ClosePromises(g GroupID, i uint32)     { e.note("close %s/%d", cname(g), i) }
func (e *fakeChunkEnv) ServeStanding(g GroupID, i uint32)     { e.note("standing %s/%d", cname(g), i) }
func (e *fakeChunkEnv) ServeWaitingProbe(g GroupID, i uint32) { e.note("waiting %s/%d", cname(g), i) }
func (e *fakeChunkEnv) Claim(g GroupID, i uint32) bool {
	e.note("claim %s/%d", cname(g), i)
	return !e.claimed[g]
}
func (e *fakeChunkEnv) CheckCompletion(g GroupID) { e.note("complete %s", cname(g)) }
func (e *fakeChunkEnv) Scope(GroupID) []string    { return []string{"b", "c"} }
func (e *fakeChunkEnv) SendHave(to []string, g GroupID, claim bool) {
	e.note("have %s %s %v", strings.Join(to, ","), cname(g), claim)
}
func (e *fakeChunkEnv) Duty(g GroupID) Duty {
	if e.forwards[g] {
		return DutyForward
	}
	return DutyNone
}
func (e *fakeChunkEnv) Forward(p string, c Chunk, acting []Projection) {
	var s []string
	for _, x := range acting {
		s = append(s, fmt.Sprintf("%s/%d", cname(x.Group), x.Index))
	}
	e.note("forward %s %s/%d [%s]", p, cname(c.Group), c.Index, strings.Join(s, " "))
}

// TestOnChunk: on_chunk, on_validated and fill, each case a chunk of col's index 3 from a, as
// the log of the env's effects. A fill of a chunk not held is the same eight steps each time:
// store, the probe's answer, the promises, the standing asks, the waiting probe, the claim, the
// group machine and the holding.
func TestOnChunk(t *testing.T) {
	fill := func(g string, i int) []string {
		return []string{fmt.Sprintf("store %s/%d true", g, i), fmt.Sprintf("probe %s/%d a", g, i),
			fmt.Sprintf("close %s/%d", g, i), fmt.Sprintf("standing %s/%d", g, i), fmt.Sprintf("waiting %s/%d", g, i),
			fmt.Sprintf("claim %s/%d", g, i), "complete " + g, "have b,c,a " + g + " true"}
	}
	cat := func(parts ...[]string) []string { return slices.Concat(parts...) }
	one := func(s ...string) []string { return s }
	head := one("verify", "seen m")
	set := func(gs ...GroupID) map[GroupID]bool {
		m := map[GroupID]bool{}
		for _, g := range gs {
			m[g] = true
		}
		return m
	}
	for _, k := range []struct {
		name string
		env  fakeChunkEnv
		log  []string
	}{
		{"a duplicate of one accepted: the probes, the acknowledgement", fakeChunkEnv{seen: true, accepted: true, cell: true},
			one("probe col/3 a", "probe row/5 a", "have a col false")},
		{"a copy of one waiting: tied", fakeChunkEnv{pending: true}, one("tie a col/3")},
		{"a seen id, rejected before: nothing", fakeChunkEnv{seen: true}, nil},
		{"a seen id that also waits, accepted: acknowledged, not tied", fakeChunkEnv{seen: true, pending: true, accepted: true},
			one("probe col/3 a", "have a col false")},
		{"expired, before level 1", fakeChunkEnv{expired: set(ccol)}, nil},
		{"out of the live window, before level 1", fakeChunkEnv{notLive: true}, nil},
		{"rejected: seen, the sender's fault", fakeChunkEnv{verdict: VerdictReject}, one("verify", "seen m", "fault a 1")},
		{"deferred: not seen", fakeChunkEnv{verdict: VerdictDefer}, one("verify", "defer a")},
		{"ignored: not seen, no fault, no fill", fakeChunkEnv{verdict: VerdictIgnore}, one("verify")},
		{"accepted, not forwarding", fakeChunkEnv{}, cat(head, fill("col", 3))},
		{"accepted and forwarded", fakeChunkEnv{forwards: set(ccol)}, cat(head, fill("col", 3), one("forward a col/3 [col/3]"))},
		{"the group opens first", fakeChunkEnv{closed: set(ccol)}, cat(head, one("open col"), fill("col", 3))},
		{"dropped at its opening: no fill, no forward", fakeChunkEnv{closed: set(ccol), invalidOnOpen: true, forwards: set(ccol)},
			one("verify", "seen m", "open col")},
		{"received under another id: acknowledged, not forwarded", fakeChunkEnv{received: set(ccol), forwards: set(ccol)},
			cat(head, one("probe col/3 a", "have a col false"))},
		{"rebuilt: acknowledged and forwarded", fakeChunkEnv{rebuilt: set(ccol), forwards: set(ccol)},
			cat(head, one("probe col/3 a", "have a col false", "forward a col/3 [col/3]"))},
		{"claimed before: the sender alone", fakeChunkEnv{claimed: set(ccol)},
			cat(head, fill("col", 3)[:7], one("have a col false"))},
		{"two axes, both forwarded", fakeChunkEnv{cell: true, forwards: set(crow)},
			cat(head, fill("col", 3), fill("row", 5), one("forward a col/3 [col/3 row/5]"))},
		{"two axes, the row received: only the column acts", fakeChunkEnv{cell: true, received: set(crow), forwards: set(crow, ccol)},
			cat(head, fill("col", 3), one("probe row/5 a", "have a row false", "forward a col/3 [col/3]"))},
		{"two axes, the row expired: not filled, not acted on", fakeChunkEnv{cell: true, expired: set(crow), forwards: set(crow, ccol)},
			cat(head, fill("col", 3), one("forward a col/3 [col/3]"))},
		{"two axes, the row dropped: no forward on duty the row alone has", fakeChunkEnv{cell: true, invalid: set(crow), forwards: set(crow)},
			cat(head, fill("col", 3))},
	} {
		env := k.env
		for _, m := range []*map[GroupID]bool{&env.expired, &env.closed, &env.invalid, &env.received, &env.rebuilt, &env.claimed, &env.forwards} {
			if *m == nil {
				*m = map[GroupID]bool{}
			}
		}
		var asks Asks[string]
		onChunk(&env, &asks, "a", Chunk{Group: ccol, Index: 3}, "m")
		if !slices.Equal(env.log, k.log) {
			t.Errorf("%s:\n got %q\nwant %q", k.name, env.log, k.log)
		}
	}
}

// TestOnValidated: on_validated's own checks, for a verdict that comes back after a wait: the
// group expired, or the slot left the live window, meanwhile; and a deferral, which isn't seen.
func TestOnValidated(t *testing.T) {
	for _, k := range []struct {
		name string
		env  fakeChunkEnv
		v    Verdict
		log  []string
	}{
		{"expired meanwhile", fakeChunkEnv{expired: map[GroupID]bool{ccol: true}}, VerdictAccept, nil},
		{"out of the live window meanwhile", fakeChunkEnv{notLive: true}, VerdictAccept, nil},
		{"deferred", fakeChunkEnv{}, VerdictDefer, []string{"defer a"}},
	} {
		env := k.env
		var asks Asks[string]
		onValidated(&env, &asks, "a", Chunk{Group: ccol, Index: 3}, "m", k.v)
		if !slices.Equal(env.log, k.log) {
			t.Errorf("%s:\n got %q\nwant %q", k.name, env.log, k.log)
		}
	}
}

// TestFillOwn: fill from the node's own decode: no probe, no acknowledgement; a chunk newly
// claimed goes to the scope alone, one claimed before to nobody.
func TestFillOwn(t *testing.T) {
	for _, k := range []struct {
		name string
		env  fakeChunkEnv
		log  []string
	}{
		{"newly claimed", fakeChunkEnv{}, []string{"store col/3 false", "close col/3", "standing col/3", "waiting col/3",
			"claim col/3", "complete col", "have b,c col true"}},
		{"claimed before", fakeChunkEnv{claimed: map[GroupID]bool{ccol: true}}, []string{"store col/3 false", "close col/3",
			"standing col/3", "waiting col/3", "claim col/3", "complete col"}},
		{"rebuilt: nothing", fakeChunkEnv{rebuilt: map[GroupID]bool{ccol: true}}, nil},
	} {
		env := k.env
		var asks Asks[string]
		fill(&env, &asks, ccol, 3, Chunk{Group: ccol, Index: 3}, "", false)
		if !slices.Equal(env.log, k.log) {
			t.Errorf("%s:\n got %q\nwant %q", k.name, env.log, k.log)
		}
	}
}

// TestFillForgetsAsks: a chunk filled closes may_ask's record of it, of that chunk alone.
func TestFillForgetsAsks(t *testing.T) {
	now, w := time.Unix(100, 0), 200*time.Millisecond
	var asks Asks[string]
	asks.MayAsk(ccol, 3, "b", now, w)
	asks.MayAsk(ccol, 4, "b", now, w)
	env := fakeChunkEnv{expired: map[GroupID]bool{}, closed: map[GroupID]bool{}, invalid: map[GroupID]bool{},
		received: map[GroupID]bool{}, rebuilt: map[GroupID]bool{}, claimed: map[GroupID]bool{}, forwards: map[GroupID]bool{}}
	fill(&env, &asks, ccol, 3, Chunk{Group: ccol, Index: 3}, "a", true)
	if _, ok := asks.Tried(ccol, 3, "b"); ok {
		t.Fatalf("chunk 3's tries kept")
	}
	if !asks.MayAsk(ccol, 3, "c", now, w) {
		t.Fatalf("chunk 3 still in flight")
	}
	if _, ok := asks.Tried(ccol, 4, "b"); !ok {
		t.Fatalf("chunk 4's tries dropped")
	}
}
