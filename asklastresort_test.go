package seacast

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

// lrEnv is a node for the last resort: announcers in order, each parked, tied or with an ask
// outstanding as set, and a queue that takes every ask unless refuse. Its effects are logged in
// order. gate is "" for an env that doesn't say whether the gate is open (no Authenticable), as a
// LastResortEnv may be; with "open" or "shut", the test runs it as an lrGateEnv.
type lrEnv struct {
	held, stop, expired, refuse bool
	gate                        string
	anns                        []string
	parked, tied, out           map[string]bool
	log                         []string
}

// lrGateEnv is lrEnv with Authenticable (authenticableEnv): the group's gate is shut if gate says
// so, and a look at it shut is logged.
type lrGateEnv struct{ *lrEnv }

func (e lrGateEnv) Authenticable(GroupID) bool {
	if e.gate == "shut" {
		e.log = append(e.log, "gate shut")
		return false
	}
	return true
}

func (e *lrEnv) Held(GroupID, uint32) bool                      { return e.held }
func (e *lrEnv) StopPull(GroupID) bool                          { return e.stop }
func (e *lrEnv) Expired(GroupID) bool                           { return e.expired }
func (e *lrEnv) Announcers(GroupID, uint32) []string            { return e.anns }
func (e *lrEnv) Parked(p string, _ GroupID) bool                { return e.parked[p] }
func (e *lrEnv) Tied(p string, _ GroupID, _ uint32) bool        { return e.tied[p] }
func (e *lrEnv) Outstanding(p string, _ GroupID, _ uint32) bool { return e.out[p] }
func (e *lrEnv) AskParkedAfter(_ GroupID, i uint32, d time.Duration) {
	e.log = append(e.log, fmt.Sprintf("after %d %v", i, d))
}
func (e *lrEnv) Enqueue(p string, _ GroupID, i uint32) bool {
	e.log = append(e.log, fmt.Sprintf("ask %s %d", p, i))
	return !e.refuse
}

// TestLastResortDue: last_resort's test and ask_parked's candidates, over the untied announcers.
func TestLastResortDue(t *testing.T) {
	set := func(ps ...string) func(string) bool { return func(p string) bool { return slices.Contains(ps, p) } }
	for _, c := range []struct {
		name          string
		untied        []string
		parked, asked func(string) bool
		due           bool
		cands         []string
	}{
		{"nobody", nil, set(), set(), false, nil},
		{"one unparked", []string{"a", "b"}, set("a"), set(), false, []string{"b"}},
		{"every one parked, none asked", []string{"a", "b"}, set("a", "b"), set(), true, []string{"a", "b"}},
		{"every one parked, one asked", []string{"a", "b"}, set("a", "b"), set("a"), true, []string{"b"}},
		{"every one parked and asked", []string{"a", "b"}, set("a", "b"), set("a", "b"), false, nil},
		{"the unparked, asked or not", []string{"a", "b", "c"}, set("b"), set("a"), false, []string{"a", "c"}},
	} {
		if got := lastResortDue(c.untied, c.parked, c.asked); got != c.due {
			t.Errorf("%s: due %v, want %v", c.name, got, c.due)
		}
		if got := parkedCandidates(c.untied, c.parked, c.asked); !slices.Equal(got, c.cands) {
			t.Errorf("%s: candidates %v, want %v", c.name, got, c.cands)
		}
	}
}

// TestLastResortArm: last_resort arms ask_parked once per chunk, when every untied announcer is
// parked and one is not asked yet, PROMISE × 2ⁿ from now.
func TestLastResortArm(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{7}, 0)
	p := 400 * time.Millisecond
	parked := map[string]bool{"a": true, "b": true}
	for _, c := range []struct {
		name  string
		env   lrEnv
		asked []string
		want  []string
	}{
		{"no announcer", lrEnv{}, nil, nil},
		{"every announcer tied", lrEnv{anns: []string{"a"}, tied: map[string]bool{"a": true}}, nil, nil},
		{"one unparked", lrEnv{anns: []string{"a", "c"}, parked: parked}, nil, nil},
		{"every one parked, none asked", lrEnv{anns: []string{"a", "b"}, parked: parked}, nil, []string{"after 2 400ms"}},
		{"the tied passed over", lrEnv{anns: []string{"a", "c"}, parked: parked, tied: map[string]bool{"c": true}}, nil,
			[]string{"after 2 400ms"}},
		{"one asked: twice the wait", lrEnv{anns: []string{"a", "b"}, parked: parked}, []string{"a"},
			[]string{"after 2 800ms"}},
		{"every one asked", lrEnv{anns: []string{"a", "b"}, parked: parked}, []string{"a", "b"}, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			var l LastResorts[string]
			for _, q := range c.asked {
				if l.asked == nil {
					l.asked = map[chunkKey]map[string]time.Time{{g, 2}: {}}
				}
				l.asked[chunkKey{g, 2}][q] = time.Unix(100, 0)
			}
			env := c.env
			armed := l.Arm(&env, g, 2, p)
			if !slices.Equal(env.log, c.want) || armed != (c.want != nil) {
				t.Fatalf("armed %v, effects %q; want %q", armed, env.log, c.want)
			}
			if armed && (l.Arm(&env, g, 2, p) || len(env.log) != 1) {
				t.Fatalf("armed again while armed: %q", env.log)
			}
			if armed && !l.Arm(&env, g, 3, p) {
				t.Fatalf("another chunk not armed")
			}
		})
	}
}

// TestAskParked: ask_parked's guards, the candidates, the wait when every one has an ask
// outstanding, the pick and the count, each a log of the env's effects. asked lists earlier asks of
// chunk 2, by peer and how long before now; counted, the parked announcers the last resort asked.
func TestAskParked(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{7}, 0)
	t0, w, slack := time.Unix(100, 0), 200*time.Millisecond, 5*time.Millisecond
	type ask struct {
		p   string
		ago time.Duration
	}
	parked := map[string]bool{"a": true, "b": true}
	for _, c := range []struct {
		name    string
		env     lrEnv
		asked   []ask
		counted []string
		want    []string
		after   []string // the count once it ran
	}{
		{"held", lrEnv{held: true, anns: []string{"a"}, parked: parked}, nil, nil, nil, nil},
		{"pull stopped", lrEnv{stop: true, anns: []string{"a"}, parked: parked}, nil, nil, nil, nil},
		{"expired", lrEnv{expired: true, anns: []string{"a"}, parked: parked}, nil, nil, nil, nil},
		{"held, the gate shut", lrEnv{held: true, gate: "shut", anns: []string{"a"}, parked: parked}, nil, nil, nil, nil},
		{"the gate shut: the timer spent", lrEnv{gate: "shut", anns: []string{"a"}, parked: parked}, nil, nil,
			[]string{"gate shut"}, nil},
		{"the gate shut, every one outstanding", lrEnv{gate: "shut", anns: []string{"a"}, parked: parked,
			out: map[string]bool{"a": true}}, nil, nil, []string{"gate shut"}, nil},
		{"the gate open", lrEnv{gate: "open", anns: []string{"a"}, parked: parked}, nil, nil, []string{"ask a 2"},
			[]string{"a"}},
		{"an ask in flight", lrEnv{anns: []string{"a"}, parked: parked}, []ask{{"a", w - time.Millisecond}}, nil, nil, nil},
		{"an ask in flight, every one outstanding", lrEnv{anns: []string{"a"}, parked: parked, out: map[string]bool{"a": true}},
			[]ask{{"a", w - time.Millisecond}}, nil, nil, nil},
		{"the window just closed", lrEnv{anns: []string{"a"}, parked: parked}, []ask{{"a", w}}, nil,
			[]string{"ask a 2"}, []string{"a"}},
		{"an unparked one first, not counted", lrEnv{anns: []string{"a", "c"}, parked: parked}, nil, nil,
			[]string{"ask c 2"}, nil},
		{"the parked not asked yet", lrEnv{anns: []string{"a", "b"}, parked: parked}, nil, []string{"a"},
			[]string{"ask b 2"}, []string{"a", "b"}},
		{"every parked one asked", lrEnv{anns: []string{"a", "b"}, parked: parked}, nil, []string{"a", "b"}, nil,
			[]string{"a", "b"}},
		{"the tied passed over", lrEnv{anns: []string{"c", "a"}, parked: parked, tied: map[string]bool{"c": true}}, nil,
			nil, []string{"ask a 2"}, []string{"a"}},
		{"every one outstanding: wait as the retry does", lrEnv{anns: []string{"a", "b"}, parked: parked,
			out: map[string]bool{"a": true, "b": true}}, nil, nil, []string{"after 2 205ms"}, nil},
		{"the outstanding passed over", lrEnv{anns: []string{"a", "b"}, parked: parked, out: map[string]bool{"a": true}},
			nil, nil, []string{"ask b 2"}, []string{"b"}},
		{"the least recently tried", lrEnv{anns: []string{"a", "b"}, parked: parked},
			[]ask{{"b", 2 * time.Second}, {"a", time.Second}}, nil, []string{"ask b 2"}, []string{"b"}},
		{"the queue refused: not counted", lrEnv{refuse: true, anns: []string{"a"}, parked: parked}, nil, nil,
			[]string{"ask a 2"}, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			var a Asks[string]
			for _, x := range c.asked {
				if !a.MayAsk(g, 2, x.p, t0.Add(-x.ago), w) {
					t.Fatalf("the earlier ask of %s refused", x.p)
				}
			}
			var l LastResorts[string]
			for _, q := range c.counted {
				if l.asked == nil {
					l.asked = map[chunkKey]map[string]time.Time{{g, 2}: {}}
				}
				l.asked[chunkKey{g, 2}][q] = t0
			}
			l.arm(chunkKey{g, 2})
			env := c.env
			var le LastResortEnv[string] = &env
			if env.gate != "" {
				le = lrGateEnv{&env}
			}
			pick, ok := l.AskParked(le, &a, g, 2, t0, w, slack)
			if !slices.Equal(env.log, c.want) {
				t.Fatalf("effects %q, want %q", env.log, c.want)
			}
			asked := len(c.want) == 1 && c.want[0][:3] == "ask"
			if ok != asked || (asked && "ask "+pick+" 2" != c.want[0]) {
				t.Fatalf("returned %q, %v", pick, ok)
			}
			if asked {
				if at, was := a.Tried(g, 2, pick); !was || !at.Equal(t0) {
					t.Fatalf("the ask of %s not recorded at now", pick)
				}
			}
			for _, q := range []string{"a", "b", "c"} {
				if l.Asked(g, 2, q) != slices.Contains(c.after, q) {
					t.Fatalf("%s counted %v, want the count %v", q, l.Asked(g, 2, q), c.after)
				}
			}
			waits := len(c.want) == 1 && c.want[0][:5] == "after"
			if (l.Armed(g, 2) != 0) != waits {
				t.Fatalf("armed %v after it ran, want %v", l.Armed(g, 2) != 0, waits)
			}
		})
	}
}

// TestLastResortsForget: a chunk's arrival drops its count, and only its.
func TestLastResortsForget(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{7}, 0)
	var l LastResorts[string]
	t0 := time.Unix(100, 0)
	l.asked = map[chunkKey]map[string]time.Time{{g, 1}: {"a": t0}, {g, 2}: {"a": t0}}
	l.Forget(g, 1)
	if l.Asked(g, 1, "a") || !l.Asked(g, 2, "a") {
		t.Fatalf("counted for 1 %v, for 2 %v; want 2 alone", l.Asked(g, 1, "a"), l.Asked(g, 2, "a"))
	}
}

// TestLastResortsForgetGroupAndSweep: a group's expiry drops the counts and the armed marks of its
// chunks and of no other group's, and a chunk armed again gets a new token, so its old timer can tell;
// the sweep drops an announcer's place in a count ttl after its ask, and not before, and a count left
// empty.
func TestLastResortsForgetGroupAndSweep(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{7}, 0)
	h := NewGroupID(TypePayload, [32]byte{8}, 0)
	t0, ttl := time.Unix(100, 0), 30*time.Second
	var l LastResorts[string]
	l.asked = map[chunkKey]map[string]time.Time{{g, 1}: {"a": t0}, {g, 2}: {"b": t0}, {h, 1}: {"a": t0, "b": t0.Add(time.Second)}}
	l.arm(chunkKey{g, 1})
	l.arm(chunkKey{h, 1})
	old, hTok := l.Armed(g, 1), l.Armed(h, 1)
	l.ForgetGroup(g)
	if l.Asked(g, 1, "a") || l.Asked(g, 2, "b") || !l.Asked(h, 1, "a") || l.Armed(g, 1) != 0 || l.Armed(h, 1) != hTok {
		t.Fatalf("g expired: g's 1 %v, g's 2 %v, h's 1 %v, g's 1 armed %d, h's 1 armed %d; want false, false, true, 0, %d",
			l.Asked(g, 1, "a"), l.Asked(g, 2, "b"), l.Asked(h, 1, "a"), l.Armed(g, 1), l.Armed(h, 1), hTok)
	}
	if l.arm(chunkKey{g, 1}); l.Armed(g, 1) == 0 || l.Armed(g, 1) == old {
		t.Fatalf("g's 1 armed again: token %d, the forgotten one %d; want a new one", l.Armed(g, 1), old)
	}
	l.Sweep(t0.Add(ttl-time.Nanosecond), ttl)
	if !l.Asked(h, 1, "a") || !l.Asked(h, 1, "b") {
		t.Fatalf("swept before ttl: a %v, b %v; want both kept", l.Asked(h, 1, "a"), l.Asked(h, 1, "b"))
	}
	l.Sweep(t0.Add(ttl), ttl)
	if l.Asked(h, 1, "a") || !l.Asked(h, 1, "b") {
		t.Fatalf("swept at a's ttl: a %v, b %v; want b alone", l.Asked(h, 1, "a"), l.Asked(h, 1, "b"))
	}
	l.Sweep(t0.Add(ttl+time.Second), ttl)
	if len(l.asked) != 0 {
		t.Fatalf("swept at b's ttl: %v left; want none", l.asked)
	}
}
