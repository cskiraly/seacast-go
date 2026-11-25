package seacast

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

// retryEnv is a node for RetryOffer: announcers in order, each parked, tied or with an ask
// outstanding as set. Its effects are logged in order.
type retryEnv struct {
	held, stop, expired bool
	anns                []string
	parked, tied, out   map[string]bool
	log                 []string
}

func (e *retryEnv) Held(GroupID, uint32) bool                      { return e.held }
func (e *retryEnv) StopPull(GroupID) bool                          { return e.stop }
func (e *retryEnv) Expired(GroupID) bool                           { return e.expired }
func (e *retryEnv) Announcers(GroupID, uint32) []string            { return e.anns }
func (e *retryEnv) Parked(p string, _ GroupID) bool                { return e.parked[p] }
func (e *retryEnv) Tied(p string, _ GroupID, _ uint32) bool        { return e.tied[p] }
func (e *retryEnv) Outstanding(p string, _ GroupID, _ uint32) bool { return e.out[p] }
func (e *retryEnv) LastResort(_ GroupID, i uint32) {
	e.log = append(e.log, fmt.Sprintf("last resort %d", i))
}
func (e *retryEnv) RetryLater(_ GroupID, i uint32) { e.log = append(e.log, fmt.Sprintf("later %d", i)) }
func (e *retryEnv) Ask(p string, _ GroupID, i uint32) {
	e.log = append(e.log, fmt.Sprintf("ask %s %d", p, i))
}

// TestRetryOffer: retry_offer's guards, then the announcers passed over, the last resort, the
// look again later, and the pick, each a log of the env's effects. An ask is recorded as MayAsk
// records it: the chunk's and the peer's, at now. asked lists earlier asks of chunk 2, by peer and
// how long before now.
func TestRetryOffer(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{7}, 0)
	t0, w := time.Unix(100, 0), 200*time.Millisecond
	type ask struct {
		p   string
		ago time.Duration
	}
	for _, c := range []struct {
		name  string
		env   retryEnv
		asked []ask
		want  []string
	}{
		{"held", retryEnv{held: true, anns: []string{"a"}}, nil, nil},
		{"pull stopped", retryEnv{stop: true, anns: []string{"a"}}, nil, nil},
		{"expired", retryEnv{expired: true, anns: []string{"a"}}, nil, nil},
		{"an ask in flight", retryEnv{anns: []string{"a", "b"}}, []ask{{"a", w - time.Millisecond}}, nil},
		{"an ask in flight, every announcer parked", retryEnv{anns: []string{"a"}, parked: map[string]bool{"a": true}},
			[]ask{{"a", w - time.Millisecond}}, nil},
		{"the window just closed", retryEnv{anns: []string{"a", "b"}, out: map[string]bool{"a": true}},
			[]ask{{"a", w}}, []string{"ask b 2"}},
		{"no announcer", retryEnv{}, nil, []string{"last resort 2"}},
		{"every announcer parked or tied", retryEnv{anns: []string{"a", "b"}, parked: map[string]bool{"a": true},
			tied: map[string]bool{"b": true}}, nil, []string{"last resort 2"}},
		{"the parked and the tied passed over", retryEnv{anns: []string{"a", "b", "c"}, parked: map[string]bool{"a": true},
			tied: map[string]bool{"b": true}}, nil, []string{"ask c 2"}},
		{"every one left outstanding", retryEnv{anns: []string{"a", "b", "c"}, parked: map[string]bool{"c": true},
			out: map[string]bool{"a": true, "b": true}}, nil, []string{"later 2"}},
		{"the outstanding passed over", retryEnv{anns: []string{"a", "b"}, out: map[string]bool{"a": true}}, nil,
			[]string{"ask b 2"}},
		{"the first untried", retryEnv{anns: []string{"a", "b", "c"}}, []ask{{"a", time.Second}}, []string{"ask b 2"}},
		{"the least recently tried", retryEnv{anns: []string{"b", "c", "a"}},
			[]ask{{"a", 3 * time.Second}, {"c", 2 * time.Second}, {"b", time.Second}}, []string{"ask a 2"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			var a Asks[string]
			for _, x := range c.asked {
				if !a.MayAsk(g, 2, x.p, t0.Add(-x.ago), w) {
					t.Fatalf("the earlier ask of %s refused", x.p)
				}
			}
			env := c.env
			pick, ok := RetryOffer(&env, &a, g, 2, t0, w)
			if !slices.Equal(env.log, c.want) {
				t.Fatalf("log %q, want %q", env.log, c.want)
			}
			if asked := len(c.want) == 1 && c.want[0][:3] == "ask"; ok != asked || ok && "ask "+pick+" 2" != c.want[0] {
				t.Fatalf("returned %q %v", pick, ok)
			}
			if !ok {
				return
			}
			if at, in := a.at[chunkKey{g, 2}]; !in || !at.Equal(t0) {
				t.Fatalf("the chunk's ask recorded at %v %v, want now", at, in)
			}
			if at, in := a.Tried(g, 2, pick); !in || !at.Equal(t0) {
				t.Fatalf("%s's ask recorded at %v %v, want now", pick, at, in)
			}
		})
	}
}

// TestPick: the first untried in order, else the least recently tried, the first of those tried at
// the same instant.
func TestPick(t *testing.T) {
	t0 := time.Unix(100, 0)
	for _, c := range []struct {
		cands []string
		tried map[string]int // seconds after t0
		want  string
		ok    bool
	}{
		{nil, nil, "", false},
		{[]string{"a", "b"}, nil, "a", true},
		{[]string{"a", "b"}, map[string]int{"a": 1}, "b", true},
		{[]string{"a", "b", "c"}, map[string]int{"a": 1, "c": 2}, "b", true},
		{[]string{"a", "b", "c"}, map[string]int{"a": 1, "b": 2, "c": 3}, "a", true},
		{[]string{"a", "b", "c"}, map[string]int{"a": 3, "b": 1, "c": 2}, "b", true},
		{[]string{"a", "b", "c"}, map[string]int{"a": 3, "b": 1, "c": 1}, "b", true},
		{[]string{"c", "b", "a"}, map[string]int{"a": 3, "b": 1, "c": 1}, "c", true},
	} {
		got, ok := Pick(c.cands, func(p string) (time.Time, bool) {
			s, in := c.tried[p]
			return t0.Add(time.Duration(s) * time.Second), in
		})
		if got != c.want || ok != c.ok {
			t.Fatalf("%v tried %v: %q %v, want %q %v", c.cands, c.tried, got, ok, c.want, c.ok)
		}
	}
}
