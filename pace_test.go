package seacast

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

// TestPaceStale: a job is stale from a heartbeat after it was queued, and not before.
func TestPaceStale(t *testing.T) {
	at, hb := time.Unix(10, 0), 700*time.Millisecond
	for _, c := range []struct {
		d    time.Duration
		want bool
	}{{-time.Second, false}, {0, false}, {hb - 1, false}, {hb, true}, {hb + 1, true}, {time.Hour, true}} {
		if got := PaceStale(at, at.Add(c.d), hb); got != c.want {
			t.Errorf("PaceStale %v after: %v, want %v", c.d, got, c.want)
		}
	}
}

// paceString writes a job as "peer chunks queued", its chunks as gossipString writes them and its
// time from t0.
func paceString(j PaceJob[string], g, h GroupID, t0 time.Time) string {
	return fmt.Sprintf("%s %s %v", j.Peer, gossipString(j.IDs, g, h), j.At.Sub(t0))
}

// TestPaceQueue: a group discarded leaves every job, each its own copy of the chunks, and a job left
// with none stays; Next takes the jobs in the order queued, dropping those stale or to a peer gone.
func TestPaceQueue(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{7}, 0)
	h := NewGroupID(TypePayload, [32]byte{8}, 0)
	t0, hb := time.Unix(10, 0), 700*time.Millisecond
	var gi, hi Bits
	gi.Set(0)
	gi.Set(1)
	hi.Set(2)
	ids := []GroupBits{{g, gi}, {h, hi}}
	var pq PaceQueue[string]
	pq.Push("a", ids, t0)
	pq.Push("b", ids, t0)
	pq.Push("c", []GroupBits{{g, gi}}, t0.Add(hb/2))
	pq.Push("e", ids, t0)
	pq.Push("d", ids, t0.Add(hb/2))
	pq.Discard(g)
	if pq.Len() != 5 {
		t.Fatalf("g discarded: %d jobs, want 5", pq.Len())
	}
	notB := func(p string) bool { return p != "b" }
	var got []string
	for _, now := range []time.Time{t0.Add(hb - 1), t0.Add(hb - 1), t0.Add(hb), t0.Add(hb)} {
		if j, ok := pq.Next(now, hb, notB); ok {
			got = append(got, paceString(j, g, h, t0))
		} else {
			got = append(got, "none")
		}
	}
	if want := []string{"a [h:[2]] 0s", "c [] 350ms", "d [h:[2]] 350ms", "none"}; !slices.Equal(got, want) ||
		pq.Len() != 0 {
		t.Fatalf("taken %q, %d left; want %q, none", got, pq.Len(), want)
	}
}

// fakePaceEnv is a fakeGossipEnv in which every peer but gone is connected.
type fakePaceEnv struct {
	*fakeGossipEnv
	gone string
}

func (e fakePaceEnv) Connected(p string) bool { return p != e.gone }

// TestOnPaceTick: a tick offers the first job to a peer still connected, less what the peer holds,
// and ends, also when that leaves nothing to offer; with no job left it offers nothing.
func TestOnPaceTick(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{7}, 0)
	t0, hb := time.Unix(10, 0), 700*time.Millisecond
	peers, pushed := PeerHoldings[string]{}, Pushes[string]{}
	var held, both Bits
	held.Set(0)
	both.Set(0)
	both.Set(1)
	peers.Absorb("q", g, held, false, false, 1)
	env := fakePaceEnv{fakeGossipEnv: &fakeGossipEnv{}, gone: "x"}
	var pq PaceQueue[string]
	pq.Push("x", []GroupBits{{g, both}}, t0)
	pq.Push("q", []GroupBits{{g, both}}, t0)
	pq.Push("q", []GroupBits{{g, held}}, t0)
	pq.Push("r", []GroupBits{{g, held}}, t0)
	var got []string
	for range 4 {
		env.offers = nil
		ok := onPaceTick(env, &pq, peers, pushed, t0.Add(50*time.Millisecond), hb)
		got = append(got, fmt.Sprintf("%v %q", ok, env.offers))
	}
	if want := []string{`true ["q [1]"]`, `true []`, `true ["r [0]"]`, `false []`}; !slices.Equal(got, want) {
		t.Fatalf("ticks %q, want %q", got, want)
	}
}

// targetGossipEnv is fakeGossipEnv with targets (to: the groups each peer may be offered) and, with
// batch, a peer's offers sent together. Its offers name their groups.
type targetGossipEnv struct {
	*fakeGossipEnv
	to    map[string][]GroupID
	batch bool
	names map[GroupID]string
}

func (e *targetGossipEnv) targeted() bool                    { return true }
func (e *targetGossipEnv) GossipTo(p string, g GroupID) bool { return slices.Contains(e.to[p], g) }
func (e *targetGossipEnv) batched() bool                     { return e.batch }
func (e *targetGossipEnv) Announce(p string, g GroupID, b Bits) {
	e.offers = append(e.offers, fmt.Sprintf("%s %s%v", p, e.names[g], b.Indices()))
}
func (e *targetGossipEnv) AnnounceAll(p string, offers []Have) {
	s := p
	for _, h := range offers {
		s += fmt.Sprintf(" %s%v", e.names[h.Group], h.Bits.Indices())
	}
	e.offers = append(e.offers, s+" (together)")
}

// TestGossipTargets: with targets, a peer drawn is offered only the groups it may be offered, and a
// peer that may be offered none is not eligible: the draw is of 3 peers, not 4. Batched, a peer's two
// offers go together, and a single offer goes alone either way. The paced heartbeat queues each peer
// a job of its own groups.
func TestGossipTargets(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{7}, 0)
	h := NewGroupID(TypePayload, [32]byte{8}, 0)
	newEnv := func(batch bool) (*targetGossipEnv, *GossipHistory) {
		env := &targetGossipEnv{fakeGossipEnv: &fakeGossipEnv{eligible: []string{"a", "b", "c", "d"}},
			to: map[string][]GroupID{"a": {g}, "b": {g, h}, "d": {h}}, batch: batch, names: map[GroupID]string{g: "g", h: "h"}}
		var x GossipHistory
		x.Put(g, 0)
		x.Put(h, 1)
		return env, &x
	}
	for _, batch := range []bool{false, true} {
		env, x := newEnv(batch)
		heartbeatGossip(env, x, PeerHoldings[string]{}, Pushes[string]{}, 1, 1, 2)
		want := []string{"a g[0]", "b g[0]", "b h[1]", "d h[1]"}
		if batch {
			want = []string{"a g[0]", "b g[0] h[1] (together)", "d h[1]"}
		}
		if !slices.Equal(env.offers, want) || !slices.Equal(env.samples, []int{3}) {
			t.Errorf("batched %v: offered %q from draws of %v; want %q from 3", batch, env.offers, env.samples, want)
		}
	}
	env, x := newEnv(false)
	var pq PaceQueue[string]
	t0, hb := time.Unix(10, 0), 700*time.Millisecond
	paceHeartbeat(env, x, &pq, t0, 1, 1, 2)
	var got []string
	all := func(string) bool { return true }
	for j, ok := pq.Next(t0, hb, all); ok; j, ok = pq.Next(t0, hb, all) {
		got = append(got, paceString(j, g, h, t0))
	}
	if want := []string{"a [g:[0]] 0s", "b [g:[0] h:[1]] 0s", "d [h:[1]] 0s"}; !slices.Equal(got, want) {
		t.Errorf("paced: queued %q, want %q", got, want)
	}
}

// gossipToHost is the node rig's host with gossip targets: every peer may be offered group 1 alone.
type gossipToHost struct{ *nodeRig }

func (gossipToHost) GossipTo(_ string, g GroupID) bool { return g == rigGroup(1) }

// TestNodeGossipOneEntry: the node's gossip env is targeted only for a host with GossipTargets, and
// batched only with GossipOneEntry. Its AnnounceAll queues the offers as one entry, each counted as a
// gossip offer.
func TestNodeGossipOneEntry(t *testing.T) {
	g, h := rigGroup(1), rigGroup(2)
	queue := func() Queue { return NewQueue(8, nil) }
	r := newNodeRig(t, Config{}, queue, "B")
	if e := (nodeGossipEnv[string]{r.n}); e.targeted() || e.batched() {
		t.Fatalf("a plain host and config: targeted %v, batched %v", e.targeted(), e.batched())
	}
	r = newNodeRigWith(t, Config{GossipOneEntry: true}, func(r *nodeRig) Host { return gossipToHost{r} }, queue, "B")
	e := nodeGossipEnv[string]{r.n}
	if !e.targeted() || !e.batched() || !e.GossipTo("B", g) || e.GossipTo("B", h) {
		t.Fatalf("targeted %v, batched %v, g %v, h %v", e.targeted(), e.batched(), e.GossipTo("B", g), e.GossipTo("B", h))
	}
	rules := map[nodeRule]int{}
	r.n.hooks.rule = func(nr nodeRule) { rules[nr]++ }
	e.AnnounceAll("B", []Have{{Group: g, Bits: bitsOf(0), Offer: true}, {Group: h, Bits: bitsOf(1), Offer: true}})
	if got, want := r.drain("B", map[GroupID]string{g: "g", h: "h"}), []string{"offer:g[0] offer:h[1]"}; !slices.Equal(got, want) || rules[nrGossip] != 2 {
		t.Fatalf("written %q with %d gossip offers counted; want %q and 2", got, rules[nrGossip], want)
	}
}

// TestPaceHeartbeat: the heartbeat queues the history's chunks for gossipCount of the eligible, as
// drawn, at its time, offers nothing itself, and moves the history on as heartbeatGossip does.
func TestPaceHeartbeat(t *testing.T) {
	g := NewGroupID(TypePayload, [32]byte{7}, 0)
	t0, hb := time.Unix(10, 0), 700*time.Millisecond
	env := &fakeGossipEnv{eligible: []string{"a", "b", "c", "d", "e"}}
	var x GossipHistory
	var pq PaceQueue[string]
	x.Put(g, 0)
	all := func(string) bool { return true }
	for beat, want := range [][]string{
		{"d [g:[0]] 0s", "e [g:[0]] 0s"}, {"d [g:[0]] 700ms", "e [g:[0]] 700ms"}, {"d [] 1.4s", "e [] 1.4s"},
	} {
		now := t0.Add(time.Duration(beat) * hb)
		paceHeartbeat(env, &x, &pq, now, 1, 0.5, 2)
		var got []string
		for j, ok := pq.Next(now, hb, all); ok; j, ok = pq.Next(now, hb, all) {
			got = append(got, paceString(j, g, g, t0))
		}
		if !slices.Equal(got, want) || env.offers != nil {
			t.Fatalf("heartbeat %d: queued %q, offered %q; want %q, nothing", beat+1, got, env.offers, want)
		}
	}
	if !slices.Equal(env.samples, []int{2, 2, 2}) || !x.Empty() {
		t.Fatalf("samples of %v, history empty %v; want 2 each heartbeat, empty", env.samples, x.Empty())
	}
}
