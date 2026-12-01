package seacast

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// ageState describes what the node's heartbeat ages: its holdings, its push records and the peers'
// holdings with their lifetimes, the peers' offers by group, and the groups expired.
func ageState(r *nodeRig, names map[GroupID]string) string {
	var out []string
	for g, e := range r.n.mine {
		out = append(out, fmt.Sprintf("mine %s ttl %d", names[g], e.TTL))
	}
	for p, gs := range r.n.pushed {
		for g, e := range gs {
			out = append(out, fmt.Sprintf("pushed %s %s ttl %d", p, names[g], e.TTL))
		}
	}
	for p, gs := range r.n.peers {
		for g, e := range gs {
			out = append(out, fmt.Sprintf("has %s %s ttl %d", p, names[g], e.TTL))
		}
	}
	for p, gs := range r.n.lastOffer {
		for g := range gs {
			out = append(out, fmt.Sprintf("offer %s %s", p, names[g]))
		}
	}
	for g := range r.n.expired {
		out = append(out, "expired "+names[g])
	}
	slices.Sort(out)
	return strings.Join(out, "; ")
}

// TestOwnHeartbeatAges: without HostHeartbeat, the node's own heartbeat ages and sweeps as a host's
// phases do. The same events, then three heartbeats, run on the node's own heartbeat and on the
// host's phases in their order, leave the two nodes in the same state: g's holding, never renewed,
// expires at its second heartbeat, and the push records, B's holding of h and D's offer of h go.
func TestOwnHeartbeatAges(t *testing.T) {
	g, h := rigGroup(1), rigGroup(2)
	names := map[GroupID]string{g: "g", h: "h"}
	states := map[bool][]string{}
	for _, host := range []bool{false, true} {
		cfg := beatCfg(host)
		cfg.HoldTTL, cfg.PushTTL, cfg.HaveTTL, cfg.OfferTTL = 2, 2, 2, 1500*time.Millisecond
		cfg.AskOnOffer = true
		r := newNodeRig(t, cfg, func() Queue { return NewQueue(64, nil) }, "B", "C", "D")
		r.frame("B", rigChunk(g, 0), Have{Group: h, Bits: bitsOf(1)})
		r.frame("D", Have{Group: h, Bits: bitsOf(0), Offer: true})
		for _, p := range []string{"B", "C", "D"} {
			r.drain(p, names)
		}
		states[host] = append(states[host], ageState(r, names))
		for range 3 {
			next := r.now.Truncate(time.Second).Add(time.Second)
			r.advance(next.Sub(r.now))
			if host {
				for _, ph := range []HeartbeatPhase{BeatLimits, BeatAge, BeatSweep, BeatRelations, BeatGossip} {
					r.n.Heartbeat(r.now, ph)
				}
			}
			states[host] = append(states[host], ageState(r, names))
		}
		if !r.n.expired[g] {
			t.Errorf("host %v: g's holding didn't expire after HoldTTL heartbeats: %s", host, ageState(r, names))
		}
	}
	if !slices.Equal(states[false], states[true]) {
		t.Errorf("own heartbeat and host phases differ:\nown:  %q\nhost: %q", states[false], states[true])
	}
	t.Logf("states: %q", states[false])
}

// TestWindowForgetsGroups: a node with a live window, on its own heartbeat, takes groups through
// their slots, placed and not, each with a chunk stored, a peer's holding and an answer counted. Once
// the window has passed them, the node keeps no entry of any: no tombstone, no lifetime's number, no
// slot met, no answer count, nothing of their chunks, ids or holdings, and no peer's holding, nor what
// a peer was sent or offered (seacast-lite.md §8.1: these go at expiry, whatever HAVE_TTL is).
func TestWindowForgetsGroups(t *testing.T) {
	cfg := Config{Duty: DutyForward, RNode: 2, LiveWindow: 2, Heartbeat: time.Second, Retransmissions: 3}
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(64, nil) }, "B", "C")
	r.slots = map[GroupID]uint64{}
	r.n.AdvanceSlot(r.now, 1)
	for k := range byte(12) {
		g := rigGroup(k + 1)
		if k%2 == 0 {
			r.slots[g] = uint64(k) + 1 // placed at its slot; the others take the slot the node met them at
		}
		r.n.AdvanceSlot(r.now, uint64(k)+1)
		r.frame("B", rigChunk(g, 0), Have{Group: g, Bits: bitsOf(0, 1)})
		r.frame("C", Want{Group: g, Bits: bitsOf(0)})
		r.drain("B", nil)
		r.drain("C", nil)
		if !r.n.mine.Held(g, 0) || len(r.n.serveTx[g]) == 0 {
			t.Fatalf("group %d: held %v, answer counts %v", k+1, r.n.mine.Held(g, 0), r.n.serveTx[g])
		}
		r.takeTokenOf(g)
	}
	if len(r.n.peers) == 0 || endRecords(r) == 0 {
		t.Fatalf("before the window passed: peers' holdings %d, the ends' records %d; want some of each",
			len(r.n.peers), endRecords(r))
	}
	r.n.AdvanceSlot(r.now, 30)
	r.advance(3 * time.Second)
	left := map[string]int{"expired": len(r.n.expired), "lives": len(r.n.lives), "regSlot": len(r.n.regSlot),
		"serveTx": len(r.n.serveTx), "mine": len(r.n.mine), "chunks": len(r.n.chunks), "ids": len(r.n.ids),
		"open": len(r.n.open), "met": len(r.n.met), "peers": len(r.n.peers), "the ends' records": endRecords(r)}
	for name, k := range left {
		if k != 0 {
			t.Errorf("%s keeps %d entries once the window has passed every group", name, k)
		}
	}
}

// endRecords is how many records the writer keeps of groups, over its ends: the peers' holdings, and
// what each end was sent and offered.
func endRecords(r *nodeRig) int {
	k := 0
	for _, m := range r.n.w.peerHas {
		k += len(m)
	}
	for _, we := range r.n.w.ends {
		k += len(we.sentTo) + len(we.offeredTo)
	}
	return k
}

// TestExpireUnmetGroup: a group the node never met, which its host expires (an aggregate whose slot
// ended, say), keeps a tombstone until the window has passed the slot it expired at; then nothing of
// it is left.
func TestExpireUnmetGroup(t *testing.T) {
	r := newNodeRig(t, Config{Duty: DutyForward, LiveWindow: 2}, func() Queue { return NewQueue(8, nil) }, "B")
	r.n.AdvanceSlot(r.now, 5)
	h := rigGroup(3) // not placed
	r.n.Expire(r.now, h)
	if !r.n.isExpired(h) {
		t.Fatal("h is not expired")
	}
	r.n.AdvanceSlot(r.now, 7)
	if r.n.expired[h] || len(r.n.lives) != 0 || len(r.n.regSlot) != 0 {
		t.Fatalf("after the window: tombstone %v, lifetimes %v, slots %v", r.n.expired[h], r.n.lives, r.n.regSlot)
	}
}

// takeTokenOf takes a token of g's lifetime, as an arrival or a retry timer does.
func (r *nodeRig) takeTokenOf(g GroupID) { r.n.takeToken(g) }
