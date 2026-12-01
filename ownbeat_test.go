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
