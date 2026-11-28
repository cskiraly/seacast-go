package seacast

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// beatCfg is a forwarding node with gossip, whose heartbeat the host runs when host is set.
func beatCfg(host bool) Config {
	return Config{Duty: DutyForward, RNode: 2, Gossip: true, DLazy: 6, GossipFactor: 0.25, GossipWindows: 3,
		Heartbeat: time.Second, HostHeartbeat: host}
}

// beatMeshRig is a node on a host mesh of B and C, with D and E subscribed outside it: gossip's
// eligible peers.
func beatMeshRig(t *testing.T, cfg Config) *nodeRig {
	var h *meshHost
	r := newNodeRigWith(t, cfg, func(nr *nodeRig) Host { h = newMeshHost(nr); return h },
		func() Queue { return NewQueue(64, nil) }, "B", "C", "D", "E")
	for _, p := range []string{"B", "C", "D", "E"} {
		h.subscribe(p, true)
	}
	for _, p := range []string{"B", "C"} {
		h.mesh[p] = true
		r.n.RelationOpened(r.now, Link{end: r.n.ends[p]}, RelationKey{Topic: "t"}, OpenJoined)
	}
	return r
}

var beatPeers = []string{"B", "C", "D", "E"}

// TestHostHeartbeatArmsNothing: a chunk in the gossip history arms the node's heartbeat, unless the
// host runs it; then no heartbeat is armed, and the host's BeatGossip gossips as the node's own
// heartbeat does.
func TestHostHeartbeatArmsNothing(t *testing.T) {
	g := rigGroup(1)
	names := map[GroupID]string{g: "g"}
	gossip := map[bool][]string{}
	for _, host := range []bool{false, true} {
		r := beatMeshRig(t, beatCfg(host))
		r.frame("B", rigChunk(g, 0))
		armed := slices.Contains(r.timers, TimerHeartbeat)
		if armed == host {
			t.Fatalf("host %v: heartbeat armed %v (timers %v)", host, armed, r.timers)
		}
		for _, p := range beatPeers {
			r.drain(p, names)
		}
		if host {
			r.n.Heartbeat(r.now, BeatGossip)
		} else {
			r.advance(time.Second)
		}
		for _, p := range beatPeers {
			gossip[host] = append(gossip[host], p+": "+strings.Join(r.drain(p, names), " "))
		}
	}
	if !slices.Equal(gossip[false], gossip[true]) {
		t.Fatalf("the host's BeatGossip %q, the node's heartbeat %q", gossip[true], gossip[false])
	}
	if gossip[true][2] == "D: " || gossip[true][3] == "E: " {
		t.Fatalf("no gossip to the peers outside the mesh: %q", gossip[true])
	}
	t.Logf("gossip: %q", gossip[true])
}

// TestHostHeartbeatPace: with paced gossip run by the host, BeatGossip queues jobs and arms no tick,
// and the host's BeatPace ticks offer what the node's own ticks offer.
func TestHostHeartbeatPace(t *testing.T) {
	g := rigGroup(1)
	names := map[GroupID]string{g: "g"}
	ticks := map[bool][]string{}
	for _, host := range []bool{false, true} {
		cfg := beatCfg(host)
		cfg.PacedGossip = true
		r := beatMeshRig(t, cfg)
		r.frame("B", rigChunk(g, 0))
		for _, p := range beatPeers {
			r.drain(p, names)
		}
		if host {
			r.n.Heartbeat(r.now, BeatGossip)
			if slices.Contains(r.timers, TimerPace) {
				t.Fatalf("a pace tick armed under the host's heartbeat: %v", r.timers)
			}
		} else {
			r.advance(time.Second)
		}
		for k := range 4 {
			if host {
				r.n.Heartbeat(r.now, BeatPace)
			} else {
				r.advance(time.Second / 16)
			}
			for _, p := range beatPeers {
				if got := r.drain(p, names); len(got) > 0 {
					ticks[host] = append(ticks[host], fmt.Sprintf("tick %d %s: %s", k, p, strings.Join(got, " ")))
				}
			}
		}
	}
	if !slices.Equal(ticks[false], ticks[true]) {
		t.Fatalf("the host's ticks %q, the node's %q", ticks[true], ticks[false])
	}
	if len(ticks[true]) < 2 {
		t.Fatalf("ticks offered %q, want one job each for D and E", ticks[true])
	}
	t.Logf("ticks: %q", ticks[true])
}

// TestHoldTTL: the node's holding lives HoldTTL heartbeats from the last copy seen; a copy renews it,
// and at zero the group expires.
func TestHoldTTL(t *testing.T) {
	g := rigGroup(1)
	cfg := beatCfg(true)
	cfg.HoldTTL = 2
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(64, nil) }, "B", "C")
	r.frame("B", rigChunk(g, 0))
	if e := r.n.mine[g]; e == nil || e.TTL != 2 {
		t.Fatalf("holding after the chunk: %+v, want TTL 2", e)
	}
	r.n.Heartbeat(r.now, BeatAge)
	r.frame("C", rigChunk(g, 0)) // a second copy renews it
	if e := r.n.mine[g]; e == nil || e.TTL != 2 {
		t.Fatalf("holding after a second copy: %+v, want TTL 2", e)
	}
	r.n.Heartbeat(r.now, BeatAge)
	c := rigChunk(g, 0)
	r.n.Admit(r.now, r.n.ends["C"], c, r.ChunkID(c)) // a copy at the host's admission renews it too
	if e := r.n.mine[g]; e == nil || e.TTL != 2 {
		t.Fatalf("holding after a copy admitted: %+v, want TTL 2", e)
	}
	r.n.Heartbeat(r.now, BeatAge)
	if r.n.expired[g] {
		t.Fatal("expired one heartbeat early")
	}
	r.n.Heartbeat(r.now, BeatAge)
	if !r.n.expired[g] || r.n.mine[g] != nil {
		t.Fatalf("after HoldTTL heartbeats: expired %v, holding %+v", r.n.expired[g], r.n.mine[g])
	}
	// Without HoldTTL nothing ages.
	cfg.HoldTTL = 0
	r = newNodeRig(t, cfg, func() Queue { return NewQueue(64, nil) }, "B")
	r.frame("B", rigChunk(g, 0))
	for range 5 {
		r.n.Heartbeat(r.now, BeatAge)
	}
	if r.n.expired[g] || r.n.mine[g] == nil {
		t.Fatal("aged without HoldTTL")
	}
}

// TestPushTTL: a push record lives PushTTL heartbeats from its last push.
func TestPushTTL(t *testing.T) {
	g := rigGroup(1)
	cfg := beatCfg(true)
	cfg.PushTTL = 2
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(64, nil) }, "B", "C")
	r.frame("B", rigChunk(g, 0))
	e := r.n.pushed.Of("C", g)
	if e == nil || !e.Bits.Has(0) || e.TTL != 2 {
		t.Fatalf("push record of C: %+v, want index 0 with TTL 2", e)
	}
	r.n.Heartbeat(r.now, BeatAge)
	if r.n.pushed.Of("C", g) == nil {
		t.Fatal("push record gone one heartbeat early")
	}
	r.n.Heartbeat(r.now, BeatAge)
	if r.n.pushed.Of("C", g) != nil {
		t.Fatal("push record kept past PushTTL")
	}
}

// forgetRoom is a byte room that records its Forget calls.
type forgetRoom struct {
	Room
	forgot []GroupID
}

func (f *forgetRoom) Forget(_ QueueRef, g GroupID) { f.forgot = append(f.forgot, g) }

// TestHaveTTLForgets: a peer's holding ages by HaveTTL; when it goes, the writer's copy goes, and a
// room that keeps its own copy is told.
func TestHaveTTLForgets(t *testing.T) {
	g := rigGroup(1)
	cfg := beatCfg(true)
	cfg.HaveTTL = 1
	clock := time.Unix(100, 0)
	room := &forgetRoom{Room: NewByteRoom(1<<30, time.Second, func() time.Time { return clock }, nil)}
	r := newNodeRigRoom(t, cfg, nil, room, func() Queue { return NewQueue(64, nil) }, "B")
	r.frame("B", Have{Group: g, Bits: bitsOf(1, 2)})
	end := r.n.ends["B"]
	if r.n.peers.Of("B", g) == nil || !r.n.w.peerHas[end].has(g, 1) {
		t.Fatal("B's holding not recorded")
	}
	r.n.Heartbeat(r.now, BeatAge)
	if r.n.peers.Of("B", g) != nil {
		t.Fatal("B's holding kept past HaveTTL")
	}
	if _, ok := r.n.w.peerHas[end][g]; ok {
		t.Fatal("the writer kept B's holding")
	}
	if !slices.Equal(room.forgot, []GroupID{g}) {
		t.Fatalf("room told %v, want [g]", room.forgot)
	}
}
