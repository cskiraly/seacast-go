package seacast

import (
	"slices"
	"time"
)

// HeartbeatPhase is one part of the node's heartbeat, for a host that runs the heartbeat within its
// own (Config.HostHeartbeat), each part where the host's heartbeat has its counterpart.
type HeartbeatPhase uint8

const (
	// BeatLimits: the limits start again and the chunks they held back are retried
	// (HeartbeatLimits), and the copies kept and the ties past their group's lifetime go
	// (DropStaleWaits).
	BeatLimits HeartbeatPhase = iota + 1
	// BeatAge: the node's holdings, the peers' holdings and the push records lose a heartbeat each.
	// The node's holding of a group at zero expires the group (Expire); a peer's holding at zero
	// leaves the writer's copy of it, so that a later holding names its indices anew.
	BeatAge
	// BeatGossip: the heartbeat's gossip, paced or not.
	BeatGossip
	// BeatPace: one tick of the paced gossip.
	BeatPace
)

// Heartbeat runs one phase of the node's heartbeat at now, for a host that runs the heartbeat.
func (n *Node[P]) Heartbeat(now time.Time, phase HeartbeatPhase) {
	n.now = now
	switch phase {
	case BeatLimits:
		n.count(nrHeartbeat)
		HeartbeatLimits(n.ihave, n.heldBack, n.retry)
		never := func(GroupID) bool { return false }
		for _, w := range DropStaleWaits[P](nodeGateEnv[P]{nodeReleaseEnv[P]{n, never}}, n.pending, n.ties) {
			delete(n.kept, w.ID)
		}
	case BeatAge:
		n.age()
	case BeatGossip:
		n.gossip()
	case BeatPace:
		n.count(nrPace)
		OnPaceTick(nodeGossipEnv[P]{n}, &n.pace, n.peers, n.pushed, n.now, n.cfg.Heartbeat)
	}
}

// gossip is the heartbeat's gossip, with Gossip: HeartbeatGossip, or with PacedGossip
// PaceHeartbeat, whose jobs the pace ticks offer.
func (n *Node[P]) gossip() {
	if !n.cfg.Gossip {
		return
	}
	if n.cfg.PacedGossip {
		PaceHeartbeat(nodeGossipEnv[P]{n}, &n.history, &n.pace, n.now, n.cfg.DLazy, n.cfg.GossipFactor,
			n.cfg.GossipWindows)
		return
	}
	HeartbeatGossip(nodeGossipEnv[P]{n}, &n.history, n.peers, n.pushed, n.cfg.DLazy, n.cfg.GossipFactor,
		n.cfg.GossipWindows)
}

// age is BeatAge: with HoldTTL the node's holdings age, and a group whose holding reaches zero
// expires, in the groups' order; with PushTTL the push records age; with HaveTTL the peers' holdings
// age, and the writer forgets each one that goes.
func (n *Node[P]) age() {
	if n.cfg.HoldTTL > 0 {
		var gone []GroupID
		for g, e := range n.mine {
			if e.TTL--; e.TTL <= 0 {
				gone = append(gone, g)
			}
		}
		slices.Sort(gone)
		for _, g := range gone {
			n.Expire(n.now, g)
		}
	}
	if n.cfg.PushTTL > 0 {
		n.pushed.Age()
	}
	if n.cfg.HaveTTL > 0 {
		n.peers.Age(func(p P, g GroupID, _ Bits) {
			if end, ok := n.ends[p]; ok {
				n.w.forgetPeerHas(end, g)
			}
		})
	}
}

// refreshHolding renews the lifetime of the node's holding of g, with HoldTTL: a copy of g was seen.
func (n *Node[P]) refreshHolding(g GroupID) {
	if n.cfg.HoldTTL > 0 {
		if e := n.mine[g]; e != nil {
			e.TTL = n.cfg.HoldTTL
		}
	}
}

// pushRecord is the record of what the node pushed p of g, its lifetime renewed (PushTTL).
func (n *Node[P]) pushRecord(p P, g GroupID) *Push {
	e, _ := n.pushed.Entry(p, g)
	e.TTL = n.cfg.PushTTL
	return e
}
