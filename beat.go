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
	// (heartbeatLimits), and the copies kept and the ties past their group's lifetime go
	// (dropStaleWaits).
	BeatLimits HeartbeatPhase = iota + 1
	// BeatAge: the node's holdings, the peers' holdings and the push records lose a heartbeat each.
	// The node's holding of a group at zero expires the group (Expire); a peer's holding at zero
	// leaves the writer's copy of it, so that a later holding names its indices anew.
	BeatAge
	// BeatSweep: the offers past OfferTTL go, with the tries, last resorts and parks past theirs.
	BeatSweep
	// BeatGossip: the heartbeat's gossip, paced or not.
	BeatGossip
	// BeatPace: one tick of the paced gossip.
	BeatPace
	// BeatRelations: with Relations, the relations' upkeep (§4.1's maintain_relations), which
	// §4.8's heartbeat runs after the limits and before the gossip.
	BeatRelations
)

// Heartbeat runs one phase of the node's heartbeat at now, for a host that runs the heartbeat.
func (n *Node[P]) Heartbeat(now time.Time, phase HeartbeatPhase) {
	n.now = now
	switch phase {
	case BeatLimits:
		n.count(nrHeartbeat)
		if n.cfg.RarestAsks {
			rarestWithin(n.heldBack.order, func(k chunkKey) chunkKey { return k }, n.offers.Count)
		}
		heartbeatLimits(&n.ihave, &n.heldBack, n.retryHeld)
		n.takeUpAll()
		n.dropStaleWaits()
	case BeatAge:
		n.age()
	case BeatSweep:
		n.sweep()
	case BeatGossip:
		n.gossip()
	case BeatPace:
		n.count(nrPace)
		n.paceOne()
	case BeatRelations:
		if n.cfg.Relations {
			n.upkeep(now)
		}
	}
}

// paceOne is one pace tick: onPaceTick, or with PaceSkipHeld onPaceTickSkipHeld.
func (n *Node[P]) paceOne() bool {
	if n.cfg.PaceSkipHeld {
		return onPaceTickSkipHeld(nodeGossipEnv[P]{n}, &n.pace, n.peers, n.pushed, n.now, n.cfg.Heartbeat)
	}
	return onPaceTick(nodeGossipEnv[P]{n}, &n.pace, n.peers, n.pushed, n.now, n.cfg.Heartbeat)
}

// sweep is BeatSweep, with OfferTTL: each peer's offers of a group past OfferTTL since its last offer
// of it go, as drop_offer, in the peers' and the groups' order; the tries, last-resort counts, times
// asked and parks age; and the retry runs for each chunk not held whose ask or promise went. Then,
// with StartDelay, each group an offer of which went drops its known_at if the node no longer
// tracks it (forgetIdleKnown).
func (n *Node[P]) sweep() {
	ttl := n.cfg.OfferTTL
	if ttl <= 0 {
		return
	}
	var retry []chunkKey
	var aged []GroupID // with StartDelay, the groups an offer of which went
	peers := make([]P, 0, len(n.lastOffer))
	for p := range n.lastOffer {
		peers = append(peers, p)
	}
	slices.Sort(peers)
	for _, p := range peers {
		byGroup := n.lastOffer[p]
		for _, g := range sortedKeys(byGroup) {
			if n.now.Sub(byGroup[g]) < ttl {
				continue
			}
			delete(byGroup, g)
			if n.cfg.StartDelay > 0 {
				aged = append(aged, g)
			}
			for _, i := range n.offers.Indices(p, g) {
				if n.dropAgedOffer(p, g, i) {
					retry = append(retry, chunkKey{g, i})
				}
			}
		}
		if len(byGroup) == 0 {
			delete(n.lastOffer, p)
		}
	}
	n.asks.Sweep(n.now, n.cfg.Window, ttl)
	n.lastResorts.Sweep(n.now, ttl)
	n.promises.Sweep(n.now)
	for _, k := range retry {
		if !n.mine.Held(k.g, k.i) {
			n.retry(k.g, k.i)
		}
	}
	for _, g := range aged {
		n.forgetIdleKnown(g)
	}
}

// dropAgedOffer is drop_offer for p's offer of chunk i of g, past OfferTTL: the offer goes, an ask of
// the chunk still queued to p leaves its queue, and p's promise of it closes. It says whether an ask
// or a promise went.
func (n *Node[P]) dropAgedOffer(p P, g GroupID, i uint32) bool {
	n.offers.Drop(p, g, i)
	open := false
	k := askKey[P]{chunkKey{g, i}, p}
	if _, queued := n.queued[k]; queued {
		delete(n.queued, k)
		if end, ok := n.ends[p]; ok {
			n.w.dropTiedAsks(end, g, i)
		}
		n.count(nrAskDroppedWithOffer)
		open = true
	}
	if n.promises.Promised(p, g, i) {
		n.promises.CloseFrom(g, i, p)
		n.count(nrPromiseClosedWithOffer)
		open = true
	}
	return open
}

// addOffer is add_offer with the offers' bound and lifetime: p's offer of chunk i of g renews its
// offers of g (OfferTTL).
func (n *Node[P]) addOffer(p P, g GroupID, i uint32) {
	if i >= MaxPlainChunks {
		return
	}
	if n.cfg.OfferTTL > 0 || n.cfg.OfferGroupsPerPeer > 0 {
		if n.lastOffer == nil {
			n.lastOffer = map[P]map[GroupID]time.Time{}
		}
		byGroup := n.lastOffer[p]
		if byGroup == nil {
			byGroup = map[GroupID]time.Time{}
			n.lastOffer[p] = byGroup
		}
		byGroup[g] = n.now
	}
	n.offers.Add(p, g, i)
}

// offerAdmitted says whether p's offers of g are kept: with OfferGroupsPerPeer, g's gate is open
// (it is bound to an installed block), p's offers name g already, or fewer of the groups p's offers
// name have their gate shut than the bound. That is seacast.md §4.3's admitted, a bound on p's
// unknown groups, which takes MAX_PENDING_GROUPS from seacast-lite.md §8.2: it counts only the
// groups not yet bound, and every offer for an admitted group is kept. A group stops counting when
// its gate opens.
func (n *Node[P]) offerAdmitted(p P, g GroupID) bool {
	if n.cfg.OfferGroupsPerPeer <= 0 {
		return true
	}
	byGroup := n.lastOffer[p]
	if _, known := byGroup[g]; known || n.authenticable(g) {
		return true
	}
	shut := 0
	for h := range byGroup {
		if !n.authenticable(h) {
			if shut++; shut >= n.cfg.OfferGroupsPerPeer {
				return false
			}
		}
	}
	return true
}

// offerLapsed says whether p's offers of g are past OfferTTL, not swept yet.
func (n *Node[P]) offerLapsed(p P, g GroupID) bool {
	if n.cfg.OfferTTL <= 0 {
		return false
	}
	at, ok := n.lastOffer[p][g]
	return ok && n.now.Sub(at) >= n.cfg.OfferTTL
}

// gossip is the heartbeat's gossip, with Gossip: heartbeatGossip, or with PacedGossip
// paceHeartbeat, whose jobs the pace ticks offer.
func (n *Node[P]) gossip() {
	if !n.cfg.Gossip {
		return
	}
	if n.cfg.PacedGossip {
		paceHeartbeat(nodeGossipEnv[P]{n}, &n.history, &n.pace, n.now, n.cfg.DLazy, n.cfg.GossipFactor,
			n.cfg.GossipWindows)
		return
	}
	heartbeatGossip(nodeGossipEnv[P]{n}, &n.history, n.peers, n.pushed, n.cfg.DLazy, n.cfg.GossipFactor,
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

// pushRecord is note_push's record of what the node pushed p of g, before its caller sets the
// index: the proof guard's clock started now when it holds no index, made or emptied by an unpush
// (first_push), and its lifetime renewed (PushTTL).
func (n *Node[P]) pushRecord(p P, g GroupID) *Push {
	e, _ := n.pushed.Entry(p, g)
	if e.Bits.Count() == 0 {
		e.First = n.now
	}
	e.TTL = n.cfg.PushTTL
	return e
}
