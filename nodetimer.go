package seacast

import (
	"time"
)

// --- The node's timers ---

// after arms f, of kind, d from now: it runs at the first Tick at or after then.
func (n *Node[P]) after(kind TimerKind, d time.Duration, f func()) {
	due := n.now.Add(d)
	n.timers.push(nodeTimer{due: due, kind: kind, f: f})
	if n.hooks.armed != nil {
		n.hooks.armed(kind, due)
	}
}

// Deadline is when the node's earliest timer is due: the driver calls Tick then, or at once when it
// has passed. False: the node has no timer armed. It changes only during the node's own calls, so a
// driver reads it again after each.
func (n *Node[P]) Deadline() (time.Time, bool) {
	if len(n.timers.ts) == 0 {
		return time.Time{}, false
	}
	return n.timers.ts[0].due, true
}

// Tick runs the node's timers due by now, in the order due and, at one instant, in the order armed.
// A timer one of them arms that is due by now runs in the same Tick.
func (n *Node[P]) Tick(now time.Time) {
	for len(n.timers.ts) > 0 && !n.timers.ts[0].due.After(now) {
		t := n.timers.pop()
		n.now = now
		if n.hooks.fired != nil {
			n.hooks.fired(t.kind, t.due)
		}
		t.f()
	}
	n.now = now
}

// promiseDue is a promise's timer: Due parks p for g if the promise opened at at is still open.
// While a copy of the chunk is with the Validator, the due waits for its verdict (holdDue).
func (n *Node[P]) promiseDue(g GroupID, i uint32, p P, at time.Time) {
	n.count(nrPromise)
	if n.holdDue(g, i, p, at) {
		return
	}
	n.due(g, i, p, at, n.now)
}

// due is Promises.Due of p's promise of chunk i of g, opened at at, at now: a broken promise is
// counted, and so is the park when p was not parked for g already.
func (n *Node[P]) due(g GroupID, i uint32, p P, at, now time.Time) {
	was := n.promises.Parked(p, g, now)
	if n.promises.Due(g, i, p, at, now, n.cfg.ParkTTL) {
		n.count(nrPromiseBroken)
		if !was {
			n.count(nrParked)
		}
	}
}

// retry is the retry's timer: retryOffer for chunk i of g.
func (n *Node[P]) retry(g GroupID, i uint32) { n.retryFor(g, i, AskWhyRetry) }

// retryFor is retryOffer for chunk i of g, whose ask is for why.
func (n *Node[P]) retryFor(g GroupID, i uint32, why AskWhy) {
	n.count(nrRetry)
	retryOffer(nodeRetryEnv[P]{n: n, why: why}, &n.asks, g, i, n.now, n.cfg.Window)
}

// retryIn is a retry timer of chunk i of tok's group: the retry runs only in the group's lifetime
// the timer was armed in. A group that expired since, and came back or not, keeps none of an
// earlier lifetime's retries. With OneAskPerPeer the ask's window has run, so its peer came free for
// the group (it may have taken another ask of it since), and the retry goes with the group's waiting
// retries and held-back indices (oneAskFree).
func (n *Node[P]) retryIn(tok GroupToken, i uint32) {
	if tok != n.groupToken(tok.Group) {
		return
	}
	if !n.cfg.OneAskPerPeer {
		n.retry(tok.Group, i)
		return
	}
	n.oneAskFree(tok.Group, i)
}

// retryHeld is the retry of chunk i of g, held back by the IHAVE limits, at the heartbeat.
func (n *Node[P]) retryHeld(g GroupID, i uint32) {
	n.count(nrHeldBackRetried)
	if !n.askCapAllows(g, i) {
		return
	}
	n.retryFor(g, i, AskWhyHeldBack)
}

// lastResort is last_resort for chunk i of g, from the retry or an offer: with LastResort, Arm,
// whose timer runs askParked; otherwise nothing.
func (n *Node[P]) lastResort(g GroupID, i uint32) {
	n.count(nrLastResort)
	if n.cfg.LastResort && n.lastResorts.Arm(nodeRetryEnv[P]{n: n}, g, i, n.cfg.Promise) {
		n.count(nrLastResortArmed)
	}
}

// askParked is the last resort's timer: AskParked for chunk i of g.
func (n *Node[P]) askParked(g GroupID, i uint32) {
	n.count(nrAskParked)
	n.lastResorts.AskParked(nodeRetryEnv[P]{n: n, parked: true}, &n.asks, g, i, n.now, n.cfg.Window, n.cfg.RetrySlack)
}

// holdBack keeps the ask of chunk i of g for the node's next heartbeat, armed now if it isn't.
func (n *Node[P]) holdBack(g GroupID, i uint32) {
	n.count(nrHoldBack)
	n.heldBack.Hold(g, i)
	n.armBeat()
}

// remember is gossip_history.put, with Gossip: c joins the history, and the node's next heartbeat
// is armed if it isn't.
func (n *Node[P]) remember(c Chunk) {
	if !n.cfg.Gossip {
		return
	}
	n.history.Put(c.Group, c.Index)
	n.armBeat()
}

// ages says whether the node's heartbeat ages anything: a lifetime in heartbeats (HoldTTL, PushTTL,
// HaveTTL) or the offers' (OfferTTL) is set.
func (n *Node[P]) ages() bool {
	return n.cfg.HoldTTL > 0 || n.cfg.PushTTL > 0 || n.cfg.HaveTTL > 0 || n.cfg.OfferTTL > 0
}

// armBeat arms the node's next heartbeat if it isn't armed, at the next whole multiple of Heartbeat.
// Without a Heartbeat the node has none.
func (n *Node[P]) armBeat() {
	if !n.beat && !n.cfg.HostHeartbeat && n.cfg.Heartbeat > 0 {
		n.beat = true
		hb := n.cfg.Heartbeat
		n.after(TimerHeartbeat, hb-time.Duration(n.now.UnixNano())%hb, n.heartbeat)
	}
}

// heartbeat is the node's own heartbeat (§4.8's on_heartbeat), without HostHeartbeat: the parts a
// host's heartbeat runs, in its order. First heartbeatLimits, whose retry is the node's, and
// drop_stale_waits (BeatLimits); the ageing (BeatAge) and the sweep (BeatSweep); with Relations the
// relations' upkeep; and, with Gossip, heartbeatGossip, or with PacedGossip paceHeartbeat. The next
// heartbeat is armed while the history holds a chunk, with Relations while the node has a link,
// and with a lifetime set (ages) while the node has a link or holds a group.
func (n *Node[P]) heartbeat() {
	n.beat = false
	n.Heartbeat(n.now, BeatLimits)
	n.age()
	n.sweep()
	if n.ages() && (len(n.links) > 0 || len(n.mine) > 0) {
		n.armBeat()
	}
	if n.cfg.Relations {
		n.upkeep(n.now)
		if len(n.links) > 0 {
			n.armBeat()
		}
	}
	if n.cfg.Gossip {
		if n.cfg.PacedGossip {
			paceHeartbeat(nodeGossipEnv[P]{n}, &n.history, &n.pace, n.now, n.cfg.DLazy, n.cfg.GossipFactor,
				n.cfg.GossipWindows)
			n.armPace()
		} else {
			heartbeatGossip(nodeGossipEnv[P]{n}, &n.history, n.peers, n.pushed, n.cfg.DLazy, n.cfg.GossipFactor,
				n.cfg.GossipWindows)
		}
		if !n.history.Empty() {
			n.armBeat()
		}
	}
}

// armPace arms the next pace tick, Heartbeat / 16 from now, if it isn't armed and a job waits.
func (n *Node[P]) armPace() {
	if !n.ticking && n.pace.Len() > 0 {
		n.ticking = true
		n.after(TimerPace, n.cfg.Heartbeat/16, n.paceTick)
	}
}

// paceTick is the paced gossip's tick: onPaceTick, the next tick armed while a job waits.
func (n *Node[P]) paceTick() {
	n.count(nrPace)
	n.ticking = false
	n.paceOne()
	n.armPace()
}
