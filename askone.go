package seacast

import (
	"slices"
	"time"
)

// One ask per peer per group (Config.OneAskPerPeer): the node keeps at most one ask of a group open
// at each peer. An ask is open from when the node makes it until its chunk arrives from that peer or
// its window (Config.Window) has run, timed from the ask as the retry times it. Every ask is
// subject to the rule (on an offer, the retry, the IHAVE limits' and the ask cap's held-back asks,
// a gate's opening, the last resort) but a claim's probe.
//
// On an offer, the peer is asked for the first index drawn (with AskRarest, the first in its
// order) that may be asked, if it has no ask of the group open; the others are held back, on the
// ask cap's list (Node.capped). A retry, or a held-back ask, goes to an announcer with no ask of the
// group open (retryOffer's Outstanding), the one pickAnnouncer names: one not tried before it one that was,
// so the peer that failed comes last. A retry with no announcer free waits for the next one to come
// free (Node.oneWait); a held-back ask stays on its list. A peer comes free for a group when its
// chunk arrives, and when its ask's window has run. At the chunk's arrival, and at the ask's retry
// timer (RetrySlack after the window, by when the peer may have taken another ask of the group),
// the node asks the group's waiting retries first, uncapped as retries are, then its held-back
// indices while the ask cap has room, each of an announcer with no ask of the group open (with
// AskRarest, together, and with the timer's retry, the fewest offered first: askrarest.go). The
// heartbeat asks them too.

// peerGroup names a peer's asks of one group.
type peerGroup[P comparable] struct {
	p P
	g GroupID
}

// openAsk is the one ask of a group open at a peer: its index and when it was made.
type openAsk struct {
	i  uint32
	at time.Time
}

// askOpen says whether the node has an ask of g open at p: made less than Window ago, and its chunk
// not yet come from p.
func (n *Node[P]) askOpen(p P, g GroupID) bool {
	o, ok := n.oneOpen[peerGroup[P]{p, g}]
	return ok && n.now.Sub(o.at) < n.cfg.Window
}

// noteAsk records an ask of chunk i of g made of p, with OneAskPerPeer.
func (n *Node[P]) noteAsk(p P, g GroupID, i uint32) {
	if !n.cfg.OneAskPerPeer {
		return
	}
	if n.oneOpen == nil {
		n.oneOpen = map[peerGroup[P]]openAsk{}
	}
	n.oneOpen[peerGroup[P]{p, g}] = openAsk{i: i, at: n.now}
}

// oneAskAllows says whether an ask of chunk i of g may go to p on p's offer: always without
// OneAskPerPeer. An index in flight is MayAsk's to refuse. While p has an ask of g open, the index
// is held back on the ask cap's list, and the heartbeat is armed for it.
func (n *Node[P]) oneAskAllows(p P, g GroupID, i uint32) bool {
	if !n.cfg.OneAskPerPeer || n.mine.Held(g, i) || !n.askOpen(p, g) {
		return true
	}
	if at, ok := n.asks.at[chunkKey{g, i}]; ok && n.now.Sub(at) < n.cfg.Window {
		return true
	}
	n.count(nrOneAskHeld)
	n.holdIndex(&n.capped, g, i)
	n.armBeat()
	return false
}

// holdIndex adds chunk i of g to the list l, once, keeping groups and indices in the order first
// held.
func (n *Node[P]) holdIndex(l *[]cappedGroup, g GroupID, i uint32) {
	k := slices.IndexFunc(*l, func(c cappedGroup) bool { return c.g == g })
	if k < 0 {
		*l = append(*l, cappedGroup{g: g})
		k = len(*l) - 1
	}
	if !slices.Contains((*l)[k].idx, i) {
		(*l)[k].idx = append((*l)[k].idx, i)
	}
}

// oneAskArrived is chunk i of g's arrival from p, once the node has taken it: with OneAskPerPeer,
// if it answers p's ask of g, p is free for g again (oneAskFree).
func (n *Node[P]) oneAskArrived(p P, g GroupID, i uint32) {
	if !n.cfg.OneAskPerPeer {
		return
	}
	k := peerGroup[P]{p, g}
	if o, ok := n.oneOpen[k]; ok && o.i == i {
		delete(n.oneOpen, k)
		n.oneAskFree(g)
	}
}

// oneAskFree is a peer come free for g, with OneAskPerPeer, at its chunk's arrival or at its ask's
// retry timer (where the peer may have taken another ask of g since the window ran): due, the index
// whose retry timer this is, is retried, and g's waiting retries and held-back indices are asked
// (takeUp), each of an announcer with no ask of g open. The asks made of the waiting retries and the
// held-back indices count OneAskFreed.
func (n *Node[P]) oneAskFree(g GroupID, due ...uint32) {
	if !n.cfg.OneAskPerPeer {
		return
	}
	made := n.takeUp(g, due...)
	for range made {
		n.count(nrOneAskFreed)
	}
}

// retryWaiting asks g's retries that found no announcer free, in the order they waited, through
// retryOffer, which passes over one held, in flight or of a group whose pull stopped or that
// expired, and drops it. A retry that finds none free again keeps its place. It returns the asks
// made.
func (n *Node[P]) retryWaiting(g GroupID) int {
	k := slices.IndexFunc(n.oneWait, func(c cappedGroup) bool { return c.g == g })
	if k < 0 {
		return 0
	}
	idx := n.oneWait[k].idx
	var keep []uint32
	made := 0
	for _, i := range idx {
		wait := false
		if _, ok := retryOffer(nodeRetryEnv[P]{n: n, why: AskWhyRetry, wait: &wait}, &n.asks, g, i, n.now, n.cfg.Window); ok {
			made++
		}
		if wait {
			keep = append(keep, i)
		}
	}
	// retryOffer sends; nothing it calls touches n.oneWait when it is given wait, so k still names g.
	if len(keep) == 0 {
		n.oneWait = slices.Delete(n.oneWait, k, k+1)
	} else {
		n.oneWait[k].idx = keep
	}
	return made
}

// oneAskBeat is the heartbeat's share, with OneAskPerPeer: every group's waiting retries, in the
// order first held.
func (n *Node[P]) oneAskBeat() {
	if !n.cfg.OneAskPerPeer || len(n.oneWait) == 0 {
		return
	}
	gs := make([]GroupID, len(n.oneWait))
	for k, c := range n.oneWait {
		gs[k] = c.g
	}
	for _, g := range gs {
		n.retryWaiting(g)
	}
}

// forgetOneAsk drops g's open asks and waiting retries: g expired.
func (n *Node[P]) forgetOneAsk(g GroupID) {
	for k := range n.oneOpen {
		if k.g == g {
			delete(n.oneOpen, k)
		}
	}
	n.oneWait = slices.DeleteFunc(n.oneWait, func(c cappedGroup) bool { return c.g == g })
}

// forgetOneAskPeer drops p's open asks: its link closed.
func (n *Node[P]) forgetOneAskPeer(p P) {
	for k := range n.oneOpen {
		if k.p == p {
			delete(n.oneOpen, k)
		}
	}
}
