package seacast

import "slices"

// The ask cap (Config.AskCap): seacast-rs's cap_asks with its refill_asks, and with a margin h the
// predictive stop-pull. A node that decodes at K asks for no more of a coded group than it takes to
// decode, K + h: the chunks it holds and the indices it asked less than a window ago and has not
// received. An index offered past that is held back and stays offered. When a chunk of its group
// arrives, at each heartbeat, and with OneAskPerPeer at an ask's retry timer, the held-back indices
// are asked in the order held (with AskRarest, the fewest offered first: askrarest.go), while there
// is room, each of an announcer the retry picks. The retry of an index after its window is not
// capped: it replaces an ask that did not come.

// cappedGroup is a group's indices the cap held back, in the order held, once each.
type cappedGroup struct {
	g   GroupID
	idx []uint32
}

// askCapRoom says whether g has room for another new ask under the cap: while the chunks held of g
// and its asks open number fewer than K + AskCapH, and always for a group whose K is not known (its
// type is not the node's). A group that is not coded (K the count) reaches the cap only once every
// index is held or asked.
func (n *Node[P]) askCapRoom(g GroupID) bool {
	k, count := n.env().Threshold(g), n.indexCount(g)
	if k <= 0 {
		return true
	}
	return n.mine.Count(g)+n.asksOpen(g, count) < k+n.cfg.AskCapH
}

// asksOpen counts g's indices, of count, asked less than Window ago. An index held is not among
// them: its chunk's arrival dropped its time asked (Asks.Forget), and nothing asks an index held.
func (n *Node[P]) asksOpen(g GroupID, count int) int {
	open := 0
	for c := range count {
		i := uint32(c) // lint:ignore uintcast -- an index below the group's count.
		if at, ok := n.asks.at[chunkKey{g, i}]; ok && n.now.Sub(at) < n.cfg.Window {
			open++
		}
	}
	return open
}

// askCapAllows says whether a new ask of chunk i of g may go now: always without AskCap. One the
// cap holds back is kept for the refill, and the heartbeat is armed for it. An ask of i in flight
// (MayAsk's business), or of a chunk held, is not the cap's to hold.
func (n *Node[P]) askCapAllows(g GroupID, i uint32) bool {
	if !n.cfg.AskCap || n.mine.Held(g, i) {
		return true
	}
	if at, ok := n.asks.at[chunkKey{g, i}]; ok && n.now.Sub(at) < n.cfg.Window {
		return true
	}
	if n.askCapRoom(g) {
		return true
	}
	n.count(nrAskCapHeld)
	k := slices.IndexFunc(n.capped, func(c cappedGroup) bool { return c.g == g })
	if k < 0 {
		n.capped = append(n.capped, cappedGroup{g: g})
		k = len(n.capped) - 1
	}
	if !slices.Contains(n.capped[k].idx, i) {
		n.capped[k].idx = append(n.capped[k].idx, i)
	}
	n.armBeat()
	return false
}

// askCapRefill asks g's indices held back, by the cap or by one ask per peer, in the order held,
// while the cap (if on) has room, each through retryOffer, which passes over one held, in flight or
// of a group whose pull stopped, and picks its announcer. An index leaves the list once retryOffer
// has run for it, unless, with OneAskPerPeer, it found no announcer free; the group leaves once its
// list is empty, or when its pull stopped or it expired. It returns the asks made.
func (n *Node[P]) askCapRefill(g GroupID) int {
	k := slices.IndexFunc(n.capped, func(c cappedGroup) bool { return c.g == g })
	if k < 0 {
		return 0
	}
	if n.stopPull(g) || n.isExpired(g) {
		n.capped = slices.Delete(n.capped, k, k+1)
		return 0
	}
	idx := n.capped[k].idx
	var keep []uint32
	done, made := 0, 0
	for _, i := range idx {
		if n.cfg.AskCap && !n.mine.Held(g, i) && !n.askCapRoom(g) {
			break
		}
		done++
		env, wait := nodeRetryEnv[P]{n: n, why: AskWhyRefill}, false
		if n.cfg.OneAskPerPeer {
			env.wait = &wait
		}
		if _, ok := retryOffer(env, &n.asks, g, i, n.now, n.cfg.Window); ok {
			n.count(nrAskCapRefill)
			made++
		}
		if wait {
			keep = append(keep, i)
		}
	}
	// retryOffer sends; nothing it calls touches n.capped, so k still names g.
	if len(keep) == 0 && done == len(idx) {
		n.capped = slices.Delete(n.capped, k, k+1)
		return made
	}
	if len(keep) == 0 {
		n.capped[k].idx = idx[done:]
	} else {
		n.capped[k].idx = append(keep, idx[done:]...)
	}
	return made
}

// askCapRefillAll is the heartbeat's refill: askCapRefill for each group with indices held back,
// in the order first held.
func (n *Node[P]) askCapRefillAll() {
	if len(n.capped) == 0 {
		return
	}
	gs := make([]GroupID, len(n.capped))
	for k, c := range n.capped {
		gs[k] = c.g
	}
	for _, g := range gs {
		n.askCapRefill(g)
	}
}

// forgetCapped drops g's indices held back: g expired.
func (n *Node[P]) forgetCapped(g GroupID) {
	n.capped = slices.DeleteFunc(n.capped, func(c cappedGroup) bool { return c.g == g })
}
