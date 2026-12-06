package seacast

import "time"

// The push phase and the start delay (Config.PushPhase and Config.StartDelay: seacast-rs's
// push_phase and start_delay, EIP-8529's PUSH_PHASE and REQUEST_DELAY). Each reads a time the node
// keeps for a group only while its option is set: when it stored its first chunk of the group
// (firstChunk), and when it learned of the group (knownAt, seacast-rs's known_at). Both go with the
// group's expiry, as does the start timer's mark.

// noteStored records that the node stored a chunk of g now, from the network or from its own decode:
// g's first chunk with PushPhase, and known_at(g) with StartDelay, each unless recorded.
func (n *Node[P]) noteStored(g GroupID) {
	if n.cfg.PushPhase > 0 {
		if _, ok := n.firstChunk[g]; !ok {
			if n.firstChunk == nil {
				n.firstChunk = map[GroupID]time.Time{}
			}
			n.firstChunk[g] = n.now
		}
	}
	n.noteKnown(g)
}

// noteKnown records known_at(g) as now, with StartDelay, unless recorded.
func (n *Node[P]) noteKnown(g GroupID) {
	if n.cfg.StartDelay <= 0 {
		return
	}
	if _, ok := n.knownAt[g]; ok {
		return
	}
	if n.knownAt == nil {
		n.knownAt = map[GroupID]time.Time{}
	}
	n.knownAt[g] = n.now
}

// pushPhaseOver says whether g's push phase has run at the node: PushPhase is set, and PushPhase has
// run since the node stored its first chunk of g. Before that first chunk the phase has not begun.
// The forward and the rebuilt pushes read it; a source's pushes (Publish) never do, and Publish
// stores no chunk through noteStored.
func (n *Node[P]) pushPhaseOver(g GroupID) bool {
	if n.cfg.PushPhase <= 0 {
		return false
	}
	at, ok := n.firstChunk[g]
	return ok && n.now.Sub(at) >= n.cfg.PushPhase
}

// startWaits says whether g's asks wait for its start delay: StartDelay is set, known_at(g) is
// recorded, and StartDelay has not run since. While they wait, it arms g's start timer, once.
func (n *Node[P]) startWaits(g GroupID) bool {
	if n.cfg.StartDelay <= 0 {
		return false
	}
	at, ok := n.knownAt[g]
	if !ok {
		return false
	}
	end := at.Add(n.cfg.StartDelay)
	if !n.now.Before(end) {
		return false
	}
	if !n.startArmed[g] {
		if n.startArmed == nil {
			n.startArmed = map[GroupID]bool{}
		}
		n.startArmed[g] = true
		tok := n.takeToken(g)
		n.after(TimerStart, end.Sub(n.now), func() { n.startEnded(tok) })
	}
	return true
}

// startEnded is the end of the start delay of the group tok names, in the lifetime it names: what is
// offered of the group and not held (its ledger, the rarest first with RarestAsks) is asked, each
// index as the retry asks it. A group that expired, whose pull stopped, or whose gate is shut asks
// nothing here; the gate's opening asks its ledger.
func (n *Node[P]) startEnded(tok GroupToken) {
	g := tok.Group
	if tok != n.groupToken(g) {
		return // its lifetime ended, and its mark with it
	}
	delete(n.startArmed, g)
	if n.isExpired(g) || n.stopPull(g) {
		return
	}
	if !n.authenticable(g) {
		n.meetGate(g)
		return
	}
	n.count(nrStartEnded)
	idx := n.offers.Ledger(g, n.links, func(i uint32) bool { return n.mine.Held(g, i) })
	n.rarestFirst(g, idx)
	for _, i := range idx {
		RetryOffer(nodeRetryEnv[P]{n: n, why: AskWhyStart}, &n.asks, g, i, n.now, n.cfg.Window)
	}
}

// forgetPhase drops what PushPhase and StartDelay keep of g, at its expiry.
func (n *Node[P]) forgetPhase(g GroupID) {
	delete(n.firstChunk, g)
	delete(n.knownAt, g)
	delete(n.startArmed, g)
}
