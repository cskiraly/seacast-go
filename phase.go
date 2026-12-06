package seacast

import (
	"slices"
	"time"
)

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

// noteKnown records known_at(g) as now, with StartDelay, unless recorded or g expired.
func (n *Node[P]) noteKnown(g GroupID) {
	if n.cfg.StartDelay <= 0 {
		return
	}
	if _, ok := n.knownAt[g]; ok || n.isExpired(g) {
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
// offered of the group and not held (its ledger) is asked, each index within the ask cap and as the
// retry asks it. With RarestAsks the node draws the ledger's order and puts the rarest first
// (seacast-rs 4d3a340d47's shuffle, then rarest_first); without, it goes in index order. A group that expired or whose pull stopped asks nothing here;
// nor does one whose gate is shut, or whose gate's opening is still in progress (it waits for the
// host's FinishGate or for verdicts): that opening asks its ledger.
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
	if n.opening(g) {
		return // its release asks the ledger once the copies it resumes are in
	}
	n.count(nrStartEnded)
	idx := n.offers.Ledger(g, n.links, func(i uint32) bool { return n.mine.Held(g, i) })
	if n.cfg.RarestAsks {
		drawOrder(idx, nodeOfferEnv[P]{n})
	}
	n.rarestFirst(g, idx)
	for _, i := range idx {
		if !n.askCapAllows(g, i) {
			continue // held back: the cap's take-up asks it (askCapRefill)
		}
		RetryOffer(nodeRetryEnv[P]{n: n, why: AskWhyStart}, &n.asks, g, i, n.now, n.cfg.Window)
	}
}

// opening says whether an opening of g's gate is in progress: an opening that waits for the host's
// FinishGate or for the validator's verdicts, and whose release asks g's ledger (releaseGate).
func (n *Node[P]) opening(g GroupID) bool {
	for _, o := range n.gates {
		if slices.Contains(o.groups, g) {
			return true
		}
	}
	return false
}

// forgetIdleKnown drops known_at(g) of a group the node no longer tracks, at the OfferTTL sweep that
// took an offer of it: no start timer waits for it (one does while its delay runs, armed by the
// offer that recorded it), the node holds none of it, and no peer offers it. Nothing else would drop
// it where g never expires (with LiveWindow 0 no window keeps g, and HoldTTL ages only holdings). A
// later offer starts g's delay again.
func (n *Node[P]) forgetIdleKnown(g GroupID) {
	if _, ok := n.knownAt[g]; !ok || n.startArmed[g] || n.mine.Count(g) > 0 {
		return
	}
	if len(n.offers.Groups(func(h GroupID) bool { return h == g })) > 0 {
		return
	}
	delete(n.knownAt, g)
}

// forgetPhase drops what PushPhase and StartDelay keep of g, at its expiry.
func (n *Node[P]) forgetPhase(g GroupID) {
	delete(n.firstChunk, g)
	delete(n.knownAt, g)
	delete(n.startArmed, g)
}

// forgetPassedPhase drops what PushPhase and StartDelay keep of each group whose slot the live
// window has passed at slot (forgetPhase), where no expiry did: a group the node never registered,
// which AdvanceSlot's expiry doesn't visit (the host's Known before any traffic of it, or a row the
// node stored only through a column's projection). A group neither its type nor the registry places
// keeps it. A start timer still armed for such a group asks nothing (startEnded finds it expired).
func (n *Node[P]) forgetPassedPhase(slot uint64) {
	passed := func(g GroupID) bool {
		s, ok := n.registrySlot(g)
		return ok && s+n.cfg.LiveWindow <= slot
	}
	for g := range n.knownAt {
		if passed(g) {
			n.forgetPhase(g)
		}
	}
	for g := range n.firstChunk {
		if passed(g) {
			n.forgetPhase(g)
		}
	}
}
