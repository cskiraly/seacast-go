package seacast

import (
	"cmp"
	"slices"
)

// Rarest-first asks (Config.RarestAsks, EIP-8529's Request rule: "SHOULD first request the chunks
// that the fewest of its peers announced"). These go in that order, within each group: an offer's
// candidates (Frame, after their draw; SelectOffers, after the host's), the indices a gate's opening
// retries (its ledger), the IHAVE limits' held-back asks at the heartbeat, and the indices held back
// and the retries waiting for an announcer free, taken up together (takeUpRarest), with OneAskPerPeer
// also with the retry whose ask's window has run. Without OneAskPerPeer that retry runs alone. The
// retries of OfferTTL's sweep and the last resort's asks keep their own order. A chunk's count is how
// many peers' offers of it the node keeps (Offers.Count). Ties keep the order they had, which for a
// list the node keeps is the order of its last sort.

// takeUp asks what the node keeps of g when a peer may have come free for it (a chunk of g arrived,
// an ask's window ran) or room opened under the ask cap: due, the indices whose ask's window has
// run, are retried, then g's retries waiting for an announcer free (OneAskPerPeer), in the order
// they waited, then its indices held back (askCapRefill), in the order held. With RarestAsks all go
// together (takeUpRarest). It returns the asks made of the waiting retries and held-back indices.
func (n *Node[P]) takeUp(g GroupID, due ...uint32) int {
	if n.cfg.RarestAsks {
		return n.takeUpRarest(g, due)
	}
	for _, i := range due {
		n.retry(g, i)
	}
	return n.retryWaiting(g) + n.askCapRefill(g)
}

// takeUpItem is one of takeUpRarest's asks: an index and the list it came from.
type takeUpItem struct {
	i    uint32
	from takeUpFrom
}

// takeUpFrom is where an index of takeUpRarest's comes from, in the order its ties go.
type takeUpFrom int

const (
	fromDue     takeUpFrom = iota // its ask's window has run: retried
	fromWaiting                   // a retry waiting for an announcer free
	fromHeld                      // held back by the ask cap or one ask per peer
)

// takeUpRarest is takeUp with RarestAsks: due, g's waiting retries and its held-back indices go
// together, those the fewest peers offered first; ties go due first, then waiting, then held back,
// each list in its order. Each is asked as retry, retryWaiting or askCapRefill would ask it, and
// kept and counted as they would: a retry (due or waiting) that finds no announcer free waits, one
// due counting OneAskHeld and arming the heartbeat as RetryLater would, and RetryDeferred twice, as
// retry and then retryWaiting would, unless it was waiting already (then it is tried twice here
// too); a held-back index with no announcer free stays held, and so does every held-back index
// after the first that finds the ask cap full. A group whose pull stopped or that expired has its
// held-back indices dropped, as askCapRefill drops them. It returns the asks made of the waiting
// retries and held-back indices.
func (n *Node[P]) takeUpRarest(g GroupID, due []uint32) int {
	items := make([]takeUpItem, 0, len(due))
	for _, i := range due {
		n.count(nrRetry)
		items = append(items, takeUpItem{i, fromDue})
	}
	kw := slices.IndexFunc(n.oneWait, func(c cappedGroup) bool { return c.g == g })
	if kw >= 0 {
		for _, i := range n.oneWait[kw].idx {
			items = append(items, takeUpItem{i, fromWaiting})
		}
	}
	kc := slices.IndexFunc(n.capped, func(c cappedGroup) bool { return c.g == g })
	if kc >= 0 && (n.stopPull(g) || n.isExpired(g)) {
		n.capped = slices.Delete(n.capped, kc, kc+1)
		kc = -1
	}
	if kc >= 0 {
		for _, i := range n.capped[kc].idx {
			items = append(items, takeUpItem{i, fromHeld})
		}
	}
	rarestWithin(items, func(it takeUpItem) chunkKey { return chunkKey{g, it.i} }, n.offers.Count)
	var waiting, held []uint32
	full, made := false, 0
	for _, it := range items {
		if it.from == fromHeld {
			if full || n.cfg.AskCap && !n.mine.Held(g, it.i) && !n.askCapRoom(g) {
				full = true // askCapRefill's stop: the rest stay held
				held = append(held, it.i)
				continue
			}
			env, wait := nodeRetryEnv[P]{n: n, why: AskWhyRefill}, false
			if n.cfg.OneAskPerPeer {
				env.wait = &wait
			}
			if _, ok := RetryOffer(env, &n.asks, g, it.i, n.now, n.cfg.Window); ok {
				n.count(nrAskCapRefill)
				made++
			}
			if wait {
				held = append(held, it.i)
			}
			continue
		}
		wait := false
		env := nodeRetryEnv[P]{n: n, why: AskWhyRetry, wait: &wait}
		if _, ok := RetryOffer(env, &n.asks, g, it.i, n.now, n.cfg.Window); ok && it.from == fromWaiting {
			made++
		}
		if wait && it.from == fromDue && (kw < 0 || !slices.Contains(n.oneWait[kw].idx, it.i)) {
			// takeUp off retries it again at once among the waiting retries, where it waits again: the
			// second deferral is counted here too, so that RetryDeferred is the same on and off.
			n.count(nrRetryDeferred)
		}
		if wait && !slices.Contains(waiting, it.i) {
			waiting = append(waiting, it.i)
			if it.from == fromDue {
				n.count(nrOneAskHeld)
				n.armBeat()
			}
		}
	}
	// RetryOffer sends; nothing it calls touches n.oneWait or n.capped when it is given wait, nor
	// n.capped without, so kw and kc still name g.
	switch {
	case kw >= 0 && len(waiting) == 0:
		n.oneWait = slices.Delete(n.oneWait, kw, kw+1)
	case kw >= 0:
		n.oneWait[kw].idx = waiting
	case len(waiting) > 0:
		n.oneWait = append(n.oneWait, cappedGroup{g: g, idx: waiting})
	}
	switch {
	case kc >= 0 && len(held) == 0:
		n.capped = slices.Delete(n.capped, kc, kc+1)
	case kc >= 0:
		n.capped[kc].idx = held
	}
	return made
}

// takeUpAll is the heartbeat's take-up: every group's waiting retries (OneAskPerPeer), then every
// group's held-back indices, each in the order first held; with RarestAsks each group's together
// (takeUpRarest), the groups with retries waiting first, in the order first held.
func (n *Node[P]) takeUpAll() {
	if !n.cfg.RarestAsks {
		n.oneAskBeat()
		n.askCapRefillAll()
		return
	}
	var gs []GroupID
	for _, c := range n.oneWait {
		gs = append(gs, c.g)
	}
	for _, c := range n.capped {
		if !slices.Contains(gs, c.g) {
			gs = append(gs, c.g)
		}
	}
	for _, g := range gs {
		n.takeUpRarest(g, nil)
	}
}

// rarestWithin orders xs, each the chunk key names, so that within each group the chunks the fewest
// peers offered (count) go first: a group's items take the places its items had, and ties keep
// their order. It sorts xs in place. It counts each chunk of a group with two items or more once,
// and no other.
func rarestWithin[T any](xs []T, key func(T) chunkKey, count func(GroupID, uint32) int) {
	if len(xs) < 2 {
		return
	}
	at := map[GroupID][]int{}
	var gs []GroupID
	for k, x := range xs {
		g := key(x).g
		if _, ok := at[g]; !ok {
			gs = append(gs, g)
		}
		at[g] = append(at[g], k)
	}
	counts := map[chunkKey]int{}
	for _, g := range gs {
		pos := at[g]
		if len(pos) < 2 {
			continue
		}
		part := make([]T, len(pos))
		for j, k := range pos {
			part[j] = xs[k]
			c := key(xs[k])
			if _, ok := counts[c]; !ok {
				counts[c] = count(c.g, c.i)
			}
		}
		slices.SortStableFunc(part, func(a, b T) int { return cmp.Compare(counts[key(a)], counts[key(b)]) })
		for j, k := range pos {
			xs[k] = part[j]
		}
	}
}
