package seacast

// The IHAVE limits and what they hold back (seacast-lite.md §4.4's over_ihave_limits, ihave_frames,
// ihave_asked and held_back, §8.2's limits, and §6.4's on_heartbeat, whose first lines start them
// again; seacast.md §4.3 and §4.8 carry them for every object type). Per peer and heartbeat, the
// node counts the IHAVE-bearing frames it received and the ids it asked in reply to them. Over
// either limit, an offer is still recorded, and its ask is held back to the next heartbeat, which
// retries it. The core keeps the counts and the chunks held back. The heartbeat's timer, the retry
// itself, and the limits' values stay the binding's.

// OverIHaveLimits is over_ihave_limits: more than maxMessages IHAVE-bearing frames from the peer
// this heartbeat, or maxLength ids asked of it in reply to its IHAVEs.
func OverIHaveLimits(frames, asked, maxMessages, maxLength int) bool {
	return frames > maxMessages || asked >= maxLength
}

// IHaveLimits is ihave_frames and ihave_asked: per peer, this heartbeat's IHAVE-bearing frames and
// asks in reply to them. The zero value is ready to use.
type IHaveLimits[P comparable] struct {
	frames, asked map[P]int
}

// Frame counts an IHAVE-bearing frame from p.
func (l *IHaveLimits[P]) Frame(p P) {
	if l.frames == nil {
		l.frames = map[P]int{}
	}
	l.frames[p]++
}

// Ask counts an ask of p in reply to its IHAVEs (OfferEnv.Asked).
func (l *IHaveLimits[P]) Ask(p P) {
	if l.asked == nil {
		l.asked = map[P]int{}
	}
	l.asked[p]++
}

// Over is over_ihave_limits(p) at the limits given (OfferEnv.OverLimits).
func (l *IHaveLimits[P]) Over(p P, maxMessages, maxLength int) bool {
	return OverIHaveLimits(l.frames[p], l.asked[p], maxMessages, maxLength)
}

// Counts reads p's counts: its IHAVE-bearing frames and the asks in reply to them, this heartbeat.
func (l *IHaveLimits[P]) Counts(p P) (frames, asked int) { return l.frames[p], l.asked[p] }

// Forget drops p's counts: its connection closed (seacast-lite.md §8.1).
func (l *IHaveLimits[P]) Forget(p P) {
	delete(l.frames, p)
	delete(l.asked, p)
}

// HeldBack is held_back: the chunks whose ask a limit held back, once each, in the order first held.
// The zero value is ready to use.
type HeldBack struct {
	order []chunkKey
	in    map[chunkKey]bool
}

// Hold keeps chunk i of g for the next heartbeat (OfferEnv.HoldBack).
func (h *HeldBack) Hold(g GroupID, i uint32) {
	k := chunkKey{g, i}
	if h.in[k] {
		return
	}
	if h.in == nil {
		h.in = map[chunkKey]bool{}
	}
	h.in[k] = true
	h.order = append(h.order, k)
}

// Holds says whether chunk i of g is held back.
func (h *HeldBack) Holds(g GroupID, i uint32) bool { return h.in[chunkKey{g, i}] }

// Indices is the chunks of g held back, in the order held.
func (h *HeldBack) Indices(g GroupID) []uint32 {
	var out []uint32
	for _, k := range h.order {
		if k.g == g {
			out = append(out, k.i)
		}
	}
	return out
}

// ForgetGroup drops g's chunks held back: the binding forgot g before the heartbeat, which would
// have found it gone (the retry checks expiry, seacast-lite.md §8.1's held_back).
func (h *HeldBack) ForgetGroup(g GroupID) {
	kept := h.order[:0]
	for _, k := range h.order {
		if k.g == g {
			delete(h.in, k)
			continue
		}
		kept = append(kept, k)
	}
	h.order = kept
}

// HeartbeatLimits is on_heartbeat's first lines: the limits start again, the retry (retry_offer)
// runs for each chunk held back, in the order held, and the chunks held back clear. The retry's
// asks are not asks in reply to IHAVEs: the limits don't count them.
func HeartbeatLimits[P comparable](l *IHaveLimits[P], h *HeldBack, retry func(g GroupID, i uint32)) {
	l.frames, l.asked = nil, nil
	for _, k := range h.order {
		retry(k.g, k.i)
	}
	h.order, h.in = nil, nil
}
