package seacast

import "time"

// The retry (seacast-lite.md §6.1's retry_offer, untried and least_recently_tried, as seacast.md
// §4.3 carries them for every object type). One window after each ask of a chunk, the node looks
// again: if the chunk is still missing and no ask of it is in flight, it asks the chunk's first
// announcer it has not asked yet, or else the one it asked longest ago, passing over those parked,
// tied or with an ask of it outstanding. Nothing is asked of a group whose gate is closed
// (seacast.md §4.2): the gate's opening asks what was offered. The gate is read when the ask is
// chosen, not when it is written (ObjectType.Authenticable). The core decides whom to ask. The
// announcers' list and order, the park, the ties, the promises, the last resort, the sends and the
// timers stay the binding's.

// authenticableEnv is an env that says whether g's gate is open: authenticable(g) (seacast.md
// §4.2). Nothing of g is asked for while it is closed. What was offered of g waits in the ledger,
// and the gate's opening asks it. retryOffer's env is an authenticableEnv; ask_parked's is one
// where its LastResortEnv has the method, as the node's has.
type authenticableEnv interface {
	Authenticable(g GroupID) bool
}

// retryEnv is what retry_offer reads of the node and asks of it.
type retryEnv[P comparable] interface {
	// Authenticable says whether g's gate is open (authenticableEnv).
	authenticableEnv
	// Held says whether the node holds chunk i of g.
	Held(g GroupID, i uint32) bool
	// StopPull says whether g's pull has stopped (stop_pull, seacast-lite.md §6.2), or not started
	// yet (the node's, while g's start delay runs: Config.StartDelay).
	StopPull(g GroupID) bool
	// Expired says whether g is past its active lifetime.
	Expired(g GroupID) bool
	// Announcers is announcers(a): the chunk's ordered list, in announcement order, then every
	// other connected peer on the topic that offered it, in the node's own order (ownOrder).
	Announcers(g GroupID, i uint32) []P
	// Parked says whether p is parked for g.
	Parked(p P, g GroupID) bool
	// Tied says whether p's copy of chunk i of g waits for its root (tied_to_root).
	Tied(p P, g GroupID, i uint32) bool
	// Outstanding says whether an ask of chunk i of g to p is promised or still queued.
	Outstanding(p P, g GroupID, i uint32) bool
	// LastResort is last_resort(a): every announcer is parked or tied.
	LastResort(g GroupID, i uint32)
	// RetryLater arms retry_offer again, IWANT_WINDOW + RETRY_SLACK from now: every announcer
	// left has an ask outstanding.
	RetryLater(g GroupID, i uint32)
	// Ask is enqueue(p, IWANT([a]), urgent=False). As for every ask MayAsk allows, the binding
	// arms the retry for it.
	Ask(p P, g GroupID, i uint32)
}

// retryOffer is retry_offer: chunk i of g, one window after an ask of it. It does nothing for a
// chunk held, a group whose pull stopped or that expired, a group whose gate is closed (the gate's
// opening asks the chunk, from the ledger), or a chunk with an ask in flight, less than window
// (IWANT_WINDOW) ago. Otherwise it passes over the announcers parked or tied (the last resort when
// none is left) and those with an ask outstanding (a look again later when none is left), asks the
// one pickAnnouncer names if MayAsk allows, and returns it.
func retryOffer[P comparable](env retryEnv[P], asks *Asks[P], g GroupID, i uint32, now time.Time, window time.Duration) (pick P, ok bool) {
	var none P
	if env.Held(g, i) || env.StopPull(g) || env.Expired(g) {
		return none, false
	}
	if !env.Authenticable(g) { // as seacast-rs 4d3a340d47's retry_offer
		return none, false
	}
	at, asked := asks.at[chunkKey{g, i}]
	if asked && now.Sub(at) < window {
		return none, false
	}
	if c, ok := env.(firstAskCapper); ok && !asked && !c.mayFirstAsk(g, i) {
		return none, false
	}
	var cands []P
	for _, q := range env.Announcers(g, i) {
		if !env.Parked(q, g) && !env.Tied(q, g, i) {
			cands = append(cands, q)
		}
	}
	if len(cands) == 0 {
		env.LastResort(g, i)
		return none, false
	}
	var free []P
	for _, q := range cands {
		if !env.Outstanding(q, g, i) {
			free = append(free, q)
		}
	}
	if len(free) == 0 {
		env.RetryLater(g, i)
		return none, false
	}
	pick, _ = pickAnnouncer(free, func(q P) (time.Time, bool) { return asks.Tried(g, i, q) })
	if !asks.MayAsk(g, i, pick, now, window) {
		return none, false
	}
	env.Ask(pick, g, i)
	return pick, true
}

// firstAskCapper is a retryEnv whose node caps a first ask (Config.AskCap): the ask of an index no
// ask of which is recorded. retryOffer asks it after its checks and before it looks for an
// announcer, so that a first ask the cap holds goes neither to the last resort nor to a later look
// (RetryLater) while the cap is full. seacast-rs's retry_offer reaches its cap (may_ask) after its
// pick instead, and its later look and its parked ask (ask_parked) reach it again. An index asked
// before is a retry, which the cap doesn't hold. mayFirstAsk says whether the first ask of chunk i
// of g may go now, and holds it back for the refill if not.
type firstAskCapper interface {
	mayFirstAsk(g GroupID, i uint32) bool
}

// pickAnnouncer is untried, else least_recently_tried (RetryUntried, the only RetryPeer): the first
// of cands that tried says was not asked yet, else the one asked longest ago, the first of those
// asked at the same instant. ok is false for no cands.
func pickAnnouncer[P comparable](cands []P, tried func(P) (time.Time, bool)) (pick P, ok bool) {
	var oldest time.Time
	for _, q := range cands {
		t, was := tried(q)
		if !was {
			return q, true
		}
		if !ok || t.Before(oldest) {
			pick, ok, oldest = q, true, t
		}
	}
	return pick, ok
}
