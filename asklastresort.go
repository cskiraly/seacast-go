package seacast

import "time"

// The last resort (seacast-lite.md §6.1's last_resort and ask_parked, as seacast.md §4.3 carries
// them for every object type). When every untied announcer of a chunk is parked, the node asks
// them once more each, one at a time, after a wait of PROMISE × 2ⁿ, where n is the number of
// parked announcers it has already asked this way for the chunk. An announcer unparked meanwhile
// is asked first. The count and the one timer are kept per chunk, by group and index. The core
// keeps them and decides whom to ask, and ages the count (Sweep, 30 s as tried's) when the binding
// says. The announcers' list and order, the park, the ties, the promises, the sends and the timers
// stay the binding's; a tie's release, which also clears the count, goes with the ties.

// LastResortEnv is what last_resort and ask_parked read of the node and ask of it. An env that also
// has the method Authenticable(g GroupID) bool, as the node's has, says whether g's gate is open
// (seacast.md §4.2), and ask_parked asks nothing of a group whose gate is closed.
type LastResortEnv[P comparable] interface {
	// Held says whether the node holds chunk i of g.
	Held(g GroupID, i uint32) bool
	// StopPull says whether g's pull has stopped (stop_pull, seacast-lite.md §6.2), or not started
	// yet (the node's, while g's start delay runs: Config.StartDelay).
	StopPull(g GroupID) bool
	// Expired says whether g is past its active lifetime.
	Expired(g GroupID) bool
	// Announcers is announcers(a), as for retryOffer.
	Announcers(g GroupID, i uint32) []P
	// Parked says whether p is parked for g.
	Parked(p P, g GroupID) bool
	// Tied says whether p's copy of chunk i of g waits for its root (tied_to_root).
	Tied(p P, g GroupID, i uint32) bool
	// Outstanding says whether an ask of chunk i of g to p is promised or still queued.
	Outstanding(p P, g GroupID, i uint32) bool
	// AskParkedAfter arms ask_parked for chunk i of g, d from now.
	AskParkedAfter(g GroupID, i uint32, d time.Duration)
	// Enqueue is enqueue(p, IWANT([a]), urgent=False), and says whether the queue took the ask. As
	// for every ask MayAsk allows, the binding arms the retry for it.
	Enqueue(p P, g GroupID, i uint32) bool
}

// LastResorts is seacast-lite.md §6.1's asked_parked and last_resort_armed: per chunk, the parked
// announcers the last resort asked, and when, and whether its timer is armed, by a token that tells
// one arm from the next. The zero value is ready to use.
type LastResorts[P comparable] struct {
	asked map[chunkKey]map[P]time.Time
	armed map[chunkKey]uint64
	arms  uint64 // the last token given
}

// lastResortDue is last_resort's test: every untied announcer is parked, and one of them has not
// been asked this way yet.
func lastResortDue[P comparable](untied []P, parked, asked func(P) bool) bool {
	for _, q := range untied {
		if !parked(q) {
			return false
		}
	}
	for _, q := range untied {
		if !asked(q) {
			return true
		}
	}
	return false
}

// parkedCandidates is ask_parked's candidates: the untied announcers unparked meanwhile, or else
// the parked ones not asked this way yet.
func parkedCandidates[P comparable](untied []P, parked, asked func(P) bool) []P {
	var cands []P
	for _, q := range untied {
		if !parked(q) {
			cands = append(cands, q)
		}
	}
	if len(cands) == 0 {
		for _, q := range untied {
			if !asked(q) {
				cands = append(cands, q)
			}
		}
	}
	return cands
}

// Arm is last_resort(a) for chunk i of g: unless its timer is armed already, or lastResortDue
// says no, it arms ask_parked PROMISE × 2ⁿ from now (promise is PROMISE, n the count of parked
// announcers asked this way for the chunk), and says whether it did.
func (l *LastResorts[P]) Arm(env LastResortEnv[P], g GroupID, i uint32, promise time.Duration) bool {
	k := chunkKey{g, i}
	if _, on := l.armed[k]; on {
		return false
	}
	done := l.asked[k]
	if !lastResortDue(untied(env, g, i), func(q P) bool { return env.Parked(q, g) }, func(q P) bool { _, in := done[q]; return in }) {
		return false
	}
	l.arm(k)
	env.AskParkedAfter(g, i, promise<<len(done))
	return true
}

// AskParked is ask_parked(a) for chunk i of g, its timer having fired. It does nothing for a chunk
// held, a group whose pull stopped or that expired, a group whose gate env says is closed, or a
// chunk with an ask in flight, less than window (IWANT_WINDOW) ago. At a closed gate the timer is
// spent: the gate's opening asks the chunk through the retry, which arms the last resort again if
// every announcer is still parked. seacast-rs 4d3a340d47's ask_parked doesn't look at the gate, but
// a gate can close after a last resort was armed, as EIP-8529's does when a header comes after the
// offers. Otherwise it takes parkedCandidates, passes over those with an ask
// outstanding (waiting again, window + slack, when none is left, its timer armed meanwhile), asks
// the one pickAnnouncer names if MayAsk allows, and counts it if it is parked and the queue took the ask.
// It returns the announcer it asked, whether the queue took the ask or not.
func (l *LastResorts[P]) AskParked(env LastResortEnv[P], asks *Asks[P], g GroupID, i uint32, now time.Time, window, slack time.Duration) (pick P, ok bool) {
	var none P
	k := chunkKey{g, i}
	delete(l.armed, k)
	if env.Held(g, i) || env.StopPull(g) || env.Expired(g) {
		return none, false
	}
	if e, ok := env.(authenticableEnv); ok && !e.Authenticable(g) {
		return none, false
	}
	if at, in := asks.at[k]; in && now.Sub(at) < window {
		return none, false
	}
	cands := parkedCandidates(untied(env, g, i), func(q P) bool { return env.Parked(q, g) }, func(q P) bool { _, in := l.asked[k][q]; return in })
	if len(cands) == 0 {
		return none, false
	}
	var free []P
	for _, q := range cands {
		if !env.Outstanding(q, g, i) {
			free = append(free, q)
		}
	}
	if len(free) == 0 {
		l.arm(k)
		env.AskParkedAfter(g, i, window+slack)
		return none, false
	}
	pick, _ = pickAnnouncer(free, func(q P) (time.Time, bool) { return asks.Tried(g, i, q) })
	if !asks.MayAsk(g, i, pick, now, window) {
		return none, false
	}
	if env.Enqueue(pick, g, i) && env.Parked(pick, g) {
		if l.asked == nil {
			l.asked = map[chunkKey]map[P]time.Time{}
		}
		if l.asked[k] == nil {
			l.asked[k] = map[P]time.Time{}
		}
		l.asked[k][pick] = now
	}
	return pick, true
}

// Asked says whether the last resort asked p for chunk i of g while p was parked, and that is still
// counted.
func (l *LastResorts[P]) Asked(g GroupID, i uint32, p P) bool {
	_, in := l.asked[chunkKey{g, i}][p]
	return in
}

// Forget drops the count of chunk i of g, which arrived (close_promises): the last resort's count is
// per chunk.
func (l *LastResorts[P]) Forget(g GroupID, i uint32) { delete(l.asked, chunkKey{g, i}) }

// ForgetPeer clears p from every chunk's count: its connection closed (seacast-lite.md §8.1,
// asked_parked as tried).
func (l *LastResorts[P]) ForgetPeer(p P) {
	for k, asked := range l.asked {
		delete(asked, p)
		if len(asked) == 0 {
			delete(l.asked, k)
		}
	}
}

// ForgetGroup drops the counts of g's chunks and their armed marks: g expired (seacast-lite.md §8.1),
// or a binding forgot it. A timer armed for one of them still fires; in the spec it finds the group
// expired. A binding that can take a forgotten group up again checks the timer's token (Armed), so
// the old timer neither stands for a new arm nor runs as one.
func (l *LastResorts[P]) ForgetGroup(g GroupID) {
	for k := range l.asked {
		if k.g == g {
			delete(l.asked, k)
		}
	}
	for k := range l.armed {
		if k.g == g {
			delete(l.armed, k)
		}
	}
}

// Armed is the token of the arm of chunk i of g whose timer is pending, zero when none is. A binding
// reads it when it arms the timer (AskParkedAfter) and again when the timer fires: a different token
// means the arm was forgotten since (ForgetGroup).
func (l *LastResorts[P]) Armed(g GroupID, i uint32) uint64 { return l.armed[chunkKey{g, i}] }

// Sweep ages the counts at now: an announcer asked this way leaves its chunk's count ttl after the ask
// (seacast-lite.md §8.1: asked_parked lives 30 s, as tried).
func (l *LastResorts[P]) Sweep(now time.Time, ttl time.Duration) {
	for k, asked := range l.asked {
		for q, at := range asked {
			if now.Sub(at) >= ttl {
				delete(asked, q)
			}
		}
		if len(asked) == 0 {
			delete(l.asked, k)
		}
	}
}

// Discard clears p from the count of chunk i of g (asked_parked[(g, i)].discard(p)): its tie to the
// group's root was released (§4.2).
func (l *LastResorts[P]) Discard(g GroupID, i uint32, p P) {
	k := chunkKey{g, i}
	delete(l.asked[k], p)
	if len(l.asked[k]) == 0 {
		delete(l.asked, k)
	}
}

func (l *LastResorts[P]) arm(k chunkKey) {
	if l.armed == nil {
		l.armed = map[chunkKey]uint64{}
	}
	l.arms++
	l.armed[k] = l.arms
}

// untied is announcers(a) less those tied (last_resort's and ask_parked's untied).
func untied[P comparable](env LastResortEnv[P], g GroupID, i uint32) []P {
	var u []P
	for _, q := range env.Announcers(g, i) {
		if !env.Tied(q, g, i) {
			u = append(u, q)
		}
	}
	return u
}
