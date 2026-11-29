package seacast

// The writer's rules (seacast-lite.md §7.2): which queued entry a peer's writer sends next, whether a push to the
// peer is projected away, and what owed offer rides on a write. Each reads only its arguments. A binding's writer
// runs off the node's goroutine and calls them on its own views of the peer, so none of them may read a table of
// the node's.

// EntryKind is what a queued entry is to Rarest.
//
// # Experimental
//
// Notice: this type is for SEACAST's own bindings and research; no compatibility promise: it
// may change or be removed in any release.
type EntryKind uint8

const (
	// Candidate is an entry Rarest may choose, by its holders.
	Candidate EntryKind = iota
	// Skip is an entry Rarest passes over and does not choose: a binding's entry that is not a chunk, or one that
	// must not overtake another.
	Skip
	// Stop is an entry that nothing behind it may overtake: the spec's control-only entry.
	Stop
)

// Rarest is §7.2's rarest [c9] over a queue of n entries, in order: of the candidates ahead of the first Stop,
// the one with the fewest holders, the earliest on a tie. It is -1 when there is no such candidate, where the
// spec's rarest takes the head. entry(i) is the kind of the i-th entry and, for a candidate, how many peers hold
// its chunk.
//
// # Experimental
//
// Notice: this function is for SEACAST's own bindings and research; no compatibility promise: it
// may change or be removed in any release.
func Rarest(n int, entry func(i int) (holders int, kind EntryKind)) int {
	best, bestHolders := -1, 0
	for i := 0; i < n; i++ {
		holders, kind := entry(i)
		if kind == Stop {
			break
		}
		if kind != Candidate {
			continue
		}
		if best < 0 || holders < bestHolders {
			best, bestHolders = i, holders
		}
	}
	return best
}

// Projected is §7.2's projected [c12]: whether a peer reaches need of a group without another push, counting
// what it has claimed (has) and fanIn copies of each chunk sent to it (sent) that it has not claimed yet. A need
// of 0 or less projects nothing. The sum is compared without being formed, so the answer is the exact sum's for
// every int fanIn: no fanIn overflows it, and a negative one takes copies away.
//
// # Experimental
//
// Notice: this function is for SEACAST's own bindings and research; no compatibility promise: it
// may change or be removed in any release.
func Projected(has, sent Bits, need, fanIn int) bool {
	if need <= 0 {
		return false
	}
	short := need - has.Count() // what the claimed chunks leave to reach need
	if short <= 0 && fanIn >= 0 {
		return true
	}
	unclaimed := sent.AndNot(&has).Count()
	switch {
	case unclaimed == 0 || fanIn == 0:
		return short <= 0
	case fanIn > 0:
		return fanIn > (short-1)/unclaimed // fanIn*unclaimed >= short, short > 0
	default:
		return short <= 0 && fanIn >= -((-short)/unclaimed) // -fanIn*unclaimed <= -short
	}
}

// OwedOffer is one group's part of §7.2's with_owed: the indices owed to a peer less those pushed to it, those it
// has claimed and those the entry the offer rides on carries. The result is a new bitmap.
//
// # Experimental
//
// Notice: this function is for SEACAST's own bindings and research; no compatibility promise: it
// may change or be removed in any release.
func OwedOffer(owed, pushed, has Bits, carried []uint32) Bits {
	out := *owed.AndNot(&pushed)
	out = *out.AndNot(&has)
	for _, i := range carried {
		out.Clear(i)
	}
	return out
}
