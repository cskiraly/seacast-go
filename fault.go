package seacast

// A Fault is one of seacast.md's penalise(p) points: what a peer did that counts against it.
// Scoring is the client's (seacast.md §4.1; seacast-lite.md §8's penalise, "the client's peer
// scoring, if it has one; a client may ignore it"), so the core names the fault and the binding
// hands it to its score: on gossipsub, gossipsub's; on the libp2p stream binding and Waggle, which
// score SEACAST's messages themselves (seacast.md §7's table), the binding's own.
//
// What the spec leaves unpenalised has no Fault: a JOIN for a type the node doesn't run, a GRAFT
// or PRUNE for a type the link hasn't joined or past MAX_RELATIONS (§4.1); an ask outside what the
// node offered, for an index the group cannot have, past SERVE_LIMIT, or for an expired group
// (§4.5); a holding or an offer for an expired group or beyond MAX_PENDING_GROUPS (§4.3); and a
// probe not written in time (§4.6).
type Fault uint8

const (
	// FaultChunkRejected is §4.2's on_validated: a chunk that fails level 1.
	FaultChunkRejected Fault = iota + 1
	// FaultInvalidHolding is §4.3's on_holding: a holding that fails validHave.
	FaultInvalidHolding
	// FaultInvalidOffer is §4.3's on_offer: an offer whose bitmap fails validHave.
	FaultInvalidOffer
	// FaultAskedClaimed is §4.5's on_want: an ask, not a probe, for a chunk the asker's own
	// holding has.
	FaultAskedClaimed
	// FaultProbeFailed is §4.6's verdict: a claimant that didn't answer a probe written to it.
	FaultProbeFailed
)

// validHave is valid_have (seacast.md §4.3, seacast-lite.md §8.2): a group id of its length, a
// bitmap of at most MaxHaveBytes once trimmed, and no index at or beyond n, the group's index
// count, once it is known. n is 0 while it isn't.
func validHave(h Have, n int) bool {
	b := h.Bits.Trim()
	if !h.Group.Valid() || len(b) > MaxHaveBytes {
		return false
	}
	return bitsWithin(b, n)
}

// bitsWithin says whether b names no index at or beyond n. An n of 0 or less, a count not known
// yet, bounds nothing.
func bitsWithin(b Bits, n int) bool {
	b = b.Trim()
	if n <= 0 || len(b) <= n/8 {
		return true // every index set is below n's byte
	}
	return len(b) == n/8+1 && b[n/8]>>(n%8) == 0
}
