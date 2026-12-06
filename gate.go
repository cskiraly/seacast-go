package seacast

import "cmp"

// The gate's opening and the stale waits (seacast-lite.md §4.2's on_block_installed and
// drop_stale_waits, seacast.md §4.2's on_header_validated). They compose the deferred store and the
// ties: the copies kept resume level 1 first, so that a chunk resumed is held when the ties release;
// then the ties release; then, group by group, the asks that came before the gate are tested
// (drop_outside) and what was offered meanwhile and is not held is asked for (the ledger). Level 1,
// the offers, the asks and the retry stay the binding's.

// GateEnv is what the gate's opening reads of the node and asks of it: a release's, and the resume,
// the asks that came before the gate, and the ledger.
type GateEnv[P cmp.Ordered] interface {
	ReleaseEnv[P]
	// Resume is on_validated(p, c, validate_chunk(c)) for w, a copy kept while the gate was closed.
	Resume(w Waiting[P])
	// DropOutside is drop_outside(g) (seacast.md §4.5): the asks that came before the gate, tested
	// now. The payload's gate has none (on_block_installed).
	DropOutside(g GroupID)
	// Ledger is ledger(g): the indices of g offered and not held, in index order (the node's, with
	// Config.RarestAsks: those the fewest peers offered first, ties in index order).
	Ledger(g GroupID) []uint32
}

// openGate is the gate's opening for root: on_block_installed for the payload, whose groups are the
// one its bid commits and whose gate is every group under root (another is a forgery's), and
// on_header_validated for cells, whose groups and gate are the root's cell groups. The copies the
// store kept for the groups gate selects resume level 1, in the order they came; the ties to those
// groups release (Ties.Release); then, for each of groups in turn, the asks that came before the
// gate are tested, and each index of its ledger is retried (retry_offer).
func openGate[P cmp.Ordered](env GateEnv[P], pending *Pending[P], ties *Ties[P], root [32]byte, gate func(GroupID) bool,
	groups []GroupID) {
	for _, w := range pending.Resume(root, gate) {
		env.Resume(w)
	}
	releaseGate(env, ties, root, gate, groups)
}

// releaseGate is the gate's opening once its kept copies resumed (openGate's second half, which a
// host that resumes them through its own pipeline runs after them): the ties to the groups gate
// selects release, and then, for each of groups in turn, the asks that came before the gate are
// tested and each index of its ledger is retried.
func releaseGate[P cmp.Ordered](env GateEnv[P], ties *Ties[P], root [32]byte, gate func(GroupID) bool, groups []GroupID) {
	ties.Release(env, root, gate)
	for _, g := range groups {
		env.DropOutside(g)
		for _, i := range env.Ledger(g) {
			env.RetryOffer(g, i)
		}
	}
}

// dropStaleWaits is drop_stale_waits, at each heartbeat: the copies kept, then the ties, whose group
// expired or whose slot left the live window (Pending.DropStale, then Ties.DropStale). It returns the
// copies dropped.
func dropStaleWaits[P cmp.Ordered](env StaleEnv[P], pending *Pending[P], ties *Ties[P]) []Waiting[P] {
	gone := pending.DropStale(env)
	ties.DropStale(env)
	return gone
}
