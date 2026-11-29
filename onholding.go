package seacast

import "slices"

// A holding arrives (seacast.md §4.3's on_holding, over seacast-lite.md §4.3's on_have), and whom
// the node's own holding goes to (§4.2's fill). The window's room, the source's acknowledgement
// and the claims' deferral are the node's other parts; on_holding reaches them through its env.

// HoldingEnv is what on_holding reads of the node and asks of it.
type HoldingEnv[P comparable] interface {
	// Expired says whether g is past its active lifetime.
	Expired(g GroupID) bool
	// IndexCount is g's count of indices once its descriptor is known, else 0.
	IndexCount(g GroupID) int
	// Admitted says whether g is within p's unknown groups (seacast-lite.md §8.2's
	// MAX_PENDING_GROUPS).
	Admitted(p P, g GroupID) bool
	// Joined says whether the link to p has joined type t.
	Joined(p P, t TypeID) bool
	// HaveTTL is a holding's lifetime, in heartbeats (HAVE_TTL).
	HaveTTL() int
	// Fault hands a fault against p to the node's score.
	Fault(p P, f Fault)
	// NoteClaim is note_claim (§4.6): p claims g whole on a link that has joined g's type.
	NoteClaim(p P, g GroupID)
	// Release is window_release (§4.11): p holds chunk i of g, so room taken by a copy to p goes back.
	Release(p P, g GroupID, i uint32)
	// OriginAcked is origin_acked (§4.7): a copy of chunk i of g exists elsewhere; it acts only for
	// a group the node publishes.
	OriginAcked(g GroupID, i uint32)
}

// Absorb ORs bits into p's holding of g, keeps its two claims once set, and refreshes its lifetime
// to ttl. It returns the indices p newly holds, in order.
func (h PeerHoldings[P]) Absorb(p P, g GroupID, bits Bits, claimAll, complete bool, ttl int) []uint32 {
	e := h.Entry(p, g)
	e.TTL = ttl
	e.ClaimAll = e.ClaimAll || claimAll
	e.Complete = e.Complete || complete
	return e.Bits.Or(bits)
}

// OnHolding is on_holding: m, a holding from p (not an offer). A holding for an expired group is
// ignored; one that fails validHave is ignored and is a fault; one for a group beyond p's unknown
// groups is ignored. Otherwise it is absorbed, a claim of the whole group on a joined link is
// noted, each index p newly holds frees the room of a copy to it and acknowledges the chunk at its
// source, and each index it held already frees the room of a copy written to it since. It returns
// the indices p newly holds, in order. The spec's holders, each index's distinct live holders, are
// the peers' holdings themselves here: forward counts them from h.
func (h PeerHoldings[P]) OnHolding(env HoldingEnv[P], p P, m Have) []uint32 {
	g := m.Group
	if env.Expired(g) {
		return nil
	}
	if !validHave(m, env.IndexCount(g)) {
		env.Fault(p, FaultInvalidHolding)
		return nil
	}
	if !env.Admitted(p, g) {
		return nil
	}
	var before Bits
	if e := h.Of(p, g); e != nil {
		before = slices.Clone(e.Bits)
	}
	claim := m.ClaimAll && env.Joined(p, g.Type()) // on a link that has not joined, a plain holding
	newly := h.Absorb(p, g, m.Bits, claim, m.Complete, env.HaveTTL())
	if claim {
		env.NoteClaim(p, g)
	}
	for _, i := range newly {
		env.Release(p, g, i)
		env.OriginAcked(g, i)
	}
	for _, i := range m.Bits.Indices() {
		if before.Has(i) {
			env.Release(p, g, i)
		}
	}
	return newly
}

// haveTargets is whom fill sends the node's holding to (§4.2): on a claim of a chunk new to it,
// scope (suppression_scope: the links that may push the group's family to it) and the sender;
// otherwise the sender alone, the acknowledgement of its copy. hasFrom is false for a chunk of the
// node's own decode, which has no sender.
func haveTargets[P comparable](scope []P, from P, hasFrom, claim bool) []P {
	var out []P
	if claim {
		out = slices.Clone(scope)
	}
	if hasFrom && !slices.Contains(out, from) {
		out = append(out, from)
	}
	return out
}
