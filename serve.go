package seacast

// An ask arrives, and serving (seacast.md §4.5's on_want, over seacast-lite.md §4.5's on_iwant):
// which of a WANT's indices the node answers, which it lacks, and which are a fault. What the core
// doesn't hold yet stays the binding's: the routed ask (§4.10's hops; an ask is answered here as
// one not routed), the standing ask and a DECLARED asker's interest (want_p), a probe's own state
// (§4.6: the probe kept while decoding, its exemption at the writer), the answer once per chunk id
// in a frame (R4), the asker's receipt, GOSSIP_RETRANSMISSION and SERVE_BUDGET.

// Served is served[p][g] (§4.5, R6): the answers given to each peer for each group, against the
// type's SERVE_LIMIT. It is keyed by group first, so that a group's counts go with it.
type Served[P comparable] map[GroupID]map[P]int

// Of is the answers given to p for g.
func (s Served[P]) Of(g GroupID, p P) int { return s[g][p] }

// Note counts an answer to p for g.
func (s Served[P]) Note(g GroupID, p P) {
	m := s[g]
	if m == nil {
		m = map[P]int{}
		s[g] = m
	}
	m[p]++
}

// Limited says whether p is at limit for g. A limit of 0 or less bounds nothing.
func (s Served[P]) Limited(g GroupID, p P, limit int) bool { return limit > 0 && s[g][p] >= limit }

// Forget drops g's counts.
func (s Served[P]) Forget(g GroupID) { delete(s, g) }

// WantEnv is what on_want reads of the node and asks of it.
type WantEnv[P comparable] interface {
	// Joined says whether the link to p has joined type t.
	Joined(p P, t TypeID) bool
	// Expired says whether g is past its active lifetime.
	Expired(g GroupID) bool
	// IndexBound is index_bound(g): g's count of indices once known, else its type's bound.
	IndexBound(g GroupID) int
	// Outside says whether index i of g is not ours to serve p (§4.5's outside, for an ask not
	// routed).
	Outside(p P, g GroupID, i uint32) bool
	// AdmittedGroup says whether g is within p's unknown groups named in WANTs (§4.5).
	AdmittedGroup(p P, g GroupID) bool
	// ProbeOfClaim says whether p's ask of index i of g, marked as a probe, is its probe of our
	// claim (§4.6, R5): answered whatever p holds.
	ProbeOfClaim(p P, g GroupID, i uint32) bool
	// Held says whether the node holds chunk i of g, received or rebuilt.
	Held(g GroupID, i uint32) bool
	// ServeLimit is g's type's SERVE_LIMIT; 0 or less bounds nothing.
	ServeLimit(g GroupID) int
	// Fault hands a fault against p to the node's score.
	Fault(p P, f Fault)
	// ServeProbe is serve_probe: the answer to p's probe of index i of g is given.
	ServeProbe(p P, g GroupID, i uint32)
}

// OnWant is on_want for w, a WANT from p, in the spec's order. An ask for a type the link hasn't
// joined, for an expired group, or for an index the group cannot have is ignored. So is one outside
// what the node serves p, unless p's own holding names it, and one for a group beyond p's unknown
// groups. An ask for an index p's holding names is a fault and is not answered, unless it is p's
// probe of our claim. An ask past SERVE_LIMIT is refused without penalty. Of the rest, those the
// node holds are answered and counted in served, and those it lacks are returned as missing, for
// the binding's standing asks. Both lists are in index order.
func OnWant[P comparable](env WantEnv[P], peers PeerHoldings[P], served Served[P], p P, w Want) (answer, missing []uint32) {
	g := w.Group
	if !g.Valid() || !env.Joined(p, g.Type()) || env.Expired(g) {
		return nil, nil
	}
	bound := int64(env.IndexBound(g))
	claim := peers.Of(p, g)
	for _, i := range w.Bits.Indices() {
		if int64(i) >= bound {
			continue
		}
		claimed := claim != nil && claim.Bits.Has(i)
		if env.Outside(p, g, i) && !claimed {
			continue
		}
		if !env.AdmittedGroup(p, g) {
			continue
		}
		flagged := w.Probe && env.ProbeOfClaim(p, g, i)
		if claimed && !flagged {
			env.Fault(p, FaultAskedClaimed)
			continue
		}
		if served.Limited(g, p, env.ServeLimit(g)) {
			continue
		}
		if !env.Held(g, i) {
			missing = append(missing, i)
			continue
		}
		served.Note(g, p)
		if flagged {
			env.ServeProbe(p, g, i)
		}
		answer = append(answer, i)
	}
	return answer, missing
}
