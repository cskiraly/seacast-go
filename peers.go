package seacast

import "time"

// PeerHolding is a peer's holding of one group (§3's peer_has): the indices it said it holds, the
// heartbeats left before the entry goes, and a holding's flags (§1.5): the peer claims every index
// of the group, and its interest in the group is satisfied. A later holding never clears a flag.
type PeerHolding struct {
	Bits               Bits
	TTL                int
	ClaimAll, Complete bool
}

// PeerHoldings is the peers' holdings, by the binding's peer id and the group.
//
// # Experimental
//
// Notice: this type is for SEACAST's own bindings and research; no compatibility promise: it
// may change or be removed in any release.
type PeerHoldings[P comparable] map[P]map[GroupID]*PeerHolding

// Of is p's holding of g; nil when p has said nothing of g.
func (h PeerHoldings[P]) Of(p P, g GroupID) *PeerHolding { return h[p][g] }

// Entry is p's holding of g, made empty on first use.
func (h PeerHoldings[P]) Entry(p P, g GroupID) *PeerHolding {
	e, _ := entry(h, p, g)
	return e
}

// Claimants is the peers whose holding of g claims every index (§4.6's claims), in no set order.
func (h PeerHoldings[P]) Claimants(g GroupID) []P {
	var out []P
	for p, gs := range h {
		if e := gs[g]; e != nil && e.ClaimAll {
			out = append(out, p)
		}
	}
	return out
}

// Forget drops what p told the node, when its connection closes.
func (h PeerHoldings[P]) Forget(p P) { delete(h, p) }

// Age counts a heartbeat: each entry loses one, and an entry at zero goes; then gone is told of it,
// with the indices it held, which leave the peer's holders (seacast-lite.md's holders are live).
func (h PeerHoldings[P]) Age(gone func(p P, g GroupID, held Bits)) {
	age(h, func(e *PeerHolding) *int { return &e.TTL }, func(p P, g GroupID, e *PeerHolding) {
		if gone != nil {
			gone(p, g, e.Bits)
		}
	})
}

// Push is what the node pushed one peer of one group (§3's pushed): the indices, the heartbeats
// left before the entry goes, and when the node first pushed the peer a chunk of the group.
// Demoted is the push choice's guard on the pair, which stays the binding's until the push choice
// moves into the core.
type Push struct {
	Bits    Bits
	TTL     int
	First   time.Time
	Demoted bool
}

// Pushes is what the node pushed, by the binding's peer id and the group.
//
// # Experimental
//
// Notice: this type is for SEACAST's own bindings and research; no compatibility promise: it
// may change or be removed in any release.
type Pushes[P comparable] map[P]map[GroupID]*Push

// Of is what the node pushed p of g; nil when it pushed nothing.
func (h Pushes[P]) Of(p P, g GroupID) *Push { return h[p][g] }

// Entry is what the node pushed p of g, made empty on first use; made says it was.
func (h Pushes[P]) Entry(p P, g GroupID) (e *Push, made bool) { return entry(h, p, g) }

// Forget drops what the node pushed p, when its connection closes.
func (h Pushes[P]) Forget(p P) { delete(h, p) }

// Age counts a heartbeat, as PeerHoldings.Age does.
func (h Pushes[P]) Age() { age(h, func(e *Push) *int { return &e.TTL }, nil) }

func entry[P comparable, E any](h map[P]map[GroupID]*E, p P, g GroupID) (*E, bool) {
	gs := h[p]
	if gs == nil {
		gs = make(map[GroupID]*E)
		h[p] = gs
	}
	if e := gs[g]; e != nil {
		return e, false
	}
	e := new(E)
	gs[g] = e
	return e, true
}

func age[P comparable, E any](h map[P]map[GroupID]*E, ttl func(*E) *int, gone func(P, GroupID, *E)) {
	for p, gs := range h {
		for g, e := range gs {
			t := ttl(e)
			if *t--; *t <= 0 {
				delete(gs, g)
				if gone != nil {
					gone(p, g, e)
				}
			}
		}
		if len(gs) == 0 {
			delete(h, p)
		}
	}
}
