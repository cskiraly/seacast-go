package seacast

import (
	"bytes"
	"cmp"
	"maps"
	"slices"
)

// The ties (seacast.md §4.2, over seacast-lite.md §4.2, §6.1 and §8.2). A copy of a chunk that
// cannot be checked yet, because its type's gate is closed, ties its sender to the root it names,
// for its group and index, whether the deferred store keeps the copy or refuses it; so does another
// copy of one that waits. A tied sender is not asked for the index while it waits (tied_to_root).
// The gate's opening releases the ties: each sender's park for the group lifts, the last resort's
// count for its indices clears, and each index is its offer again. A tie whose root never opens goes
// when its slot leaves the live window or its group expires (drop_stale_waits), and with it the
// sender's offers of those indices (drop_tie). The core keeps the ties and decides what a release
// or a drop does. The gate, the deferred store and its reservations, the offers, the park, the last
// resort's count, the retry and the sends stay the binding's.

// MaxPlainChunks is MAX_PLAIN_CHUNKS (seacast-lite.md §1): every group fits one HAVE bitmap.
const MaxPlainChunks = MaxHaveBytes * 8

// tieKey is a root and a peer: tie_slot's key.
type tieKey[P comparable] struct {
	root [32]byte
	p    P
}

// Ties is tied, by root, peer and group, the indices each peer's copies named; and tie_slot, the
// slot each peer's first copy under a root named, which says when its ties to the root leave the
// live window. The zero value is empty.
type Ties[P cmp.Ordered] struct {
	tied map[[32]byte]map[P]map[GroupID]*Bits
	slot map[tieKey[P]]uint64
}

// TieEnv is what tie reads of the node.
type TieEnv[P cmp.Ordered] interface {
	// Root is the block root c names (f.beacon_block_root), and Slot the slot it names (f.slot).
	Root(c Chunk) [32]byte
	Slot(c Chunk) uint64
	// Expired says whether g is past its active lifetime; Live whether slot is in the node's live
	// window (seacast-lite.md §8.1).
	Expired(g GroupID) bool
	Live(slot uint64) bool
	// Admitted says whether g is within p's unknown groups (seacast-lite.md §8.2's
	// MAX_PENDING_GROUPS).
	Admitted(p P, g GroupID) bool
	// IndexCount is g's count, once the group is open (N(desc[g])); known says whether it is.
	IndexCount(g GroupID) (n uint32, known bool)
	// ClosePromiseOf is close_promises(g, i, of=p): p answered, so its promise for the index closes.
	ClosePromiseOf(g GroupID, i uint32, p P)
}

// DropEnv is what drop_tie asks of the node.
type DropEnv[P cmp.Ordered] interface {
	// DropOffer is drop_offer(g, i, p): p's offer of the index goes, with its asks of it (§6.1).
	DropOffer(p P, g GroupID, i uint32)
	// Authenticable says whether g's gate is open: what is asked of it can be checked.
	Authenticable(g GroupID) bool
	// RetryOffer is retry_offer for chunk i of g: the recovery goes on without the peer dropped.
	RetryOffer(g GroupID, i uint32)
}

// ReleaseEnv is what a release reads of the node and asks of it.
type ReleaseEnv[P cmp.Ordered] interface {
	DropEnv[P]
	Expired(g GroupID) bool
	// Commits says whether the root's gate commits g: the payload's bid commits one group
	// (bid_group(root)), and a tie to any other is a forgery's, dropped (drop_tie).
	Commits(g GroupID) bool
	// LiftPark lifts p's park for g (park[p].pop(g)).
	LiftPark(p P, g GroupID)
	// ClearAskedParked clears the last resort's count of p for chunk i of g
	// (asked_parked[(g, i)].discard(p)).
	ClearAskedParked(g GroupID, i uint32, p P)
	IndexCount(g GroupID) (n uint32, known bool)
	// Joined says whether p's link joined g's type: an offer only on such a link (§2).
	Joined(p P, g GroupID) bool
	// Holds says whether the node holds chunk i of g (mine[g].has(i)).
	Holds(g GroupID, i uint32) bool
	// AddOffer is add_offer: p offers chunk i of g again.
	AddOffer(p P, g GroupID, i uint32)
}

// StaleEnv is what drop_stale_waits reads of the node and asks of it.
type StaleEnv[P cmp.Ordered] interface {
	DropEnv[P]
	Expired(g GroupID) bool
	Live(slot uint64) bool
}

// TieRoom is tie_room, §8.2's limits on ties, per connection: an index below MaxPlainChunks and
// below g's count once known; then a root and group p is tied for already, or room for another
// within maxGroups (MAX_PENDING_GROUPS; 0: no limit).
func (t *Ties[P]) TieRoom(p P, root [32]byte, g GroupID, i, n uint32, known bool, maxGroups int) bool {
	if i >= MaxPlainChunks || known && i >= n {
		return false
	}
	if _, ok := t.tied[root][p][g]; ok {
		return true
	}
	if maxGroups <= 0 {
		return true
	}
	sum := 0
	for _, byPeer := range t.tied {
		sum += len(byPeer[p])
	}
	return sum < maxGroups
}

// Tie is tie(p, f): within c's group's lifetime and its slot's live window, admitted and with room,
// p is tied to c's root for c's group and index, the slot its first copy under the root named is
// kept, and its promise for the index closes. It says whether p was tied.
func (t *Ties[P]) Tie(env TieEnv[P], p P, c Chunk, maxGroups int) bool {
	g, i, s := c.Group, c.Index, env.Slot(c)
	if env.Expired(g) || !env.Live(s) {
		return false
	}
	root := env.Root(c)
	n, known := env.IndexCount(g)
	if !env.Admitted(p, g) || !t.TieRoom(p, root, g, i, n, known, maxGroups) {
		return false
	}
	if t.tied == nil {
		t.tied, t.slot = map[[32]byte]map[P]map[GroupID]*Bits{}, map[tieKey[P]]uint64{}
	}
	byPeer := t.tied[root]
	if byPeer == nil {
		byPeer = map[P]map[GroupID]*Bits{}
		t.tied[root] = byPeer
	}
	groups := byPeer[p]
	if groups == nil {
		groups = map[GroupID]*Bits{}
		byPeer[p] = groups
	}
	b := groups[g]
	if b == nil {
		b = &Bits{}
		groups[g] = b
	}
	b.Set(i)
	if k := (tieKey[P]{root, p}); !t.hasSlot(k) {
		t.slot[k] = s
	}
	env.ClosePromiseOf(g, i, p)
	return true
}

func (t *Ties[P]) hasSlot(k tieKey[P]) bool {
	_, ok := t.slot[k]
	return ok
}

// Tied is tied_to_root: whether p's copy of chunk i of g waits for its root, under any root.
func (t *Ties[P]) Tied(p P, g GroupID, i uint32) bool {
	for _, byPeer := range t.tied {
		if b := byPeer[p][g]; b != nil && b.Has(i) {
			return true
		}
	}
	return false
}

// Release is the gate's opening for root (on_block_installed's ties for the payload,
// on_header_validated's for cells): each peer's ties to the groups gate selects go. A group expired
// releases nothing; one the root doesn't commit is a forgery's, dropped (drop_tie). Otherwise p's
// park for the group lifts and, for each index, its last-resort count clears and, if the group's
// count has it, the index is p's offer again where p's link joined the type and the node doesn't
// hold it. A peer with nothing left tied under the root loses its slot. Peers go in order, and each
// peer's groups too. The retry of what is offered (the ledger) is the caller's.
func (t *Ties[P]) Release(env ReleaseEnv[P], root [32]byte, gate func(GroupID) bool) {
	byPeer := t.tied[root]
	for _, p := range slices.Sorted(maps.Keys(byPeer)) {
		held := byPeer[p]
		for _, g := range slices.Sorted(maps.Keys(held)) {
			if !gate(g) {
				continue
			}
			bits := held[g]
			delete(held, g)
			if env.Expired(g) {
				continue
			}
			if !env.Commits(g) {
				dropTie(env, p, g, bits)
				continue
			}
			env.LiftPark(p, g)
			n, known := env.IndexCount(g)
			offers := env.Joined(p, g)
			for _, i := range bits.Indices() {
				env.ClearAskedParked(g, i, p)
				if known && i >= n {
					continue
				}
				if offers && !env.Holds(g, i) {
					env.AddOffer(p, g, i)
				}
			}
		}
		if len(held) == 0 {
			delete(byPeer, p)
			delete(t.slot, tieKey[P]{root, p})
		}
	}
	if byPeer != nil && len(byPeer) == 0 {
		delete(t.tied, root)
	}
}

// dropTie is drop_tie(p, g, bits): a tie its root does not release goes with p's offers of its
// indices, and, where g can be checked, the recovery of each goes on without p.
func dropTie[P cmp.Ordered](env DropEnv[P], p P, g GroupID, bits *Bits) {
	for _, i := range bits.Indices() {
		env.DropOffer(p, g, i)
		if env.Authenticable(g) {
			env.RetryOffer(g, i)
		}
	}
}

// DropStale is drop_stale_waits' ties, at each heartbeat: a peer's ties to a root, by the slot its
// first copy under the root named, go through drop_tie for each group expired or when that slot has
// left the live window. A peer with nothing left under the root loses its slot. The roots go in
// order, and the peers and groups under each.
func (t *Ties[P]) DropStale(env StaleEnv[P]) {
	keys := make([]tieKey[P], 0, len(t.slot))
	for k := range t.slot {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b tieKey[P]) int {
		if c := bytes.Compare(a.root[:], b.root[:]); c != 0 {
			return c
		}
		return cmp.Compare(a.p, b.p)
	})
	for _, k := range keys {
		s := t.slot[k]
		groups := t.tied[k.root][k.p]
		for _, g := range slices.Sorted(maps.Keys(groups)) {
			if env.Expired(g) || !env.Live(s) {
				bits := groups[g]
				delete(groups, g)
				dropTie(env, k.p, g, bits)
			}
		}
		if len(groups) == 0 {
			delete(t.slot, k)
			if byPeer := t.tied[k.root]; byPeer != nil {
				delete(byPeer, k.p)
				if len(byPeer) == 0 {
					delete(t.tied, k.root)
				}
			}
		}
	}
}

// DropBeyond is drop_beyond's ties: g's count n is known now, and an index of g it has not leaves
// every tie, a group left with none leaving its peer's ties.
func (t *Ties[P]) DropBeyond(g GroupID, n uint32) {
	for _, byPeer := range t.tied {
		for _, groups := range byPeer {
			b := groups[g]
			if b == nil {
				continue
			}
			for _, i := range b.Indices() {
				if i >= n {
					b.Clear(i)
				}
			}
			if b.Count() == 0 {
				delete(groups, g)
			}
		}
	}
}

// ForgetRoot drops every tie and slot under root: root's group expired or left the window, so
// drop_stale_waits would drop them at the next heartbeat through drop_tie, whose offers the group's
// expiry took already. A binding whose expiry looks the root up again drops them at once instead.
func (t *Ties[P]) ForgetRoot(root [32]byte) {
	for p := range t.tied[root] {
		delete(t.slot, tieKey[P]{root, p})
	}
	delete(t.tied, root)
}

// Groups is the groups tied under root that in selects, in order: those a release of root's gate
// may make offers of.
func (t *Ties[P]) Groups(root [32]byte, in func(GroupID) bool) []GroupID {
	var gs []GroupID
	for _, held := range t.tied[root] {
		for g := range held {
			if in(g) && !slices.Contains(gs, g) {
				gs = append(gs, g)
			}
		}
	}
	slices.Sort(gs)
	return gs
}

// Pairs is the number of (root, peer) pairs with a tie.
func (t *Ties[P]) Pairs() int {
	n := 0
	for _, byPeer := range t.tied {
		for _, groups := range byPeer {
			if len(groups) > 0 {
				n++
			}
		}
	}
	return n
}

// Forget drops p's ties and slots: its connection closed (seacast-lite.md §8.1).
func (t *Ties[P]) Forget(p P) {
	for root, byPeer := range t.tied {
		delete(byPeer, p)
		delete(t.slot, tieKey[P]{root, p})
		if len(byPeer) == 0 {
			delete(t.tied, root)
		}
	}
}
