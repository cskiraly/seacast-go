package seacast

import (
	"cmp"
	"slices"
	"time"
)

// The relations (seacast.md §4.1): per link and object type, the JOIN each end declared; per
// family and colour, the push relation in each direction, our GRAFTs not yet answered, and the
// backoffs a received PRUNE started; and per link, the JOINs, GRAFTs and PRUNEs a full queue
// refused, owed in order. A relation exists only once both ends agreed it: a GRAFT is answered,
// with a GRAFT marked as a yes or with a PRUNE, and a PRUNE ends the relation at both ends. This
// is the way of the libp2p stream and Waggle bindings; on the gossipsub binding the relation is
// the mesh, and no GRAFT is answered there (seacast.md §7).
//
// What the relations read of the node (the type's parameters, the node's JOIN and duty, the
// families a peer's interest holds, the clock, its draws) and what they do (queue a message, wake
// the writer, announce what the node holds to a peer it now pushes) go through RelationEnv, given
// on each call. §4.1's keep_coverage and keep_floor, which open links through the rendezvous, are
// not here. Every call comes on one goroutine.

// RelationParams is an object type's relation parameters (seacast.md §6.3).
type RelationParams struct {
	M        uint16 // colours of the push relation ([D10])
	FLo, FHi int    // in-pushers per family and colour: the floor and the cap
	// DOut and DOutFast are the out-pushees per family and colour that the node grafts, by its
	// uplink class (card 17); DOutMax is the most it accepts.
	DOut, DOutFast, DOutMax int
	// Symmetric keeps one relation both ways per family and colour, grafted and pruned with BOTH:
	// below FLo grafted up to DOut, at FHi pruned down to DOut at random.
	Symmetric bool
	// PruneBackoff is how long after a PRUNE it receives the node does not graft that peer again
	// for the relation the PRUNE named. Zero keeps no backoff.
	PruneBackoff time.Duration
	// MaxRelations is the pairs of family and colour a link may have of the type in any state
	// (relationRoom). Zero: no limit.
	MaxRelations int
}

// RelationEnv is what the relations read of the node and the binding, and what they ask of them.
type RelationEnv[P cmp.Ordered] interface {
	Now() time.Time
	RunsType(TypeID) bool
	RelationParams(TypeID) RelationParams
	// OurJoin is the JOIN the node sends for the type (§3's our_join).
	OurJoin(TypeID) Join
	// Send puts m into p's bounded queue (seacast-lite.md §7) and says whether the queue took it;
	// urgent is the urgent lane, where a JOIN goes. HasRoom says whether it would take one.
	Send(p P, m Message, urgent bool) bool
	HasRoom(p P) bool
	// Wake tells p's writer that something is owed to p.
	Wake(p P)
	FamiliesWithDuty(TypeID) []FamilyID
	WantsFamily(TypeID, FamilyID) bool
	// Covers says whether q's interest holds every index of the family, from q's JOIN and node id
	// (§4.1's link_cover).
	Covers(q P, t TypeID, j Join, fam FamilyID) bool
	// FastUplink is the node's uplink class (card 17): DOutFast applies when it is fast.
	FastUplink() bool
	// Sample draws k of ps at random, without replacement (k <= len(ps)).
	Sample(ps []P, k int) []P
	// Announce sends p what the node holds of the family's live groups in the colour (§4.1's
	// join_push), when p joins a push relation of the node's.
	Announce(p P, t TypeID, fam FamilyID, c Colour)
}

// relPair is a pair of family and colour, the unit a link's relations are counted in.
type relPair struct {
	fam FamilyID
	c   Colour
}

type relBackoff struct {
	relPair
	d Direction // the relation not grafted: from the receiver's side of the PRUNE, IN or OUT
}

type pairSet map[relPair]struct{}

func (s pairSet) has(fam FamilyID, c Colour) bool {
	_, ok := s[relPair{fam, c}]
	return ok
}

// relLink is one link's state for one object type.
type relLink struct {
	recv, sent                             *Join // the peer's JOIN, and ours (sent or owed)
	pushOut, pushIn, graftedOut, graftedIn pairSet
	backoff                                map[relBackoff]time.Time
}

type relPeer struct {
	types map[TypeID]*relLink
	owed  []Message // JOINs, GRAFTs and PRUNEs a full queue refused, in order
}

// Relations is the node's relations with its peers, by the binding's peer id.
type Relations[P cmp.Ordered] struct {
	peers map[P]*relPeer
	// lists keeps each list of pushers or pushees that holding made, until a push relation
	// changes or a peer's relations go (changed). Every caller gets the same list, and changes none.
	lists map[relList][]P
}

// relList names one list holding makes: the peers in the push relation of a type, family and
// colour that push the node (in) or that the node pushes (out).
type relList struct {
	t   TypeID
	fam FamilyID
	c   Colour
	out bool
}

// NewRelations is an empty Relations.
func NewRelations[P cmp.Ordered]() *Relations[P] {
	return &Relations[P]{peers: map[P]*relPeer{}, lists: map[relList][]P{}}
}

// changed lets the lists holding kept go: a push relation changed, or a peer's relations went.
func (r *Relations[P]) changed() { clear(r.lists) }

// lookup reads p's link for t without making it: nil when there is none.
func (r *Relations[P]) lookup(p P, t TypeID) *relLink {
	if rp := r.peers[p]; rp != nil {
		return rp.types[t]
	}
	return nil
}

func (r *Relations[P]) peer(p P) *relPeer {
	rp := r.peers[p]
	if rp == nil {
		rp = &relPeer{types: map[TypeID]*relLink{}}
		r.peers[p] = rp
	}
	return rp
}

func (r *Relations[P]) link(p P, t TypeID) *relLink {
	rp := r.peer(p)
	l := rp.types[t]
	if l == nil {
		l = &relLink{pushOut: pairSet{}, pushIn: pairSet{}, graftedOut: pairSet{}, graftedIn: pairSet{},
			backoff: map[relBackoff]time.Time{}}
		rp.types[t] = l
	}
	return l
}

// OnJoin is §4.1's on_join: p's JOIN, kept where the node runs the type, the colours match and the
// fork digest is the node's (seacast-bindings.md §1.2), and answered with the node's own unless it
// went first. Otherwise no state and no answer.
func (r *Relations[P]) OnJoin(env RelationEnv[P], p P, j Join) {
	t := j.ObjectType
	if !env.RunsType(t) {
		return
	}
	if j.Colours != env.RelationParams(t).M || j.ForkDigest != env.OurJoin(t).ForkDigest {
		return
	}
	l := r.link(p, t)
	l.recv = &j
	if l.sent == nil {
		r.SendJoin(env, p, env.OurJoin(t))
	}
}

// SendJoin is §4.1's send_join: the node's JOIN, once per link and type, when it opens the link or
// in answer to p's; owed as a GRAFT is.
func (r *Relations[P]) SendJoin(env RelationEnv[P], p P, j Join) {
	r.link(p, j.ObjectType).sent = &j
	r.sendRelation(env, p, j)
}

// Joined is §4.1's joined: p's JOIN for t received, and ours queued, not owed.
func (r *Relations[P]) Joined(p P, t TypeID) bool {
	l := r.lookup(p, t)
	if l == nil || l.recv == nil || l.sent == nil {
		return false
	}
	for _, m := range r.peers[p].owed {
		if j, ok := m.(Join); ok && j.ObjectType == t {
			return false
		}
	}
	return true
}

// Links is §3's links(t): the joined peers, in order.
func (r *Relations[P]) Links(t TypeID) []P {
	var out []P
	for p := range r.peers {
		if r.Joined(p, t) {
			out = append(out, p)
		}
	}
	slices.Sort(out)
	return out
}

// JoinOf is p's JOIN for t, if it was kept.
func (r *Relations[P]) JoinOf(p P, t TypeID) (Join, bool) {
	if l := r.lookup(p, t); l != nil && l.recv != nil {
		return *l.recv, true
	}
	return Join{}, false
}

// Pushes says whether the node pushes p the colour of the family (push_out).
func (r *Relations[P]) Pushes(p P, t TypeID, fam FamilyID, c Colour) bool {
	l := r.lookup(p, t)
	return l != nil && l.pushOut.has(fam, c)
}

// PushedBy says whether p pushes the node the colour of the family (push_in).
func (r *Relations[P]) PushedBy(p P, t TypeID, fam FamilyID, c Colour) bool {
	l := r.lookup(p, t)
	return l != nil && l.pushIn.has(fam, c)
}

// holding is the list k names, in order: the one kept since the last change, or else one made
// from every peer's relations and kept.
func (r *Relations[P]) holding(k relList) []P {
	if out, ok := r.lists[k]; ok {
		return out
	}
	var out []P
	for p, rp := range r.peers {
		l := rp.types[k.t]
		if l == nil {
			continue
		}
		set := l.pushIn
		if k.out {
			set = l.pushOut
		}
		if set.has(k.fam, k.c) {
			out = append(out, p)
		}
	}
	slices.Sort(out)
	out = slices.Clip(out) // a caller's append copies the list, and leaves the kept one as it is
	if r.lists == nil {
		r.lists = map[relList][]P{}
	}
	r.lists[k] = out
	return out
}

// InPushers is §3's in_pushers: the peers that push the node the colour of the family, in order,
// in a list of the caller's own.
func (r *Relations[P]) InPushers(t TypeID, fam FamilyID, c Colour) []P {
	return slices.Clone(r.inPushers(t, fam, c))
}

// inPushers is InPushers' list as the relations keep it: later calls share it until the relations
// change, so the caller must not change it. It has no room past its end, so an append copies it.
func (r *Relations[P]) inPushers(t TypeID, fam FamilyID, c Colour) []P {
	return r.holding(relList{t: t, fam: fam, c: c})
}

// OutPushees is §3's out_pushees: the peers the node pushes the colour of the family, in order,
// in a list of the caller's own.
func (r *Relations[P]) OutPushees(t TypeID, fam FamilyID, c Colour) []P {
	return slices.Clone(r.outPushees(t, fam, c))
}

// outPushees is OutPushees' list as the relations keep it: later calls share it until the
// relations change, so the caller must not change it. It has no room past its end, so an append
// copies it.
func (r *Relations[P]) outPushees(t TypeID, fam FamilyID, c Colour) []P {
	return r.holding(relList{t: t, fam: fam, c: c, out: true})
}

// candidates is §3's candidates: joined peers with duty whose interest holds the family, not in
// the relation of the colour and direction (BOTH: in neither), with no GRAFT of ours for it
// unanswered, and out of its backoff (BOTH: of both), in order.
func (r *Relations[P]) candidates(env RelationEnv[P], t TypeID, fam FamilyID, c Colour, d Direction) []P {
	dirs := []Direction{d}
	if d == DirectionBoth {
		dirs = []Direction{DirectionIn, DirectionOut}
	}
	now := env.Now()
	var out []P
	for _, q := range r.Links(t) {
		l := r.lookup(q, t)
		if l.recv.Duty != DutyForward || !env.Covers(q, t, *l.recv, fam) {
			continue
		}
		ok := true
		for _, x := range dirs {
			rel, grafted := l.pushIn, l.graftedIn
			if x == DirectionOut {
				rel, grafted = l.pushOut, l.graftedOut
			}
			if rel.has(fam, c) || grafted.has(fam, c) || l.backoff[relBackoff{relPair{fam, c}, x}].After(now) {
				ok = false
			}
		}
		if ok {
			out = append(out, q)
		}
	}
	return out
}

// MaintainRelations is §4.1's maintain_relations, at the heartbeat, per family the node has duty
// in: the floor and cap of in-pushers per colour, and the out-pushees by uplink class; a symmetric
// type's relation kept as gossipsub keeps its mesh, and one held one way only grafted again.
func (r *Relations[P]) MaintainRelations(env RelationEnv[P], t TypeID) {
	prm := env.RelationParams(t)
	for _, fam := range env.FamiliesWithDuty(t) {
		for ci := range prm.M {
			c := Colour(ci)
			ins := r.inPushers(t, fam, c)
			if prm.Symmetric {
				if len(ins) < prm.FLo {
					cs := r.withRoom(env, r.candidates(env, t, fam, c, DirectionBoth), t, fam, c)
					for _, q := range env.Sample(cs, min(len(cs), max(0, prm.DOut-len(ins)))) {
						r.graft(env, q, t, fam, c, DirectionBoth)
					}
				} else if len(ins) >= prm.FHi {
					// A copy: ins is the kept list, and a host's draw may reorder what it is given.
					for _, q := range env.Sample(slices.Clone(ins), max(0, len(ins)-prm.DOut)) {
						r.prune(env, q, t, fam, c, DirectionBoth)
					}
				}
				in, out := r.inPushers(t, fam, c), r.outPushees(t, fam, c)
				var half []P
				for _, q := range in {
					if !slices.Contains(out, q) {
						half = append(half, q)
					}
				}
				for _, q := range out {
					if !slices.Contains(in, q) {
						half = append(half, q)
					}
				}
				slices.Sort(half)
				for _, q := range half {
					if l := r.link(q, t); !l.graftedIn.has(fam, c) && !l.graftedOut.has(fam, c) {
						r.graft(env, q, t, fam, c, DirectionBoth)
					}
				}
				continue
			}
			if len(ins) < prm.FLo {
				cs := r.withRoom(env, r.candidates(env, t, fam, c, DirectionIn), t, fam, c)
				for _, q := range env.Sample(cs, min(len(cs), prm.FLo-len(ins))) {
					r.graft(env, q, t, fam, c, DirectionIn)
				}
			}
			if len(ins) > prm.FHi {
				for _, q := range ins[prm.FHi:] {
					r.prune(env, q, t, fam, c, DirectionIn)
				}
			}
			outs := r.outPushees(t, fam, c)
			target := prm.DOut
			if env.FastUplink() {
				target = prm.DOutFast
			}
			cs := r.withRoom(env, r.candidates(env, t, fam, c, DirectionOut), t, fam, c)
			for _, q := range env.Sample(cs, min(len(cs), max(0, target-len(outs)))) {
				r.graft(env, q, t, fam, c, DirectionOut)
			}
		}
	}
}

func (r *Relations[P]) withRoom(env RelationEnv[P], qs []P, t TypeID, fam FamilyID, c Colour) []P {
	var out []P
	for _, q := range qs {
		if r.relationRoom(env, q, t, fam, c) {
			out = append(out, q)
		}
	}
	return out
}

// graft is §4.1's graft: our GRAFT, of which nothing counts until q answers it.
func (r *Relations[P]) graft(env RelationEnv[P], q P, t TypeID, fam FamilyID, c Colour, d Direction) {
	if !r.relationRoom(env, q, t, fam, c) {
		return
	}
	l, k := r.link(q, t), relPair{fam, c}
	if d == DirectionIn || d == DirectionBoth {
		l.graftedIn[k] = struct{}{}
	}
	if d == DirectionOut || d == DirectionBoth {
		l.graftedOut[k] = struct{}{}
	}
	r.sendRelation(env, q, Graft{ObjectType: t, Family: fam, Colour: c, Direction: d})
}

// prune is §4.1's prune: our PRUNE, which ends the relation at our end at once.
func (r *Relations[P]) prune(env RelationEnv[P], q P, t TypeID, fam FamilyID, c Colour, d Direction) {
	l, k := r.link(q, t), relPair{fam, c}
	if d == DirectionIn || d == DirectionBoth {
		delete(l.pushIn, k)
		delete(l.graftedIn, k)
	}
	if d == DirectionOut || d == DirectionBoth {
		delete(l.pushOut, k)
		delete(l.graftedOut, k)
	}
	r.changed()
	r.sendRelation(env, q, Prune{ObjectType: t, Family: fam, Colour: c, Direction: d})
}

func (r *Relations[P]) yes(env RelationEnv[P], p P, t TypeID, fam FamilyID, c Colour, d Direction) {
	r.sendRelation(env, p, Graft{ObjectType: t, Family: fam, Colour: c, Direction: d, Answer: true})
}

func (r *Relations[P]) no(env RelationEnv[P], p P, t TypeID, fam FamilyID, c Colour, d Direction) {
	r.sendRelation(env, p, Prune{ObjectType: t, Family: fam, Colour: c, Direction: d})
}

// OnGraft is §4.1's on_graft: each direction answered, a GRAFT as the yes and a PRUNE as the no.
// A GRAFT that is the yes to ours, or crossed ours, is not answered; one for a relation held is
// answered yes again, unless it is itself a yes.
func (r *Relations[P]) OnGraft(env RelationEnv[P], p P, gr Graft) {
	t := gr.ObjectType
	if !env.RunsType(t) || !r.Joined(p, t) {
		return
	}
	fam, c := gr.Family, gr.Colour
	if !r.relationRoom(env, p, t, fam, c) {
		return
	}
	prm, l, k := env.RelationParams(t), r.link(p, t), relPair{fam, c}
	if prm.Symmetric {
		asked := l.graftedIn.has(fam, c) || l.graftedOut.has(fam, c)
		delete(l.graftedIn, k)
		delete(l.graftedOut, k)
		held := l.pushIn.has(fam, c) || l.pushOut.has(fam, c)
		if held || (len(r.inPushers(t, fam, c)) < prm.FHi && env.WantsFamily(t, fam) && l.sent.Duty == DutyForward) {
			l.pushIn[k] = struct{}{}
			r.changed()
			if !asked && !(held && gr.Answer) {
				r.yes(env, p, t, fam, c, DirectionBoth)
			}
			r.joinPush(env, p, t, fam, c)
		} else {
			r.no(env, p, t, fam, c, DirectionBoth)
		}
		return
	}
	if gr.Direction == DirectionOut || gr.Direction == DirectionBoth { // p will push us
		asked := l.graftedIn.has(fam, c)
		delete(l.graftedIn, k)
		if l.pushIn.has(fam, c) {
			if !asked && !gr.Answer {
				r.yes(env, p, t, fam, c, DirectionIn)
			}
		} else if len(r.inPushers(t, fam, c)) < prm.FHi && env.WantsFamily(t, fam) {
			l.pushIn[k] = struct{}{}
			r.changed()
			if !asked {
				r.yes(env, p, t, fam, c, DirectionIn)
			}
		} else {
			r.no(env, p, t, fam, c, DirectionIn)
		}
	}
	if gr.Direction == DirectionIn || gr.Direction == DirectionBoth { // p asks us to push it
		asked := l.graftedOut.has(fam, c)
		delete(l.graftedOut, k)
		if l.pushOut.has(fam, c) {
			if !asked && !gr.Answer {
				r.yes(env, p, t, fam, c, DirectionOut)
			}
		} else if l.sent.Duty == DutyForward && len(r.outPushees(t, fam, c)) < prm.DOutMax {
			if !asked {
				r.yes(env, p, t, fam, c, DirectionOut)
			}
			r.joinPush(env, p, t, fam, c)
		} else {
			r.no(env, p, t, fam, c, DirectionOut)
		}
	}
}

// relationRoom is §4.1's relation_room (§6.3, X6): the link has the pair in some state already,
// or fewer pairs of the type than MaxRelations: relations either way, our GRAFTs not yet answered,
// backoffs not yet run out, and our GRAFTs and PRUNEs still owed.
func (r *Relations[P]) relationRoom(env RelationEnv[P], p P, t TypeID, fam FamilyID, c Colour) bool {
	limit := env.RelationParams(t).MaxRelations
	if limit == 0 {
		return true
	}
	held := map[relPair]struct{}{}
	if l := r.lookup(p, t); l != nil {
		for _, s := range []pairSet{l.pushIn, l.pushOut, l.graftedIn, l.graftedOut} {
			for k := range s {
				held[k] = struct{}{}
			}
		}
		now := env.Now()
		for k, until := range l.backoff {
			if until.After(now) {
				held[k.relPair] = struct{}{}
			}
		}
	}
	if rp := r.peers[p]; rp != nil {
		for _, m := range rp.owed {
			switch m := m.(type) {
			case Graft:
				if m.ObjectType == t {
					held[relPair{m.Family, m.Colour}] = struct{}{}
				}
			case Prune:
				if m.ObjectType == t {
					held[relPair{m.Family, m.Colour}] = struct{}{}
				}
			}
		}
	}
	_, ok := held[relPair{fam, c}]
	return ok || len(held) < limit
}

// joinPush is §4.1's join_push: p joins our push relation for the colour, and what we hold of it
// is announced; a GRAFT that adds nothing runs nothing.
func (r *Relations[P]) joinPush(env RelationEnv[P], p P, t TypeID, fam FamilyID, c Colour) {
	l := r.link(p, t)
	if l.pushOut.has(fam, c) {
		return
	}
	l.pushOut[relPair{fam, c}] = struct{}{}
	r.changed()
	env.Announce(p, t, fam, c)
}

// OnPrune is §4.1's on_prune: p's no, or p's end of the relation, which ends ours too, and starts
// a backoff for the relation it names, from our side.
func (r *Relations[P]) OnPrune(env RelationEnv[P], p P, pr Prune) {
	t := pr.ObjectType
	if !env.RunsType(t) || !r.Joined(p, t) {
		return
	}
	fam, c := pr.Family, pr.Colour
	l, now := r.link(p, t), env.Now()
	for k, until := range l.backoff { // a backoff lives until it runs out, and no longer
		if !until.After(now) {
			delete(l.backoff, k)
		}
	}
	if !r.relationRoom(env, p, t, fam, c) {
		return
	}
	prm, k := env.RelationParams(t), relPair{fam, c}
	d := pr.Direction
	if prm.Symmetric {
		d = DirectionBoth
	}
	until := now.Add(prm.PruneBackoff)
	if d == DirectionOut || d == DirectionBoth { // "I stop pushing you", "I will not push you"
		delete(l.pushIn, k)
		delete(l.graftedIn, k)
		if until.After(now) {
			l.backoff[relBackoff{k, DirectionIn}] = until
		}
	}
	if d == DirectionIn || d == DirectionBoth { // "stop pushing me"
		delete(l.pushOut, k)
		delete(l.graftedOut, k)
		if until.After(now) {
			l.backoff[relBackoff{k, DirectionOut}] = until
		}
	}
	r.changed()
}

// sendRelation is §4.1's send_relation: a JOIN, GRAFT or PRUNE is never lost to a full queue; one
// refused, and every later one, is owed in order, and a JOIN keeps the urgent lane.
func (r *Relations[P]) sendRelation(env RelationEnv[P], p P, m Message) {
	rp := r.peer(p)
	_, urgent := m.(Join)
	if len(rp.owed) > 0 || !env.Send(p, m, urgent) {
		rp.owed = append(rp.owed, m)
		env.Wake(p)
	}
}

// QueueOwedRelations is §4.1's queue_owed_relations: p's writer, before anything else (§4.11),
// queues what is owed, in order, while the queue has room.
func (r *Relations[P]) QueueOwedRelations(env RelationEnv[P], p P) {
	rp := r.peers[p]
	if rp == nil {
		return
	}
	for len(rp.owed) > 0 && env.HasRoom(p) {
		m := rp.owed[0]
		rp.owed = rp.owed[1:]
		_, urgent := m.(Join)
		env.Send(p, m, urgent)
	}
}

// Owed says whether anything is owed to p.
func (r *Relations[P]) Owed(p P) bool {
	rp := r.peers[p]
	return rp != nil && len(rp.owed) > 0
}

// Close drops p's relations, GRAFTs, backoffs and owed messages, when its connection closes.
func (r *Relations[P]) Close(p P) {
	delete(r.peers, p)
	r.changed()
}
