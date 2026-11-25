package seacast

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// The spec's own check of §4.1's exchanges (seacast.md's toy/graft_check.py at v0.12.0), with
// relations.go in place of the document's functions: two nodes, S and R, one object type, one
// family and one colour, every interleaving. Each node's sends go into a per-peer queue of one
// entry, a JOIN on the urgent lane, from which a writer step moves the head onto an ordered,
// lossless wire; other traffic may take the queue's room twice per node. Either node opens the
// link with its JOIN, or both do. S's upkeep offers to push (OUT); R's asks to be pushed (IN) and
// prunes its pusher. A GRAFT that arrives may be accepted or refused, whatever the receiver's
// counts. Each node's upkeep acts at most `bound` times. Checked in every reachable state, as the
// toy checks it: at rest the ends agree and no GRAFT is unanswered; at rest, once a node opened the
// link, both ends hold the other's JOIN and sent their own; no GRAFT or PRUNE reaches a node with no
// link for it; and the state graph has no cycle. Modes: both (a symmetric type's relation, grafted
// below F_LO and pruned at F_HI by both ends; at rest each end holds both directions or neither,
// and an end holding one direction only acts on it at a count between its floor and its cap), and
// diverged (the start is linked ends that disagree at rest). The toy's state counts are the
// known answer: the same functions over the same model reach the same states.

const (
	ckS, ckR  = 0, 1
	ckQueue   = 1 // entries a per-peer queue admits
	ckFillers = 2 // times other traffic may take a node's queue room
	ckFiller  = "F--"
)

var ckJoin = Join{ObjectType: TypePayload, Interest: InterestAll, Duty: DutyForward, Colours: 1}

// ckTok is a message as a token of three bytes: the toy's messages differ only in these fields.
func ckTok(m Message) string {
	switch m := m.(type) {
	case Join:
		return "J--"
	case Graft:
		a := "0"
		if m.Answer {
			a = "1"
		}
		return fmt.Sprintf("G%d%s", m.Direction, a)
	case Prune:
		return fmt.Sprintf("P%d-", m.Direction)
	}
	panic(fmt.Sprintf("no token for %T", m))
}

func ckMsg(tok string) Message {
	d := Direction(tok[1] - '0')
	switch tok[0] {
	case 'J':
		return ckJoin
	case 'G':
		return Graft{ObjectType: TypePayload, Direction: d, Answer: tok[2] == '1'}
	case 'P':
		return Prune{ObjectType: TypePayload, Direction: d}
	}
	panic("bad token " + tok)
}

func ckToks(s string) []string {
	var out []string
	for i := 0; i < len(s); i += 3 {
		out = append(out, s[i:i+3])
	}
	return out
}

// ckSide is one node's state toward its one peer, as the toy saves it.
type ckSide struct {
	po, pi, gOut, gIn         bool
	owed, queue               string
	recv, sent, opened, early bool
}

// ckState is the toy's: both nodes, the wires S->R and R->S, the upkeep and the other traffic left.
type ckState struct {
	n        [2]ckSide
	wire     [2]string
	up, fill [2]int8
}

// ckNode runs relations.go for one node and is its RelationEnv.
type ckNode struct {
	peer   string
	prm    RelationParams
	accept bool
	queue  []string
	r      *Relations[string]
	opened bool
	early  bool
}

func (n *ckNode) Now() time.Time                             { return time.Unix(0, 0) }
func (n *ckNode) RunsType(TypeID) bool                       { return true }
func (n *ckNode) RelationParams(TypeID) RelationParams       { return n.prm }
func (n *ckNode) OurJoin(TypeID) Join                        { return ckJoin }
func (n *ckNode) HasRoom(string) bool                        { return len(n.queue) < ckQueue }
func (n *ckNode) Wake(string)                                {}
func (n *ckNode) FamiliesWithDuty(TypeID) []FamilyID         { return []FamilyID{0} }
func (n *ckNode) WantsFamily(TypeID, FamilyID) bool          { return n.accept }
func (n *ckNode) Covers(string, TypeID, Join, FamilyID) bool { return true }
func (n *ckNode) FastUplink() bool                           { return false }
func (n *ckNode) Sample(ps []string, k int) []string         { return ps[:k] } // one peer: no draw to make
func (n *ckNode) Announce(string, TypeID, FamilyID, Colour)  {}

func (n *ckNode) Send(_ string, m Message, urgent bool) bool {
	if len(n.queue) >= ckQueue {
		return false
	}
	tok := ckTok(m)
	if urgent { // the urgent lane goes first
		joins := 0
		for _, e := range n.queue {
			if e[0] == 'J' {
				joins++
			}
		}
		n.queue = slices.Insert(n.queue, joins, tok)
	} else {
		n.queue = append(n.queue, tok)
	}
	return true
}

func (n *ckNode) load(s ckSide) {
	n.r = NewRelations[string]()
	l, k := n.r.link(n.peer, TypePayload), relPair{0, 0}
	for _, x := range []struct {
		on  bool
		set pairSet
	}{{s.po, l.pushOut}, {s.pi, l.pushIn}, {s.gOut, l.graftedOut}, {s.gIn, l.graftedIn}} {
		if x.on {
			x.set[k] = struct{}{}
		}
	}
	for _, tok := range ckToks(s.owed) {
		n.r.peers[n.peer].owed = append(n.r.peers[n.peer].owed, ckMsg(tok))
	}
	n.queue = ckToks(s.queue)
	if s.recv {
		j := ckJoin
		l.recv = &j
	}
	if s.sent {
		j := ckJoin
		l.sent = &j
	}
	n.opened, n.early = s.opened, s.early
}

func (n *ckNode) save() ckSide {
	l := n.r.lookup(n.peer, TypePayload)
	var owed []string
	for _, m := range n.r.peers[n.peer].owed {
		owed = append(owed, ckTok(m))
	}
	return ckSide{po: l.pushOut.has(0, 0), pi: l.pushIn.has(0, 0), gOut: l.graftedOut.has(0, 0),
		gIn: l.graftedIn.has(0, 0), owed: strings.Join(owed, ""), queue: strings.Join(n.queue, ""),
		recv: l.recv != nil, sent: l.sent != nil, opened: n.opened, early: n.early}
}

// ckUpkeep is one upkeep action: the floor, the cap and the out-target it runs maintain_relations
// with.
type ckUpkeep struct {
	name           string
	fLo, fHi, dOut int
}

var (
	ckUpkeepOne = [2][]ckUpkeep{
		ckS: {{"offers to push", 0, 99, 1}},
		ckR: {{"asks to be pushed", 1, 1, 0}, {"prunes its pusher", 0, 0, 0}},
	}
	ckUpkeepBoth = [2][]ckUpkeep{
		ckS: {{"grafts the relation", 1, 99, 1}, {"prunes the relation", 0, 1, 0}},
		ckR: {{"grafts the relation", 1, 99, 1}, {"prunes the relation", 0, 1, 0}},
	}
	ckSteady = ckUpkeep{"steady", 0, 2, 1} // both: the count between the floor and the cap
)

type ckCheck struct {
	both, diverged bool
	bound          int8
	nodes          [2]*ckNode
	upkeep         [2][]ckUpkeep
}

func (c *ckCheck) params(u ckUpkeep) RelationParams {
	return RelationParams{M: 1, FLo: u.fLo, FHi: u.fHi, DOut: u.dOut, DOutFast: u.dOut, DOutMax: 1,
		Symmetric: c.both}
}

type ckEdge struct {
	label string
	to    ckState
}

var ckName = [2]string{"S", "R"}

func ckLabel(tok string) string {
	switch tok[0] {
	case 'F':
		return "other traffic"
	case 'J':
		return "JOIN"
	}
	g := ckMsg(tok)
	kind, d, yes := "PRUNE", Direction(0), ""
	switch g := g.(type) {
	case Graft:
		kind, d = "GRAFT", g.Direction
		if g.Answer {
			yes = " (a yes)"
		}
	case Prune:
		d = g.Direction
	}
	return fmt.Sprintf("%s %s%s", kind, [3]string{"OUT", "IN", "BOTH"}[d], yes)
}

// successors is the toy's: every step enabled in st.
func (c *ckCheck) successors(st ckState) []ckEdge {
	var out []ckEdge
	for who := range 2 {
		n, s := c.nodes[who], st.n[who]
		mk := func(side ckSide) ckState {
			st2 := st
			st2.n[who] = side
			return st2
		}
		n.load(s)
		if !n.opened && !s.sent { // the node opens the link: its JOIN
			n.r.SendJoin(n, n.peer, ckJoin)
			n.opened = true
			out = append(out, ckEdge{ckName[who] + " opens the link", mk(n.save())})
		}
		if st.up[who] > 0 { // the upkeep, at a heartbeat
			for _, u := range c.upkeep[who] {
				n.load(s)
				n.prm = c.params(u)
				n.r.MaintainRelations(n, TypePayload)
				if side := n.save(); side != s {
					st2 := mk(side)
					st2.up[who]--
					out = append(out, ckEdge{ckName[who] + " " + u.name, st2})
				}
			}
		}
		if st.fill[who] > 0 && len(s.queue)/3 < ckQueue { // other traffic takes the queue's room
			n.load(s)
			n.queue = append(n.queue, ckFiller)
			st2 := mk(n.save())
			st2.fill[who]--
			out = append(out, ckEdge{ckName[who] + " queues other traffic", st2})
		}
		if s.owed != "" || s.queue != "" { // the writer: owed messages first, then the head
			n.load(s)
			n.r.QueueOwedRelations(n, n.peer)
			if len(n.queue) > 0 {
				m := n.queue[0]
				n.queue = n.queue[1:]
				st2 := mk(n.save())
				st2.wire[who] += m
				out = append(out, ckEdge{ckName[who] + " writes " + ckLabel(m), st2})
			}
		}
		their := 1 - who // delivery at who, from the wire the other end writes
		if st.wire[their] == "" {
			continue
		}
		m, rest := st.wire[their][:3], st.wire[their][3:]
		read := func(side ckSide, label string) {
			st2 := mk(side)
			st2.wire[their] = rest
			out = append(out, ckEdge{ckName[who] + " reads " + label, st2})
		}
		n.load(s)
		switch {
		case m == ckFiller:
			read(s, "other traffic")
		case m[0] == 'J':
			n.r.OnJoin(n, n.peer, ckJoin)
			read(n.save(), "JOIN")
		case !n.r.Joined(n.peer, TypePayload):
			n.early = true // no link here for it: dropped, and the state marked
			read(n.save(), ckLabel(m)+" before a link")
		case m[0] == 'P':
			n.r.OnPrune(n, n.peer, ckMsg(m).(Prune))
			read(n.save(), ckLabel(m))
		default:
			for _, accept := range []bool{true, false} { // the receiver's caps and duty, at will
				n.load(s)
				n.prm = c.params(ckUpkeep{fHi: 1})
				n.accept = accept
				j := ckJoin
				if !accept {
					j.Duty = DutyNone
				}
				n.r.lookup(n.peer, TypePayload).sent = &j
				n.r.OnGraft(n, n.peer, ckMsg(m).(Graft))
				verb := ", accepts"
				if !accept {
					verb = ", may refuse"
				}
				read(n.save(), ckLabel(m)+verb)
			}
		}
	}
	return out
}

// acts says, for both, whether a node's upkeep acts on the relation in its state x with its count
// between the floor and the cap.
func (c *ckCheck) acts(who int, x ckSide) bool {
	n := c.nodes[who]
	n.load(x)
	n.prm = c.params(ckSteady)
	n.r.MaintainRelations(n, TypePayload)
	return n.save() != x
}

// inFlight says whether a message of the kind and direction from who is owed, queued or on its wire.
func inFlight(st ckState, who int, kind byte, d Direction) bool {
	s := st.n[who]
	for _, tok := range ckToks(s.owed + s.queue + st.wire[who]) {
		if tok[0] == kind && Direction(tok[1]-'0') == d {
			return true
		}
	}
	return false
}

func (c *ckCheck) starts() []ckState {
	full := [2]int8{c.bound, c.bound}
	fill := [2]int8{ckFillers, ckFillers}
	if !c.diverged {
		return []ckState{{up: full, fill: fill}}
	}
	none, counts, pushes, holds := ckSide{}, ckSide{pi: true}, ckSide{po: true}, ckSide{po: true, pi: true}
	// R counts S, S doesn't push; S pushes R, R doesn't count. Both: every way the two ends can hold
	// the relation, but whole at both or at neither.
	pairs := [][2]ckSide{{none, counts}, {pushes, none}}
	if c.both {
		ways := []ckSide{none, counts, pushes, holds}
		pairs = nil
		for _, s := range ways {
			for _, r := range ways {
				if !(s == r && s.po == s.pi) {
					pairs = append(pairs, [2]ckSide{s, r})
				}
			}
		}
	}
	var out []ckState
	for _, p := range pairs {
		st := ckState{up: full, fill: fill}
		for i, x := range p {
			x.recv, x.sent, x.opened = true, true, true
			st.n[i] = x
		}
		out = append(out, st)
	}
	return out
}

type ckResult struct {
	states, rest                             int
	disagree, halves, unrepaired, unanswered int // violations at rest
	unlinked, early                          int
	unasked, unoffered                       int // in flight
	acyclic                                  bool
	trace                                    []string // the shortest path to the first violation
}

func (c *ckCheck) explore() ckResult {
	c.nodes = [2]*ckNode{{peer: "R"}, {peer: "S"}}
	c.upkeep = ckUpkeepOne
	if c.both {
		c.upkeep = ckUpkeepBoth
	}
	index := map[ckState]int32{}
	var states []ckState
	var adj [][]int32
	var parent []int32
	var label []string
	for _, s := range c.starts() {
		index[s] = int32(len(states))
		states = append(states, s)
		parent = append(parent, -1)
		label = append(label, "")
	}
	path := func(i int32) []string {
		var t []string
		for ; parent[i] >= 0; i = parent[i] {
			t = append(t, label[i])
		}
		slices.Reverse(t)
		return t
	}
	var r ckResult
	note := func(i int32) {
		if r.trace == nil {
			r.trace = append([]string{}, path(i)...)
			if len(r.trace) == 0 {
				r.trace = []string{"(the start)"}
			}
		}
	}
	for i := int32(0); int(i) < len(states); i++ {
		st := states[i]
		r.states++
		s, rr := st.n[ckS], st.n[ckR]
		if s.early || rr.early {
			r.early++
			note(i)
		}
		acted := !c.diverged || st.up[ckS] < c.bound || st.up[ckR] < c.bound
		atRest := s.owed == "" && s.queue == "" && rr.owed == "" && rr.queue == "" && st.wire[0] == "" && st.wire[1] == ""
		if c.both && atRest {
			for who, x := range []ckSide{s, rr} {
				if x.po != x.pi && !c.acts(who, x) {
					r.unrepaired++
					note(i)
					break
				}
			}
		}
		if atRest && acted {
			r.rest++
			if s.po != rr.pi || rr.po != s.pi {
				r.disagree++
				note(i)
			}
			if c.both && (s.po != s.pi || rr.po != rr.pi) {
				r.halves++
				note(i)
			}
			if s.gOut || s.gIn || rr.gOut || rr.gIn {
				r.unanswered++
				note(i)
			}
			if (s.opened || rr.opened) && !(s.recv && s.sent && rr.recv && rr.sent) {
				r.unlinked++
				note(i)
			}
		} else if s.po && !(rr.pi || rr.gIn) && !inFlight(st, ckR, 'P', DirectionIn) {
			r.unasked++
		} else if rr.pi && !(s.po || s.gOut) && !inFlight(st, ckS, 'P', DirectionOut) {
			r.unoffered++
		}
		var next []int32
		for _, e := range c.successors(st) {
			j, ok := index[e.to]
			if !ok {
				j = int32(len(states))
				index[e.to] = j
				states = append(states, e.to)
				parent = append(parent, i)
				label = append(label, e.label)
			}
			next = append(next, j)
		}
		adj = append(adj, next)
	}
	indeg := make([]int32, len(states)) // Kahn: the graph is acyclic when every state can be removed
	for _, ns := range adj {
		for _, j := range ns {
			indeg[j]++
		}
	}
	var free []int32
	for i, d := range indeg {
		if d == 0 {
			free = append(free, int32(i))
		}
	}
	removed := 0
	for len(free) > 0 {
		i := free[len(free)-1]
		free = free[:len(free)-1]
		removed++
		for _, j := range adj[i] {
			if indeg[j]--; indeg[j] == 0 {
				free = append(free, j)
			}
		}
	}
	r.acyclic = removed == len(states)
	return r
}

// TestRelationsGraftCheck: the known answer is the toy's output at v0.12.0: at upkeep bounds 1
// and 2, in each mode, its count of states, of states at rest, and of states in flight where S
// pushes unasked or R counts an unoffered pusher; every violation count zero; every exchange ends.
// -short runs bound 1 only.
func TestRelationsGraftCheck(t *testing.T) {
	type counts struct{ states, rest, unasked, unoffered int }
	modes := []struct {
		name           string
		both, diverged bool
		want           [2]counts
	}{
		{"one-way", false, false, [2]counts{{34082, 198, 0, 0}, {289517, 468, 3942, 3942}}},
		{"both", true, false, [2]counts{{35648, 198, 1539, 1539}, {305501, 468, 12699, 12699}}},
		{"diverged", false, true, [2]counts{{8877, 54, 81, 342}, {138931, 144, 1656, 2178}}},
		{"both, diverged", true, true, [2]counts{{42704, 54, 4456, 4456}, {489733, 144, 46099, 46099}}},
	}
	bounds := 2
	if testing.Short() {
		bounds = 1
	}
	for _, m := range modes {
		for b := 1; b <= bounds; b++ {
			c := &ckCheck{both: m.both, diverged: m.diverged, bound: int8(b)}
			r := c.explore()
			t.Logf("%s, bound %d: %d states, %d at rest; disagree %d, halves %d, unrepaired %d, unanswered %d, "+
				"unlinked %d, early %d; in flight unasked %d, unoffered %d; every exchange ends: %v",
				m.name, b, r.states, r.rest, r.disagree, r.halves, r.unrepaired, r.unanswered, r.unlinked,
				r.early, r.unasked, r.unoffered, r.acyclic)
			for _, v := range []struct {
				name string
				n    int
			}{{"disagree", r.disagree}, {"halves", r.halves}, {"unrepaired", r.unrepaired},
				{"unanswered", r.unanswered}, {"unlinked", r.unlinked}, {"early", r.early}} {
				if v.n != 0 {
					t.Errorf("violation: %s, bound %d: %s in %d states; the first: %s", m.name, b, v.name, v.n,
						strings.Join(r.trace, "; "))
				}
			}
			if !r.acyclic {
				t.Errorf("violation: %s, bound %d: cycle: an exchange that never ends", m.name, b)
			}
			if m.diverged && r.rest == 0 {
				t.Errorf("violation: %s, bound %d: no state at rest checked", m.name, b)
			}
			if got := (counts{r.states, r.rest, r.unasked, r.unoffered}); got != m.want[b-1] {
				t.Errorf("count: %s, bound %d: %+v, the toy's %+v", m.name, b, got, m.want[b-1])
			}
		}
	}
}
