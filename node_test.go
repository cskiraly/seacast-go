package seacast

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cskiraly/seacast-go/wire"
)

// The node's tests through its events, for the cases the in-memory network can't run: a frame of
// several messages, the IHAVE limits across one frame, and a JOIN a full queue owes. Each expected
// value comes from the spec (seacast.md §4 and §4.1, seacast-lite.md §4.1 and §8.2) and was written
// before the code.

// nodeRig is one node, linked to named peers, with a queue of its own for each. It is the node's
// host, its timers and its draws; the writer's entries stay queued until the test pops them.
type nodeRig struct {
	t      *testing.T
	now    time.Time
	n      *Node[string]
	refs   map[string]QueueRef
	events []NodeEvent
	// timers is the kind of each timer the node armed, in the order armed.
	timers  []TimerKind
	reports []memReport
	count   int
	// stockAsks counts the host's asks in the write reports the node was given, whose promises are
	// the host's.
	stockAsks int
	// gateShut closes every group's gate but those in gateOpen: level 1 defers each chunk of a
	// group whose gate is shut. threshold, when set, is the groups' threshold below their count.
	gateShut  bool
	gateOpen  map[GroupID]bool
	threshold int
	// draws counts the node's offer draws (OfferDraw); drawFirst makes each of them 0.
	draws     int
	drawFirst bool
	// types are the object types the registry runs besides the payload, alike. With cells they
	// are cell types: a chunk fills its column and its row (rigCellType).
	types []TypeID
	cells bool
	// decode, when set, is the cell types' level 2 (rigDecodeType): they decode at K.
	decode func(g GroupID, held []IndexedChunk) func() DecodeResult
	// reject, when set, is the chunks level 1 rejects; it accepts every other. ignore, when set, is
	// the chunks the host's checks drop without a fault (VerdictIgnore), asked after reject.
	reject func(c Chunk) bool
	ignore func(c Chunk) bool
	// later, when set, gives the payload level 2 and a later duty (rigLaterType): no decode at K,
	// and a decode later after its completion if still short then; failDecode makes that decode
	// fail, read when it runs.
	later      time.Duration
	failDecode bool
	// slots is the groups' slots the types place (Slotted); a group not in it is not placed.
	slots map[GroupID]uint64
}

func newNodeRig(t *testing.T, cfg Config, queue func() Queue, peers ...string) *nodeRig {
	return newNodeRigWith(t, cfg, nil, queue, peers...)
}

// newNodeRigWith is newNodeRig whose node's host is host(r), when host is set: the rig with
// authorities of its own.
func newNodeRigWith(t *testing.T, cfg Config, host func(r *nodeRig) Host, queue func() Queue, peers ...string) *nodeRig {
	return newNodeRigRoom(t, cfg, host, nil, queue, peers...)
}

// newNodeRigRoom is newNodeRigWith whose writers share room, when it is set, in place of a byte room
// that never runs out.
func newNodeRigRoom(t *testing.T, cfg Config, host func(r *nodeRig) Host, room Room, queue func() Queue, peers ...string) *nodeRig {
	r := &nodeRig{t: t, now: time.Unix(100, 0), refs: map[string]QueueRef{}, count: 8}
	clock := func() time.Time { return r.now }
	if room == nil {
		room = NewByteRoom(1<<30, time.Second, clock, nil)
	}
	w := NewWriter(room, clock,
		func(e End, rep Report) { r.reports = append(r.reports, memReport{e, rep}) }, WriterConfig{})
	var h Host = r
	if host != nil {
		h = host(r)
	}
	r.n = NewNode[string](cfg, h, w, rigReg{r})
	r.n.hooks.armed = func(kind TimerKind, _ time.Time) { r.timers = append(r.timers, kind) }
	for _, p := range peers {
		r.refs[p] = r.n.AttachQueue(r.now, r.n.LinkUp(r.now, p, ConnUnknown, nil).End(), queue())
	}
	return r
}

func (r *nodeRig) Event(e NodeEvent) { r.events = append(r.events, e) }
func (r *nodeRig) ChunkID(c Chunk) string {
	id, err := wire.ChunkID(c)
	if err != nil {
		r.t.Fatal(err)
	}
	return id
}

// advance moves the rig's clock d on, running each timer due by then at its due time, in the order
// due and, at one instant, in the order armed. The writer's reports wait for the test.
func (r *nodeRig) advance(d time.Duration) {
	until := r.now.Add(d)
	for {
		due, ok := r.n.Deadline()
		if !ok || due.After(until) {
			break
		}
		if due.After(r.now) {
			r.now = due
		}
		r.n.Tick(r.now)
	}
	r.now = until
}
func (r *nodeRig) PushChoice(GroupID, uint32) PushChoice[string] {
	return PushChoice[string]{Rank: func(string) uint64 { return 0 }, Intn: func(int) int { return 0 }}
}

// OfferDraw keeps the candidates' order: on_offer's shuffle swaps each place with itself. With
// drawFirst each draw is 0, which turns 0, 1, 2, 3 into 1, 2, 3, 0. It counts its draws.
func (r *nodeRig) OfferDraw(k int) int {
	r.draws++
	if r.drawFirst {
		return 0
	}
	return k - 1
}
func (r *nodeRig) GossipSample(ps []string, k int) []string   { return ps[:k] }
func (r *nodeRig) RelationSample(ps []string, k int) []string { return ps[:k] }

// rigReg is the payload alone, or with r.types: r.count indices, complete at all of them (or at
// r.threshold), every chunk valid and every gate open (or every gate shut).
type rigReg struct{ r *nodeRig }
type rigType struct{ r *nodeRig }

func (g rigReg) Type(t TypeID) (ObjectType, bool) {
	if t != TypePayload && !slices.Contains(g.r.types, t) {
		return nil, false
	}
	if t == TypePayload && g.r.later > 0 {
		return rigLaterType{rigType(g)}, true
	}
	if g.r.cells && t != TypePayload && g.r.later > 0 {
		return rigLaterCellType{rigCellType{rigType(g)}}, true
	}
	if g.r.cells && t != TypePayload {
		if g.r.decode != nil {
			return rigDecodeType{rigCellType{rigType(g)}}, true
		}
		return rigCellType{rigType(g)}, true
	}
	return rigType(g), true
}

// rigDecodeType is a cell type with level 2, r.decode, which it runs at K.
type rigDecodeType struct{ rigCellType }

func (t rigDecodeType) Decode(g GroupID, held []IndexedChunk) func() DecodeResult {
	return t.r.decode(g, held)
}
func (rigDecodeType) DecodeAtK(GroupID) bool                    { return true }
func (rigDecodeType) DecodeLater(GroupID) (time.Duration, bool) { return 0, false }

// rigObject is the object a group of the rig decodes to: its form and index, as "column 3", or
// "payload".
func rigObject(g GroupID) string {
	switch g.Type() {
	case TypeColumn:
		return fmt.Sprintf("column %d", g.Index())
	case TypeRow:
		return fmt.Sprintf("row %d", g.Index())
	}
	return "payload"
}

// rebuildRest is the rig's level 2 of g, from the held chunks: done, with chunk(g, i) at each index
// below count that the held chunks don't have and g's object (rigObject); failed where fail says.
func rebuildRest(g GroupID, held []IndexedChunk, count uint32, fail bool, chunk func(GroupID, uint32) Chunk) DecodeResult {
	if fail {
		return DecodeResult{Status: DecodeFailed}
	}
	res := DecodeResult{Status: DecodeDone, Payload: rigObject(g)}
	for i := range count {
		if !slices.ContainsFunc(held, func(x IndexedChunk) bool { return x.Index == i }) {
			res.Cells = append(res.Cells, IndexedChunk{Index: i, Chunk: chunk(g, i)})
		}
	}
	return res
}

// rigLaterType is the payload with level 2 and a later duty: it doesn't decode at K, and decodes r.later
// after its completion if still short then (DECODE_LATER). Its decode rebuilds every index the job
// didn't hold.
type rigLaterType struct{ rigType }

func (t rigLaterType) Decode(g GroupID, held []IndexedChunk) func() DecodeResult {
	return func() DecodeResult {
		return rebuildRest(g, held, uint32(t.r.count), t.r.failDecode, rigChunk) // lint:ignore uintcast -- the rig's small count.
	}
}
func (rigLaterType) DecodeAtK(GroupID) bool                      { return false }
func (t rigLaterType) DecodeLater(GroupID) (time.Duration, bool) { return t.r.later, true }

// rigLaterCellType is a cell type of the rig with rigLaterType's level 2 and later duty.
type rigLaterCellType struct{ rigCellType }

func (t rigLaterCellType) Decode(g GroupID, held []IndexedChunk) func() DecodeResult {
	return rigLaterType(t.rigCellType).Decode(g, held)
}
func (rigLaterCellType) DecodeAtK(GroupID) bool                      { return false }
func (t rigLaterCellType) DecodeLater(GroupID) (time.Duration, bool) { return t.r.later, true }

// rigCellType is a cell type of the rig: the chunk at index i of column c is the cell (i, c),
// which fills column c at i and row i at c (R4), whichever of the two is its own group.
type rigCellType struct{ rigType }

func (rigCellType) Project(c Chunk) []Projection {
	k, own, i := c.Group.Key(), c.Group.Index(), c.Index
	if c.Group.Type() == TypeColumn {
		return []Projection{{c.Group, i}, {NewGroupID(TypeRow, k, uint16(i)), uint32(own)}}
	}
	return []Projection{{NewGroupID(TypeColumn, k, uint16(i)), uint32(own)}, {c.Group, i}}
}

// Family is a cell group's family: its column's or its row's index.
func (rigCellType) Family(g GroupID) FamilyID { return FamilyID(g.Index()) }

func (t rigType) IndexCount(GroupID) int { return t.r.count }
func (t rigType) Threshold(GroupID) int {
	if t.r.threshold > 0 {
		return t.r.threshold
	}
	return t.r.count
}
func (t rigType) Verify(c Chunk) Verdict {
	if !t.Authenticable(c.Group) {
		return VerdictDefer
	}
	if t.r.reject != nil && t.r.reject(c) {
		return VerdictReject
	}
	if t.r.ignore != nil && t.r.ignore(c) {
		return VerdictIgnore
	}
	return VerdictAccept
}
func (t rigType) Authenticable(g GroupID) bool { return !t.r.gateShut || t.r.gateOpen[g] }

func rigGroup(k byte) GroupID { return NewGroupID(TypePayload, [32]byte{k}, 0) }

func rigChunk(g GroupID, i uint32) Chunk {
	return Chunk{Group: g, Index: i, Context: make([]byte, wire.PayloadContextLen), Header: make([]byte, wire.DescriptorLen),
		Data: []byte(fmt.Sprintf("chunk %d", i))}
}

// frame hands the node one frame from p, and then the writer's reports.
func (r *nodeRig) frame(p string, ms ...Message) {
	r.n.Frame(r.now, r.n.ends[p], Frame(ms))
	r.written()
}

func (r *nodeRig) written() {
	for _, rep := range r.reports {
		rep.r.WrittenAsks(func(a AskItem) {
			if a.Ask.Stock {
				r.stockAsks++
			}
		})
		r.n.Written(r.now, rep.end, rep.r)
	}
	r.reports = r.reports[:0]
}

// pop is the next batch for p, not yet written.
func (r *nodeRig) pop(p string) (Batch, bool) {
	r.t.Helper()
	b, ok, err := r.n.w.Poll(r.refs[p])
	if err != nil {
		r.t.Fatal(err)
	}
	return b, ok
}

// done writes b and gives the node its report; a batch of lost asks only is reported unwritten.
func (r *nodeRig) done(p string, b Batch) {
	b, mode := r.n.w.Finalize(r.refs[p], b)
	if mode == WriteBytes || mode == LostOnly {
		r.n.w.Done(r.refs[p], b, WriteOK, r.now)
	}
	r.written()
}

// drain writes every entry queued for p and describes each, with names for the groups.
func (r *nodeRig) drain(p string, names map[GroupID]string) []string {
	var out []string
	for {
		b, ok := r.pop(p)
		if !ok {
			return out
		}
		s := describe(b.Entry)
		for g, name := range names {
			s = strings.ReplaceAll(s, string(g), name)
		}
		out = append(out, s)
		r.done(p, b)
	}
}

// TestNodeTwoOffersOneAskLeft is one frame with two offers and one ask left under the IHAVE limits:
// the frame counts once, the first offer takes the last ask, and the second is recorded and held
// back. Swapping the offers swaps the outcome; two indices in one offer split the same way, in the
// order the draw gives.
func TestNodeTwoOffersOneAskLeft(t *testing.T) {
	const limit = 3
	cfg := Config{AskOnOffer: true, IHaveLimits: true, MaxIHaveMessages: 10, MaxIHaveLength: limit,
		Window: 200 * time.Millisecond, Heartbeat: 700 * time.Millisecond}
	g1, g2 := rigGroup(1), rigGroup(2)
	names := map[GroupID]string{g1: "g1", g2: "g2"}
	type held struct {
		g GroupID
		i uint32
	}
	for _, c := range []struct {
		name   string
		frame  []Have
		asked  string
		heldBk held
	}{
		{"in order", []Have{{Group: g1, Bits: bitsOf(0), Offer: true}, {Group: g2, Bits: bitsOf(0), Offer: true}},
			"ask:g1/0", held{g2, 0}},
		{"swapped", []Have{{Group: g2, Bits: bitsOf(0), Offer: true}, {Group: g1, Bits: bitsOf(0), Offer: true}},
			"ask:g2/0", held{g1, 0}},
		{"two in one", []Have{{Group: g1, Bits: bitsOf(0, 1), Offer: true}},
			"ask:g1/0", held{g1, 1}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "p")
			r.n.Known(r.now, g1)
			r.n.Known(r.now, g2)
			for range limit - 1 {
				r.n.ihave.Ask("p")
			}
			ms := make([]Message, len(c.frame))
			for k, h := range c.frame {
				ms[k] = h
			}
			r.frame("p", ms...)
			if f, a := r.n.ihave.frames["p"], r.n.ihave.asked["p"]; f != 1 || a != limit {
				t.Fatalf("IHAVE frames %d and asks %d, want 1 and %d", f, a, limit)
			}
			if got := r.n.heldBack.order; len(got) != 1 || got[0] != (chunkKey{c.heldBk.g, c.heldBk.i}) {
				t.Fatalf("held back %v, want %s/%d", got, names[c.heldBk.g], c.heldBk.i)
			}
			if !r.n.offers.Offered("p", c.heldBk.g, c.heldBk.i) {
				t.Fatalf("%s/%d not recorded as p's offer", names[c.heldBk.g], c.heldBk.i)
			}
			if got := r.drain("p", names); !slices.Equal(got, []string{c.asked}) {
				t.Fatalf("written %q, want one entry %q", got, c.asked)
			}
		})
	}
}

// TestNodeOwedJoin is a JOIN a full queue owes. N answers p's JOIN while p's queue is full: its own
// is sent, owed, and not sent again. While it is owed the link isn't joined, and p's WANT is ignored
// with no answer, no state and no fault; a GRAFT made meanwhile is owed behind it. When a place
// frees and the writer queues the JOIN, the link is joined, and the same WANT, before the JOIN's
// write report, is answered behind it. The report changes nothing, and the GRAFT follows in order.
func TestNodeOwedJoin(t *testing.T) {
	g := rigGroup(1)
	names := map[GroupID]string{g: "g"}
	q := NewQueue(2, nil)
	for k := range 2 {
		q.Push(Entry{ID: EntryID(100 + k), Lane: LaneNormal, Items: []EntryItem{filler(ItemID(100 + k))}})
	}
	params := RelationParams{M: 1, FLo: 2, FHi: 3, DOut: 2, DOutFast: 2, DOutMax: 3, Symmetric: true}
	cfg := Config{Duty: DutyForward, RelationParams: params, ForkDigest: [4]byte{1, 2, 3, 4}}
	r := newNodeRig(t, cfg, func() Queue { return q }, "p")
	r.n.cfg.Relations = true // the link came up before N ran its relations: its JOIN is an answer
	r.n.Known(r.now, g)
	r.n.hold(rigChunk(g, 0))

	theirs := Join{ObjectType: TypePayload, ForkDigest: cfg.ForkDigest, Interest: InterestAll, Duty: DutyForward, Colours: 1}
	r.frame("p", theirs)
	if l := r.n.rel.lookup("p", TypePayload); l == nil || l.sent == nil || l.recv == nil {
		t.Fatalf("relation link %+v: want ours sent and theirs received", l)
	}
	we := r.n.w.ends[r.n.ends["p"]]
	owed := func() string {
		var parts []string
		for _, it := range we.owedRelations {
			parts = append(parts, describe(Entry{Items: []EntryItem{it}}))
		}
		return strings.Join(parts, " ")
	}
	if got := owed(); got != "join" {
		t.Fatalf("owed %q, want our JOIN", got)
	}
	if r.n.joined("p", TypePayload) {
		t.Fatal("joined while our JOIN is owed")
	}
	ask := Want{Group: g, Bits: bitsOf(0)}
	r.frame("p", ask)
	if len(r.n.served) != 0 || len(r.events) != 0 {
		t.Fatalf("an ask on an unjoined link: served %v, events %v; want neither", r.n.served, r.events)
	}
	r.n.rel.sendRelation(r.n.relEnv(), "p", Graft{ObjectType: TypePayload, Direction: DirectionOut})
	if got := owed(); got != "join graft" {
		t.Fatalf("owed %q, want the GRAFT behind our JOIN", got)
	}

	b, ok := r.pop("p") // a place frees: the first filler goes
	if !ok || describe(b.Entry) != "offer:filler[0]" {
		t.Fatalf("first pop %q", describe(b.Entry))
	}
	r.done("p", b)
	join, ok := r.pop("p") // the writer queues the JOIN, urgent, and hands it out
	if !ok || describe(join.Entry) != "join" {
		t.Fatalf("second pop %q, want our JOIN", describe(join.Entry))
	}
	if !r.n.joined("p", TypePayload) {
		t.Fatal("not joined once our JOIN is queued")
	}
	r.frame("p", ask) // before the JOIN's write report
	if s := r.n.served.Of(g, "p"); s != 1 {
		t.Fatalf("answers to p for g %d, want 1", s)
	}
	r.done("p", join)
	if !r.n.joined("p", TypePayload) {
		t.Fatal("not joined after our JOIN's write report")
	}
	// The GRAFT stays owed while the queue is full, and is queued at the first pop with room, behind
	// the answer already there.
	if got := r.drain("p", names); !slices.Equal(got, []string{"offer:filler[0]", "g/0:answer", "graft"}) {
		t.Fatalf("then written %q, want the second filler, the answer and the GRAFT", got)
	}
	if got := owed(); got != "" {
		t.Fatalf("owed %q at the end, want nothing", got)
	}
}

// TestNodeFrameOrder is one frame of several messages, in this order on the wire: a holding of g/1,
// an ask of g/1, chunks 3 and 4 of g, and an offer of g/{3, 4, 6}. The chunks go first, each
// acknowledged as it fills; the offer then has 6 alone to ask; the ask is answered, though the
// holding names the index, because the holding is read last; and one response carries the answer
// with the ask riding on it.
func TestNodeFrameOrder(t *testing.T) {
	g := rigGroup(1)
	names := map[GroupID]string{g: "g"}
	r := newNodeRig(t, Config{AskOnOffer: true, Window: 200 * time.Millisecond}, func() Queue { return NewQueue(8, nil) }, "p")
	r.n.Known(r.now, g)
	r.n.hold(rigChunk(g, 1))
	r.frame("p", Have{Group: g, Bits: bitsOf(1)}, Want{Group: g, Bits: bitsOf(1)}, rigChunk(g, 3), rigChunk(g, 4),
		Have{Group: g, Bits: bitsOf(3, 4, 6), Offer: true})
	if got := heldBy(r.n.mine, g); !slices.Equal(got, []uint32{1, 3, 4}) {
		t.Fatalf("held %v, want 1, 3 and 4", got)
	}
	if f := r.n.ihave.frames["p"]; f != 1 {
		t.Fatalf("IHAVE frames %d, want 1", f)
	}
	if e := r.n.peers.Of("p", g); e == nil || !e.Bits.Has(1) {
		t.Fatalf("p's holding %+v, want g/1", e)
	}
	if len(r.events) != 0 {
		t.Fatalf("events %v, want none", r.events)
	}
	want := []string{"have:g[1 3]", "have:g[1 3 4]", "g/1:answer ask:g/6"}
	if got := r.drain("p", names); !slices.Equal(got, want) {
		t.Fatalf("written %q, want %q", got, want)
	}
}

// TestNodeHeartbeatKeepsRelations: with its own relations, the node's heartbeat runs the relations'
// upkeep (seacast.md §4.8's on_heartbeat, maintain_relations), so the node grafts with no host
// heartbeat and no test calling the upkeep. Its JOIN goes at the link's coming up; the peer's JOIN
// makes the link joined; the first heartbeat, at the next whole Heartbeat, grafts the peer, the
// node being below its floor; and the heartbeat stays armed while a link is up.
func TestNodeHeartbeatKeepsRelations(t *testing.T) {
	params := RelationParams{M: 1, FLo: 2, FHi: 3, DOut: 2, DOutFast: 2, DOutMax: 3, Symmetric: true}
	cfg := Config{Duty: DutyForward, Relations: true, RelationParams: params, ForkDigest: [4]byte{1, 2, 3, 4},
		Heartbeat: 700 * time.Millisecond}
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(64, nil) }, "p")
	names := map[GroupID]string{}
	if got := r.drain("p", names); !slices.Equal(got, []string{"join"}) {
		t.Fatalf("at the link's coming up, written %q; want our JOIN", got)
	}
	r.frame("p", Join{ObjectType: TypePayload, ForkDigest: cfg.ForkDigest, Interest: InterestAll, Duty: DutyForward, Colours: 1})
	if got := r.drain("p", names); len(got) != 0 {
		t.Fatalf("at the peer's JOIN, written %q; want nothing before the heartbeat", got)
	}
	r.advance(700 * time.Millisecond)
	if got := r.drain("p", names); !slices.Equal(got, []string{"graft"}) {
		t.Fatalf("after one heartbeat, written %q; want a GRAFT", got)
	}
	if _, ok := r.n.Deadline(); !ok {
		t.Fatal("no heartbeat armed while the link is up")
	}
}
