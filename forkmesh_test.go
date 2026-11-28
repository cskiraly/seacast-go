package seacast

import (
	"maps"
	"slices"
	"strings"
	"testing"
)

// The host's mesh, replayed from the recorded binding's traces and against the known answers: a host
// that keeps the relations, as gossipsub's router keeps its mesh, and the subscriptions it commits.

// meshHost is a host that keeps one topic's mesh and its subscribed peers (its own table, which the
// node is told of through Subscribed). Its source pool is the mesh, or the subscribed peers while the
// mesh is empty, as gossipsub's fanout; its gossip goes to the subscribed peers outside the mesh.
type meshHost struct {
	*nodeRig
	topic      Topic
	mesh, subs map[string]bool
}

func newMeshHost(r *nodeRig) *meshHost {
	return &meshHost{nodeRig: r, topic: "t", mesh: map[string]bool{}, subs: map[string]bool{}}
}

func (h *meshHost) Scope(GroupID) []string { return slices.Sorted(maps.Keys(h.mesh)) }
func (h *meshHost) Pool(q PushQuery) []string {
	if len(h.mesh) == 0 && q.Source {
		return slices.Sorted(maps.Keys(h.subs))
	}
	return slices.Sorted(maps.Keys(h.mesh))
}
func (h *meshHost) Eligible(TypeID) []string {
	var out []string
	for _, p := range slices.Sorted(maps.Keys(h.subs)) {
		if !h.mesh[p] {
			out = append(out, p)
		}
	}
	return out
}

// subscribe is p's subscription to the host's topic, ALL and FORWARD, in its table and reported.
func (h *meshHost) subscribe(p string, on bool) {
	if on {
		h.subs[p] = true
	} else {
		delete(h.subs, p)
	}
	h.n.Subscribed(h.now, Link{end: h.n.ends[p]}, Subscription{Topic: h.topic, On: on,
		Join: Join{ObjectType: TypePayload, Interest: InterestAll, Duty: DutyForward}})
}

// TestForkTraceIncomingClose: B subscribes to S's topic and is in S's mesh. S's incoming stream from
// B closes alone: the host clears B's subscriptions and reports it, and B stays in the mesh, with its
// queue. A publish then sends B the holding, which goes to the mesh (the suppression scope: B may
// still push to S), and not the chunk, which goes to the peers whose subscription takes it. The
// recorded binding did the same. In the control B stays subscribed, and the chunk goes to it.
func TestForkTraceIncomingClose(t *testing.T) {
	for _, closed := range []bool{true, false} {
		var h *meshHost
		cfg := Config{RNode: 2}
		r := newFTRigWith(t, cfg, func(nr *nodeRig) Host { h = newMeshHost(nr); return h }, nil, "B", 8)
		h.subscribe("B", true)
		h.mesh["B"] = true
		r.n.RelationOpened(r.now, Link{end: r.n.ends["B"]}, RelationKey{Topic: "t"}, OpenJoined)
		state := func(when string) {
			_, sub := r.n.subs["B"]["t"]
			we := r.n.w.ends[r.n.ends["B"]]
			r.rec.line("%s: B subscribed to t %v, in the mesh %v, queue %v", when, sub, h.mesh["B"], we != nil && we.q != nil)
		}
		r.rec.mark("the case: S's incoming stream from B closes alone")
		state("before")
		if closed {
			h.subscribe("B", false)
		}
		state("after")
		r.rec.mark("S publishes chunk 0 of the group")
		g := rigGroup(1)
		r.n.Publish(r.now, PublishInput{Shards: []Chunk{rigChunk(g, 0)}})
		r.run()
		state("at the end")
		if closed {
			ftCheck(t, "incoming-close", r.rec)
			continue
		}
		if e := r.n.pushed.Of("B", g); e == nil || !e.Bits.Has(0) {
			t.Errorf("control: B, subscribed and in the mesh, was not pushed chunk 0:\n  %s",
				strings.Join(r.rec.lines, "\n  "))
		}
	}
}

// TestNodeHostMeshRelation: N links p and q, both subscribed to the topic. The host's mesh opens a
// relation with p at its heartbeat's GRAFT: N is told once, keeps no relation of its own and writes
// nothing for it. From then on, a chunk N forwards is pushed to p, and N's holding goes to p, which is
// in its suppression scope. When the host's mesh drops p, with no word to N, the next chunk goes to p
// neither as a push nor as a holding: N reads the mesh and mirrors none of it. The answer to a GRAFT
// and the backoff after a PRUNE are the host's.
func TestNodeHostMeshRelation(t *testing.T) {
	var h *meshHost
	cfg := Config{RNode: 2, Duty: DutyForward}
	r := newNodeRigWith(t, cfg, func(nr *nodeRig) Host { h = newMeshHost(nr); return h },
		func() Queue { return NewQueue(16, nil) }, "p", "q")
	opened := 0
	r.n.hooks.rule = func(nr nodeRule) {
		if nr == nrRelationOpened {
			opened++
		}
	}
	h.subscribe("p", true)
	h.subscribe("q", true)
	g := rigGroup(1)
	r.n.Known(r.now, g)
	names := map[GroupID]string{g: "g"}
	deliver := func(i uint32) []string {
		r.frame("q", rigChunk(g, i))
		r.drain("q", names)
		return r.drain("p", names)
	}

	if w := deliver(0); len(w) != 0 {
		t.Fatalf("before the relation, written to p: %q, want nothing", w)
	}
	h.mesh["p"] = true
	r.n.RelationOpened(r.now, Link{end: r.n.ends["p"]}, RelationKey{Topic: "t"}, OpenHeartbeat)
	if w := r.drain("p", names); len(w) != 0 {
		t.Fatalf("at the open, written to p: %q, want nothing", w)
	}
	if opened != 1 {
		t.Fatalf("the open reported %d times, want once", opened)
	}
	if r.n.rel.Joined("p", TypePayload) || len(r.n.rel.InPushers(TypePayload, 0, 0)) > 0 ||
		len(r.n.rel.OutPushees(TypePayload, 0, 0)) > 0 {
		t.Fatal("the node keeps a relation of its own on a host mesh")
	}
	if w := deliver(1); !slices.Contains(w, "g/1") || !slices.ContainsFunc(w, func(s string) bool {
		return strings.HasPrefix(s, "have:g")
	}) {
		t.Fatalf("in the relation, written to p: %q, want the push of chunk 1 and N's holding", w)
	}
	delete(h.mesh, "p")
	if w := deliver(2); len(w) != 0 {
		t.Fatalf("after the host's mesh dropped p, written to p: %q, want nothing", w)
	}
}

// TestForkTraceFrameSubGraftHolding: one RPC from B carries its subscription to S's topic, chunk 1 of
// a group S published chunk 0 of (so S is its paced source, and its holding names what is
// acknowledged), a GRAFT and B's holding of chunks 0 and 1. The host takes them in its order: the
// subscription first, then the chunk through its pipeline (no validator: delivered at once), then the
// frame's GRAFT, which the host's mesh accepts in silence, then the holding. Chunk 1's delivery sends
// B nothing, since S's holding acknowledges no chunk yet. B's holding acknowledges chunk 0, and S
// sends its holding, now {0}, to the topic's mesh, which B joined with its GRAFT. The fixture puts B
// in the mesh itself, and with JoinPush off the committed GRAFT changes nothing the node records:
// the scene checks the stages' order. The join push at a committed GRAFT is TestNodeHostMeshJoinPush's.
func TestForkTraceFrameSubGraftHolding(t *testing.T) {
	var h *meshHost
	cfg := Config{Paced: true, RNode: 2}
	r := newFTRigWith(t, cfg, func(nr *nodeRig) Host { h = newMeshHost(nr); return h }, nil, "B", 8)
	h.topic = "seg/col/1"
	r.rec.detail = true
	g := rigGroup(1)
	r.n.Publish(r.now, PublishInput{Shards: []Chunk{rigChunk(g, 0)}})
	r.run()
	r.rec.lines = nil // the publish is the scene's setting
	c := rigChunk(g, 1)
	holding := Have{Group: g, Bits: bitsOf(0, 1)}
	r.rec.mark("the case: B's subscription, chunk 1, GRAFT and holding {0 1} of the group on seg/col/1, in one RPC")
	r.rec.line("before: B in S's mesh on seg/col/1 %v", h.mesh["B"])
	r.rec.line("recv sub:+seg/col/1 msg:%s graft:1 %s", r.rec.role(c), r.rec.have(holding))
	r.rec.wire4 = true
	end := r.n.ends["B"]
	fr := r.n.Begin(r.now, end)
	h.subscribe("B", true)
	if adm, a := r.n.Admit(r.now, end, c, r.ChunkID(c)); adm == AdmitContinue && r.n.PreDeliver(r.now, a, c) {
		r.rec.line("deliver msg:%s on seg/col/1", r.rec.role(c))
		r.n.Delivered(r.now, a, c)
	}
	h.mesh["B"] = true
	r.rec.line("mesh: graft on seg/col/1")
	fr.Relations([]RelationChange{{Key: RelationKey{Topic: h.topic}, Message: Graft{ObjectType: TypePayload},
		Committed: true}})
	fr.Holdings([]Have{holding})
	fr.End(HostParts{})
	held := r.n.peers.Of("B", g)
	r.rec.line("after the RPC: B subscribed %v, in S's mesh %v; S's record of B's holding: 0 %v, 1 %v",
		h.subs["B"], h.mesh["B"], held != nil && held.Bits.Has(0), held != nil && held.Bits.Has(1))
	r.run()
	ftCheck(t, "frame-sub-graft-holding", r.rec,
		ftDiff{At: 5, With: []string{"admit idontwant:[have4:G1{0 1}]"}, Insert: true, Why: partPublished},
		ftDiff{At: 7, With: []string{"written idontwant:[have4:G1{0 1}]"}, Insert: true, Why: partPublished})
}

// partPublished is why S's holding grows to {0 1}: the scene's source published one chunk of its
// group, and B's holding names chunk 1 too. origin_acked acknowledges any index of a group the node
// publishes, so chunk 1 joins S's holding, which goes to the mesh. The recorded binding acknowledged
// it too but sent nothing for it, for want of an id of its own for chunk 1.
const partPublished = "the source published part of its group"

// TestNodeHostMeshJoinPush: with JoinPush, a relation the host's mesh opens runs join_push. N stores
// chunks 0 to 2 of g; p holds chunk 1 and was pushed chunk 2. When the heartbeat's GRAFT opens the
// relation with p, p is offered chunk 0 alone (announce: less what it holds or was pushed). A GRAFT
// from q in a frame, which the mesh committed, offers q all three. Without JoinPush neither writes
// anything.
func TestNodeHostMeshJoinPush(t *testing.T) {
	for _, on := range []bool{true, false} {
		var h *meshHost
		r := newNodeRigWith(t, Config{JoinPush: on}, func(nr *nodeRig) Host { h = newMeshHost(nr); return h },
			func() Queue { return NewQueue(16, nil) }, "p", "q")
		h.subscribe("p", true)
		h.subscribe("q", true)
		g := rigGroup(1)
		names := map[GroupID]string{g: "g"}
		for i := range uint32(3) {
			r.n.hold(rigChunk(g, i))
		}
		r.frame("p", Have{Group: g, Bits: bitsOf(1)})
		e, _ := r.n.pushed.Entry("p", g)
		e.Bits.Set(2)
		r.drain("p", names)
		r.drain("q", names)
		h.mesh["p"] = true
		r.n.RelationOpened(r.now, Link{end: r.n.ends["p"]}, RelationKey{Topic: h.topic, Type: TypePayload}, OpenHeartbeat)
		atOpen := r.drain("p", names)
		h.mesh["q"] = true
		fr := r.n.Begin(r.now, r.n.ends["q"])
		fr.Relations([]RelationChange{{Key: RelationKey{Topic: h.topic, Type: TypePayload},
			Message: Graft{ObjectType: TypePayload}, Committed: true}})
		fr.End(HostParts{})
		atGraft := r.drain("q", names)
		switch {
		case on && (!slices.Equal(atOpen, []string{"offer:g[0]"}) || !slices.Equal(atGraft, []string{"offer:g[0 1 2]"})):
			t.Fatalf("with JoinPush: written to p at the open %q, want the offer of chunk 0; to q at its GRAFT %q, "+
				"want the offer of 0 to 2", atOpen, atGraft)
		case !on && (len(atOpen) != 0 || len(atGraft) != 0):
			t.Fatalf("without JoinPush: written to p at the open %q, to q at its GRAFT %q, want nothing", atOpen, atGraft)
		}
	}
}
