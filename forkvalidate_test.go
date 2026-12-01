package seacast

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

// The host's chunk path, replayed from the recorded binding's traces: a host that runs its own seen
// cache, validation and delivery, as gossipsub's router does, and gives the node its word at each
// step (Admit, Duplicate, Validated, PreDeliver, Delivered).

// ftPipe is the recorded binding's pipeline for one topic. Its seen cache marks an id before
// validation, as stock gossipsub does. Its validator holds each message until the scene gives a
// verdict, and holds at most limit at a time (0: no limit); a message beyond it is throttled, and its
// id forgotten (ObservedThrottled), where the recorded binding kept it.
type ftPipe struct {
	r     *ftRig
	topic Topic
	limit int
	seen  map[string]bool
	held  []ftHeld
	// delivered is the ids delivered to the application.
	delivered map[string]bool
	// counts are the node's rules applied, by the recorded binding's counter names.
	counts map[string]int
}

type ftHeld struct {
	a Attempt[string]
	c Chunk
}

func newFTPipe(r *ftRig, limit int) *ftPipe {
	p := &ftPipe{r: r, topic: "seg/col/0", limit: limit, seen: map[string]bool{}, delivered: map[string]bool{},
		counts: map[string]int{}}
	names := map[nodeRule]string{nrDelivered: "accepted", nrRejected: "rejected", nrIgnored: "ignored",
		nrExpiredDropped: "expired-dropped", nrDupUnacked: "dup-unacked", nrDupAcked: "dup-acked",
		nrKept: "pending", nrTied: "tied", nrReleased: "released", nrThrottled: "throttled"}
	r.n.hooks.rule = func(nr nodeRule) {
		if s, ok := names[nr]; ok {
			p.counts[s]++
		}
	}
	r.rec.wire4 = true
	return p
}

// note renders the counters named.
func (p *ftPipe) note(when string, names ...string) {
	parts := make([]string, len(names))
	for k, s := range names {
		parts[k] = fmt.Sprintf("%s %d", s, p.counts[s])
	}
	p.r.rec.line("%s: %s", when, strings.Join(parts, ", "))
}

func (p *ftPipe) msg(c Chunk) string { return fmt.Sprintf("msg:%s on %s", p.r.rec.role(c), p.topic) }

// recv is chunk c from peer on the pipeline: the node's admission, the host's seen check (a
// duplicate goes to the node's Duplicate), then validation, held or throttled. The sends it makes
// are written before it returns.
func (p *ftPipe) recv(peer string, c Chunk) {
	r := p.r
	r.rec.line("chunk %d from %s handed to S", c.Index, peer)
	id := r.ChunkID(c)
	adm, a := r.n.Admit(r.now, r.n.ends[peer], c, id)
	switch {
	case adm != AdmitContinue:
	case p.seen[id]:
		r.rec.line("duplicate %s", p.msg(c))
		r.n.Duplicate(r.now, a, c)
	default:
		p.seen[id] = true
		r.rec.line("validate %s", p.msg(c))
		if p.limit > 0 && len(p.held) >= p.limit {
			r.rec.line("reject (validation throttled) %s", p.msg(c))
			delete(p.seen, id)
			r.n.Validated(r.now, a, c, ObservedThrottled)
			break
		}
		p.held = append(p.held, ftHeld{a, c})
		r.rec.line("validation of msg:%s held", r.rec.role(c))
	}
	p.flush()
}

// flush gives the node the writer's reports and writes what is queued to the rig's peer, while its
// link is up.
func (p *ftPipe) flush() {
	p.r.written()
	if _, up := p.r.n.ends[p.r.peer]; up {
		p.r.run()
	}
}

// give is the verdict v on the first message held: an accept passes the host's second admission
// (PreDeliver) and is delivered, or ends as an ignore; a reject fails.
func (p *ftPipe) give(v ObservedVerdict) {
	r := p.r
	h := p.held[0]
	p.held = p.held[1:]
	r.rec.line("verdict given: %s", map[ObservedVerdict]string{ObservedAccept: "accept", ObservedReject: "reject"}[v])
	r.n.Validated(r.now, h.a, h.c, v)
	switch v {
	case ObservedAccept:
		if !r.n.PreDeliver(r.now, h.a, h.c) {
			r.rec.line("reject (validation ignored) %s", p.msg(h.c))
			break
		}
		r.rec.line("deliver %s", p.msg(h.c))
		p.delivered[r.ChunkID(h.c)] = true
		r.n.Delivered(r.now, h.a, h.c)
	case ObservedReject:
		r.rec.line("reject (validation failed) %s", p.msg(h.c))
	}
	p.flush()
}

// rejected says whether the node marked id rejected: seen, and no chunk stored under it.
func (r *ftRig) rejected(id string) bool {
	rec, ok := r.n.ids[id]
	return ok && !rec.stored
}

// TestForkTraceValidateLate: B's chunk 0 of a live group is held in S's validation. Then B
// disconnects, or the group expires, and the verdict comes. A late accept fills the chunk where its
// group is live, and ends as an ignore where the group expired; a late reject marks the id either way.
func TestForkTraceValidateLate(t *testing.T) {
	for _, c := range []struct {
		name               string
		disconnect, expire bool
		verdict            ObservedVerdict
	}{
		{"validate-disconnect-accept", true, false, ObservedAccept},
		{"validate-disconnect-reject", true, false, ObservedReject},
		{"validate-expired-accept", false, true, ObservedAccept},
		{"validate-expired-reject", false, true, ObservedReject},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newFTRig(t, Config{}, "B", 8)
			r.rec.detail = true
			p := newFTPipe(r, 0)
			g := rigGroup(1)
			r.n.Known(r.now, g)
			ch := rigChunk(g, 0)
			p.recv("B", ch)
			if c.disconnect {
				r.n.LinkDown(r.now, Link{end: r.n.ends["B"]})
				r.rec.line("B disconnected: S has no queue to B")
			}
			if c.expire {
				r.n.Expire(r.now, g)
				r.rec.line("the group expired")
			}
			p.give(c.verdict)
			r.rec.line("S holds chunk 0 %v; its id marked rejected %v", r.n.mine.Held(g, 0), r.rejected(r.ChunkID(ch)))
			p.note("after", "accepted", "rejected", "ignored", "expired-dropped")
			ftCheck(t, c.name, r.rec)
		})
	}
}

// TestForkTraceValidateDuplicate: B's chunk 0 is held in S's validation, and another copy comes
// from B meanwhile: a duplicate, not acknowledged. After the accept, S sends B its holding once, and
// a third copy is a duplicate acknowledged with the holding.
func TestForkTraceValidateDuplicate(t *testing.T) {
	r := newFTRig(t, Config{}, "B", 8)
	r.rec.detail = true
	p := newFTPipe(r, 0)
	g := rigGroup(1)
	r.n.Known(r.now, g)
	ch := rigChunk(g, 0)
	p.recv("B", ch)
	p.recv("B", ch)
	p.note("after the second copy", "dup-unacked", "dup-acked")
	p.give(ObservedAccept)
	p.recv("B", ch)
	p.note("after the third copy", "accepted", "dup-unacked", "dup-acked")
	ftCheck(t, "validate-seen-duplicate", r.rec)
}

// TestForkTraceValidateThrottle: S's validator takes one message at a time. B's chunk 0 is held,
// and chunk 1 comes meanwhile: it is throttled. After chunk 0's accept, chunk 1 comes again. The
// recorded binding kept the throttled id in its seen cache: the second copy was a duplicate, not
// acknowledged, and S never held chunk 1. The host forgets it here, so the second copy is validated
// and fills the chunk.
func TestForkTraceValidateThrottle(t *testing.T) {
	r := newFTRig(t, Config{}, "B", 8)
	r.rec.detail = true
	p := newFTPipe(r, 1)
	g := rigGroup(1)
	r.n.Known(r.now, g)
	p.recv("B", rigChunk(g, 0))
	p.recv("B", rigChunk(g, 1))
	p.give(ObservedAccept)
	p.recv("B", rigChunk(g, 1))
	p.give(ObservedAccept)
	r.rec.line("S holds chunk 0 %v, chunk 1 %v", r.n.mine.Held(g, 0), r.n.mine.Held(g, 1))
	p.note("after", "accepted", "ignored", "dup-unacked", "dup-acked")
	ftCheck(t, "validate-throttled", r.rec,
		ftDiff{At: 11, With: []string{"validate msg:b on seg/col/0", "validation of msg:b held", "verdict given: accept",
			"deliver msg:b on seg/col/0", "admit idontwant:[have4:G1{0 1}]", "written idontwant:[have4:G1{0 1}]"},
			Why: throttledForgotten},
		ftDiff{At: 12, With: []string{"S holds chunk 0 true, chunk 1 true"}, Why: throttledForgotten},
		ftDiff{At: 13, With: []string{"after: accepted 2, ignored 0, dup-unacked 0, dup-acked 0"}, Why: throttledForgotten})
}

// throttledForgotten is why a throttled chunk's later copy is validated: the host forgets the
// throttled id (ObservedThrottled). The recorded binding kept it in its seen cache, and dropped every
// later copy as a duplicate.
const throttledForgotten = "the host forgets a throttled id"

// hostAnswers is the host's verdicts that keep nothing of a copy and take it as its sender's answer.
var hostAnswers = []struct {
	name string
	v    ObservedVerdict
}{{"throttled", ObservedThrottled}, {"ignored", ObservedIgnore}}

// TestNodeThrottledAnswerAskedAgain: B answers S's ask of chunk 1, and S's validation throttles the
// copy, or ignores it. B kept its promise: it is not parked, and the retry asks it again once the
// ask's window has passed. Its second copy is validated and fills the chunk.
func TestNodeThrottledAnswerAskedAgain(t *testing.T) {
	for _, hv := range hostAnswers {
		t.Run(hv.name, func(t *testing.T) {
			v := hv.v
			g := rigGroup(1)
			cfg := askRigCfg()
			cfg.ParkTTL = 10 * time.Second
			r := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "B")
			r.n.Known(r.now, g)
			r.frame("B", Have{Group: g, Bits: bitsOf(1), Offer: true})
			ask := "ask:" + string(g) + "/1"
			if got := r.drain("B", nil); !slices.Equal(got, []string{ask}) {
				t.Fatalf("written to B: %q, want the ask", got)
			}
			c := rigChunk(g, 1)
			copyOf := func() Attempt[string] {
				t.Helper()
				adm, a := r.n.Admit(r.now, r.n.ends["B"], c, r.ChunkID(c))
				if adm != AdmitContinue {
					t.Fatalf("B's copy admitted %v, want the host's pipeline to go on", adm)
				}
				return a
			}
			r.n.Validated(r.now, copyOf(), c, v)
			r.written()
			if r.n.promises.Promised("B", g, 1) {
				t.Fatalf("B's promise of chunk 1 is still open after S's validation %s its copy", hv.name)
			}
			r.advance(2 * cfg.Promise)
			if r.n.promises.Parked("B", g, r.now) {
				t.Fatalf("B is parked for a copy S's validation %s", hv.name)
			}
			if got := r.drain("B", nil); !slices.Equal(got, []string{ask}) {
				t.Fatalf("written to B past the window: %q, want the ask again", got)
			}
			a := copyOf()
			r.n.Validated(r.now, a, c, ObservedAccept)
			if !r.n.PreDeliver(r.now, a, c) {
				t.Fatal("B's second copy failed the second admission")
			}
			r.n.Delivered(r.now, a, c)
			if !r.n.mine.Held(g, 1) {
				t.Fatal("S does not hold chunk 1 after B's second copy")
			}
		})
	}
}

// TestNodeVerdictOfEarlierLifetime: B's copy of chunk 1 of h, a group its type can't place, is in
// S's validation when the window passes h's slot: h expires and its tombstone goes. B offers chunk 1
// again, h comes back under a new lifetime, and S asks B for it. A throttle or an ignore verdict on
// the first lifetime's copy then comes: it leaves the new ask's promise open.
func TestNodeVerdictOfEarlierLifetime(t *testing.T) {
	for _, hv := range hostAnswers {
		t.Run(hv.name, func(t *testing.T) {
			v := hv.v
			h := rigGroup(2)
			cfg := askRigCfg()
			cfg.LiveWindow = 2
			r := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "B")
			r.n.AdvanceSlot(r.now, 10)
			r.frame("B", Have{Group: h, Bits: bitsOf(1), Offer: true})
			r.drain("B", nil)
			c := rigChunk(h, 1)
			adm, a := r.n.Admit(r.now, r.n.ends["B"], c, r.ChunkID(c))
			if adm != AdmitContinue {
				t.Fatalf("B's copy admitted %v, want the host's pipeline to go on", adm)
			}
			r.written()
			r.n.AdvanceSlot(r.now, 12)
			if r.n.expired[h] || r.n.regSlot[h] != 0 {
				t.Fatalf("h's tombstone %v, its slot %d: the window has not passed it", r.n.expired[h], r.n.regSlot[h])
			}
			r.advance(cfg.Window)
			r.frame("B", Have{Group: h, Bits: bitsOf(1), Offer: true})
			if got := r.drain("B", nil); !slices.Equal(got, []string{"ask:" + string(h) + "/1"}) {
				t.Fatalf("written to B in h's new lifetime: %q, want the ask", got)
			}
			if !r.n.promises.Promised("B", h, 1) {
				t.Fatal("the new ask opened no promise")
			}
			r.n.Validated(r.now, a, c, v)
			if !r.n.promises.Promised("B", h, 1) {
				t.Fatalf("S's validation %s the first lifetime's copy, and that closed the new lifetime's promise", hv.name)
			}
		})
	}
}

// TestNodeThrottledBeforeWriteReport: B answers S's ask of chunk 1 before S takes the ask's write
// report, and S's validation throttles the copy. The report then opens no promise, so B is not
// parked when the promise would fall due.
func TestNodeThrottledBeforeWriteReport(t *testing.T) {
	g := rigGroup(1)
	cfg := askRigCfg()
	cfg.ParkTTL = 10 * time.Second
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "B")
	r.n.Known(r.now, g)
	r.frame("B", Have{Group: g, Bits: bitsOf(1), Offer: true})
	b, ok := r.pop("B")
	if !ok || describe(b.Entry) != "ask:"+string(g)+"/1" {
		t.Fatalf("the batch for B: %v %q, want the ask", ok, describe(b.Entry))
	}
	b, mode := r.n.w.Finalize(r.refs["B"], b)
	if mode == WriteBytes {
		r.n.w.Done(r.refs["B"], b, WriteOK, r.now)
	}
	c := rigChunk(g, 1)
	adm, a := r.n.Admit(r.now, r.n.ends["B"], c, r.ChunkID(c))
	if adm != AdmitContinue {
		t.Fatalf("B's copy admitted %v, want the host's pipeline to go on", adm)
	}
	r.n.Validated(r.now, a, c, ObservedThrottled)
	r.written() // the ask's write report, taken after the verdict
	if r.n.promises.Promised("B", g, 1) {
		t.Fatal("the ask's write report opened B's promise after S's validation throttled B's answer")
	}
	r.advance(2 * cfg.Promise)
	if r.n.promises.Parked("B", g, r.now) {
		t.Fatal("B is parked for an answer S's validation throttled")
	}
}

// TestNodeThrottledOldConnection: B's copy of chunk 1 is still in S's validation when B's
// connection closes. B reconnects, offers chunk 1 again and is asked for it. The throttle verdict on
// the old connection's copy then comes: it leaves the new ask's promise open.
func TestNodeThrottledOldConnection(t *testing.T) {
	g := rigGroup(1)
	cfg := askRigCfg()
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(8, nil) }, "B")
	r.n.Known(r.now, g)
	r.frame("B", Have{Group: g, Bits: bitsOf(1), Offer: true})
	r.drain("B", nil)
	c := rigChunk(g, 1)
	adm, a := r.n.Admit(r.now, r.n.ends["B"], c, r.ChunkID(c))
	if adm != AdmitContinue {
		t.Fatalf("B's copy admitted %v, want the host's pipeline to go on", adm)
	}
	r.n.LinkDown(r.now, Link{end: r.n.ends["B"]})
	r.written()
	r.refs["B"] = r.n.AttachQueue(r.now, r.n.LinkUp(r.now, "B", ConnUnknown, nil).End(), NewQueue(8, nil))
	r.advance(cfg.Window)
	r.frame("B", Have{Group: g, Bits: bitsOf(1), Offer: true})
	if got := r.drain("B", nil); !slices.Equal(got, []string{"ask:" + string(g) + "/1"}) {
		t.Fatalf("written to B on its new connection: %q, want the ask", got)
	}
	if !r.n.promises.Promised("B", g, 1) {
		t.Fatal("the new ask opened no promise")
	}
	r.n.Validated(r.now, a, c, ObservedThrottled)
	if !r.n.promises.Promised("B", g, 1) {
		t.Fatal("a throttle verdict on the old connection's copy closed the new connection's promise")
	}
}

// TestNodeExpireUnpushes: a push of a group that expires while it is queued is no longer the node's
// push to the peer, in the node's record or the writer's (seacast-lite.md §8.1).
func TestNodeExpireUnpushes(t *testing.T) {
	g := rigGroup(1)
	r := newNodeRig(t, Config{}, func() Queue { return NewQueue(8, nil) }, "p")
	r.n.Known(r.now, g)
	r.n.push("p", rigChunk(g, 1))
	r.n.Expire(r.now, g)
	if e := r.n.pushed.Of("p", g); e != nil && e.Bits.Has(1) {
		t.Fatal("the node still records the push of an expired group")
	}
	if r.n.w.pushedTo(r.n.ends["p"], g, 1) {
		t.Fatal("the writer still records the push of an expired group")
	}
}

// dropStore records the groups a node drops from the host's store.
type dropStore struct {
	twinStore
	dropped []GroupID
}

func (s *dropStore) Drop(g GroupID) { s.dropped = append(s.dropped, g) }

// TestNodeExpireDropsStore: an expired group's chunks go from the host's store too, as from the
// node's own (seacast-lite.md §8.1).
func TestNodeExpireDropsStore(t *testing.T) {
	g := rigGroup(1)
	r := newNodeRig(t, Config{}, func() Queue { return NewQueue(8, nil) }, "p")
	s := &dropStore{twinStore: twinStore{{g, 0}: rigChunk(g, 0)}}
	r.n.store = s
	r.n.Known(r.now, g)
	r.n.Expire(r.now, g)
	if len(s.dropped) != 1 || s.dropped[0] != g {
		t.Fatalf("the host's store dropped %v, want the expired group", s.dropped)
	}
}

// TestForkTraceKeptResumed: the gate of B's column group G1 is shut. B's chunk 0 is kept and B tied,
// and B's offer of chunk 1 waits for the gate. When the header validates, the kept copy comes back
// to the host, which resumes it (no validator: delivered at once). The gate's finish then releases
// B, and the ledger asks B for chunk 1, after the holding the delivery queued.
func TestForkTraceKeptResumed(t *testing.T) {
	cfg := askRigCfg()
	cfg.Duty, cfg.ForkDigest, cfg.PendingPerPeer = DutyForward, [4]byte{1, 2, 3, 4}, 4
	cfg.RelationParams = RelationParams{M: 1, FLo: 2, FHi: 3, DOut: 2, DOutFast: 2, DOutMax: 3, Symmetric: true}
	r := newFTRig(t, cfg, "B", 8)
	r.n.cfg.Relations = true
	r.count, r.types, r.gateShut = 4, []TypeID{TypeColumn}, true
	r.frame("B", Join{ObjectType: TypeColumn, ForkDigest: cfg.ForkDigest, Interest: InterestAll, Duty: DutyForward,
		Colours: 1})
	r.run()
	r.rec.lines = nil // the JOINs are the scene's setting, not its case
	r.rec.detail = true
	p := newFTPipe(r, 0)
	root := [32]byte{1}
	g := NewGroupID(TypeColumn, root, 0)
	p.recv("B", cell(g, 0, nil))
	p.note("after chunk 0", "pending", "tied")
	r.rec.line("B's offer of chunk 1 handed to S")
	r.frame("B", Have{Group: g, Bits: bitsOf(1), Offer: true})
	p.note("before the header", "pending", "tied")
	r.gateShut = false
	work := r.n.HeaderValidated(r.now, root)
	for _, k := range work.Copies { // the host's pipeline after Admit: no validator, so delivered at once
		if r.n.PreDeliver(r.now, k.Attempt, k.Chunk) {
			r.rec.line("deliver %s", p.msg(k.Chunk))
			r.n.Delivered(r.now, k.Attempt, k.Chunk)
		}
	}
	r.n.FinishGate(r.now, work.Token)
	p.flush()
	r.rec.line("S holds chunk 0 %v", r.n.mine.Held(g, 0))
	p.note("after", "pending", "released", "accepted")
	ftCheck(t, "kept-resumed", r.rec)
}

// TestNodeExpireDropsWaits: a copy kept for its gate, and its sender's tie, go when the group
// expires (drop_stale_waits, seacast-lite.md §4.2), so the gate's opening after has none to resume.
func TestNodeExpireDropsWaits(t *testing.T) {
	g := rigGroup(1)
	r := newNodeRig(t, Config{PendingPerPeer: 4}, func() Queue { return NewQueue(8, nil) }, "p")
	r.gateShut = true
	r.n.Known(r.now, g)
	c := rigChunk(g, 0)
	if adm, _ := r.n.Admit(r.now, r.n.ends["p"], c, r.ChunkID(c)); adm != AdmitKept {
		t.Fatalf("the copy with its gate shut: %v, want kept", adm)
	}
	r.n.Expire(r.now, g)
	if r.n.pending.Has(r.ChunkID(c)) || r.n.ties.Tied("p", g, 0) || len(r.n.kept) != 0 {
		t.Fatalf("after expiry: kept %v, tied %v, attempts %d", r.n.pending.Has(r.ChunkID(c)), r.n.ties.Tied("p", g, 0),
			len(r.n.kept))
	}
	r.gateShut = false
	if work := r.n.BlockInstalled(r.now, g.Key(), g); len(work.Copies) != 0 || work.Token != (GateToken{}) {
		t.Fatalf("the gate's opening after expiry: %+v", work)
	}
}

// TestNodeLateAttemptAfterExpiry: a chunk's attempt began before its group expired, and its delivery
// comes after, with the group known again by then. Nothing happens: no mark of the id, no fill, no
// acknowledgement and no forward; the group of the new lifetime is untouched. The attempt's token
// stops the delivery before it counts; the tombstone would stop its fill too.
func TestNodeLateAttemptAfterExpiry(t *testing.T) {
	g := rigGroup(1)
	r := newNodeRig(t, Config{}, func() Queue { return NewQueue(8, nil) }, "p", "q")
	delivered := 0
	r.n.hooks.rule = func(nr nodeRule) {
		if nr == nrDelivered {
			delivered++
		}
	}
	r.n.Known(r.now, g)
	c := rigChunk(g, 0)
	id := r.ChunkID(c)
	adm, a := r.n.Admit(r.now, r.n.ends["p"], c, id)
	if adm != AdmitContinue {
		t.Fatalf("admission %v", adm)
	}
	r.n.Expire(r.now, g)
	r.n.Known(r.now, g) // the same id, while it is known as expired
	r.n.Delivered(r.now, a, c)
	if delivered != 0 {
		t.Errorf("the late attempt's delivery counted %d times, want none", delivered)
	}
	_, marked := r.n.ids[id]
	if marked || r.n.mine.Held(g, 0) || r.queued("p") != "" || r.queued("q") != "" {
		t.Fatalf("a late delivery: id marked %v, held %v, queued to p %q, to q %q", marked, r.n.mine.Held(g, 0),
			r.queued("p"), r.queued("q"))
	}
}

// TestNodeSourceDuplicateNoEmptyHolding: a paced source gets a copy of its own chunk back before
// any chunk of the group is acknowledged. The copy is acknowledged with the source's holding, which
// names nothing yet, so nothing is written to the sender. Once B's holding acknowledges the chunk,
// the next copy is acknowledged with the holding {0}.
func TestNodeSourceDuplicateNoEmptyHolding(t *testing.T) {
	g := rigGroup(1)
	r := newNodeRig(t, Config{Paced: true}, func() Queue { return NewQueue(8, nil) }, "B")
	c := rigChunk(g, 0)
	names := map[GroupID]string{g: "g"}
	r.n.Publish(r.now, PublishInput{Shards: []Chunk{c}})
	r.drain("B", names)
	dup := func() []string {
		_, a := r.n.Admit(r.now, r.n.ends["B"], c, r.ChunkID(c))
		r.n.Duplicate(r.now, a, c)
		return r.drain("B", names)
	}
	if w := dup(); len(w) != 0 {
		t.Fatalf("written to B for a copy before any acknowledgement: %q, want nothing", w)
	}
	r.frame("B", Have{Group: g, Bits: bitsOf(0)})
	r.drain("B", names)
	if w, want := dup(), "have:g[0]"; !slices.Equal(w, []string{want}) {
		t.Fatalf("written to B for a copy after the acknowledgement: %q, want %q", w, want)
	}
}

// TestNodeSourceAckedAtTimeoutOrClose: a paced source pushes its chunk 0 to B, and no holding comes
// back. At the room's timeout the chunk counts as acknowledged, and the source's holding names it.
// When B's link closes first, the flight counts the same at the close: the close counts as its
// timeout.
func TestNodeSourceAckedAtTimeoutOrClose(t *testing.T) {
	for _, closed := range []bool{false, true} {
		g := rigGroup(1)
		sized := func() Queue { return NewQueue(8, func(End, Entry) int { return 100 }) } // a chunk takes room
		r := newNodeRig(t, Config{Paced: true, SourceR: 1}, sized, "B")
		r.n.Publish(r.now, PublishInput{Shards: []Chunk{rigChunk(g, 0)}})
		if w := r.drain("B", map[GroupID]string{g: "g"}); !slices.Contains(w, "g/0") {
			t.Fatalf("written to B: %q, want the push of chunk 0", w)
		}
		if closed {
			r.n.LinkDown(r.now, Link{end: r.n.ends["B"]})
		} else {
			r.now = r.now.Add(2 * time.Second)
			r.n.w.room.(TimedRoom).Tick(r.now)
		}
		r.written()
		if !r.n.origin[g].Acked().Has(0) {
			t.Errorf("closed %v: the source's chunk 0 is not acknowledged", closed)
		}
	}
}

// ftTimedHose is the recorded binding's hose of one frame and its window timeout, as the core's
// byte room of one chunk's bytes, counted as the hose counts: chunks in flight against a limit of
// one, and slots taken. Each timeout the room posts is recorded, and the report it makes waits for
// the rig's written, as the recorded binding's post waited for its router.
type ftTimedHose struct {
	TimedRoom
	rec    *ftRec
	out    map[chunkKey]bool
	taken  int
	posted int
	push   time.Time
}

func newFTTimedHose(rec *ftRec, chunk Chunk, timeout time.Duration, now func() time.Time) *ftTimedHose {
	return &ftTimedHose{TimedRoom: NewByteRoom(ftSize([]EntryItem{{Msg: chunk}}), timeout, now, nil), rec: rec,
		out: map[chunkKey]bool{}}
}

func (h *ftTimedHose) note() string {
	return fmt.Sprintf("hose %d of 1 in flight, 0 waiting, %d slots taken", len(h.out), h.taken)
}

func (h *ftTimedHose) Open(q QueueRef, ev RoomEvents) {
	timedOut := ev.TimedOut
	ev.TimedOut = func(f Flight, at time.Time) {
		delete(h.out, chunkKey{f.Group, f.Index})
		h.posted++
		h.rec.line("the window's timeout posts for chunk %d", f.Index)
		h.rec.line("the post taken %v after the push", at.Sub(h.push))
		timedOut(f, at)
	}
	h.TimedRoom.Open(q, ev)
}

func (h *ftTimedHose) Take(q QueueRef, held Grant, need int) (Grant, bool) {
	g, ok := h.TimedRoom.Take(q, held, need)
	if ok && need > 0 {
		h.taken++
	}
	return g, ok
}

func (h *ftTimedHose) Settle(q QueueRef, g Grant, sent []Flight, at time.Time) {
	for _, f := range sent {
		if f.Bytes > 0 {
			h.out[chunkKey{f.Group, f.Index}] = true
		}
	}
	h.TimedRoom.Settle(q, g, sent, at)
}

func (h *ftTimedHose) Release(q QueueRef, g GroupID, indices []uint32, at time.Time) {
	for _, i := range indices {
		delete(h.out, chunkKey{g, i})
	}
	h.TimedRoom.Release(q, g, indices, at)
}

// TestForkTraceOriginTimeout: S publishes chunk 0 as its source, with a hose of one frame and a
// 500 ms window timeout, and pushes it to B, whose validation holds it: no holding comes back. In
// one scene the timeout posts, B disconnects, and then the post reaches S: the chunk counts as
// acknowledged. In the other B disconnects first, and the close ends the flight. The recorded
// binding freed the slot at the close and posted nothing, so the chunk was never acknowledged; here
// the close posts the flight's timeout at once, and the chunk counts as acknowledged.
func TestForkTraceOriginTimeout(t *testing.T) {
	for _, c := range []struct {
		name       string
		closeFirst bool
		diffs      []ftDiff
	}{
		{"origin-close-before-timeout", true, []ftDiff{
			{At: 8, With: []string{"the window's timeout posts for chunk 0", "the post taken 0s after the push"},
				Insert: true, Why: closeTimesOut},
			{At: 11, With: []string{"at the end: origin-acked 1"}, Why: closeTimesOut}}},
		{"origin-timeout-post-then-close", false, nil},
	} {
		name, closeFirst := c.name, c.closeFirst
		t.Run(name, func(t *testing.T) {
			g := rigGroup(1)
			rec := newFTRec()
			var h *ftTimedHose
			var r *ftRig
			clock := func() time.Time { return r.now }
			h = newFTTimedHose(rec, rigChunk(g, 0), 500*time.Millisecond, clock)
			r = newFTRigRoom(t, Config{Paced: true, SourceR: 1}, h, "B", 8)
			h.rec = r.rec
			r.rec.detail = true
			r.rec.wire4 = true
			acked := func() int { return r.n.origin[g].Acked().Count() }
			r.rec.line("before: %s", h.note())
			r.n.Publish(r.now, PublishInput{Shards: []Chunk{rigChunk(g, 0)}})
			h.push = r.now
			r.run()
			r.rec.line("validation of msg:a held")
			r.rec.line("chunk 0 pushed to B: %s", h.note())
			r.rec.line("after the push: origin-acked %d", acked())
			close := func() {
				r.n.LinkDown(r.now, Link{end: r.n.ends["B"]})
				r.rec.line("B disconnected: S has no queue to B")
				r.rec.line("after the close: %s", h.note())
			}
			if closeFirst {
				close()
				posted := h.posted
				r.now = h.push.Add(630 * time.Millisecond)
				h.Tick(r.now)
				if h.posted == posted {
					r.rec.line("no window timeout posted by 630ms after the push")
				}
				r.written()
			} else {
				r.now = h.push.Add(500 * time.Millisecond)
				h.Tick(r.now)
				r.rec.line("after the timeout: %s", h.note())
				close()
				r.written()
				r.rec.line("the post delivered to S's router")
			}
			r.rec.line("at the end: origin-acked %d", acked())
			ftCheck(t, name, r.rec, c.diffs...)
		})
	}
}

// closeTimesOut is why a flight closed before its timeout counts as acknowledged: the room's Close
// posts the timeout of each flight still out: the close counts as the flight's timeout. The
// recorded binding freed the slot at the close and posted nothing, so a chunk whose only copy went
// to a peer that left was never acknowledged at the source, nor offered to the pool's other peers.
const closeTimesOut = "a close times its flights out at once"

// TestForkTraceLocalBatchAbort: S builds a local batch of chunks 0 and 1 of its group on seg/col/1,
// and its validator rejects chunk 1, so the batch is never published. The local validation of
// chunk 0 marked its id seen, and the recorded binding kept it: B's copy of chunk 0 was dropped as a
// duplicate, and S never held the chunk. The host forgets an aborted batch's ids here, as it forgets
// a throttled id, so B's copy is validated and fills chunk 0. S knows its own group. The group's
// placement and registration at its first sight, and the recorded binding's count of its own
// publications, are the host's records and are left out of the comparison.
func TestForkTraceLocalBatchAbort(t *testing.T) {
	r := newFTRig(t, Config{}, "B", 8)
	r.rec.detail = true
	p := newFTPipe(r, 0)
	p.topic = "seg/col/1"
	g := rigGroup(1)
	r.n.Known(r.now, g)
	c0 := rigChunk(g, 0)
	state := func(when string) {
		id := r.ChunkID(c0)
		r.rec.line("%s: chunk 0 held %v, seen %v, delivered %v", when, r.n.mine.Held(g, 0), p.seen[id], p.delivered[id])
	}
	r.rec.mark("the case: a local batch of chunks 0 and 1 on seg/col/1, chunk 1 rejected by S's validator")
	state("before")
	var marked []string
	for _, c := range []Chunk{c0, rigChunk(g, 1)} {
		id := r.ChunkID(c)
		p.seen[id] = true // the local validation marks the id
		marked = append(marked, id)
		r.rec.line("chunk %d added to the batch: error %v", c.Index, c.Index == 1)
	}
	for _, id := range marked {
		delete(p.seen, id)
	}
	r.rec.line("the batch aborted: the host forgets the ids its validation marked")
	state("after the abort")
	r.rec.mark("B's copy of chunk 0 on seg/col/1")
	p.recv("B", c0)
	if len(p.held) > 0 {
		p.give(ObservedAccept)
	}
	state("after B's copy")
	p.note("after B's copy", "accepted", "dup-unacked", "dup-acked")
	firstSight := regexp.MustCompile(`placed on "[^"]*", registered at slot \d+ \((?:true|false)\), known_at [^;]*; own root (?:true|false), own \d+; `)
	ftCheckProjected(t, "local-batch-abort", r.rec, func(l string) string { return firstSight.ReplaceAllString(l, "") },
		ftDiff{At: 3, With: []string{"the batch aborted: the host forgets the ids its validation marked"}, Insert: true,
			Why: abortForgotten},
		ftDiff{At: 3, With: []string{"after the abort: chunk 0 held false, seen false, delivered false"}, Why: abortForgotten},
		ftDiff{At: 5, With: []string{"validate msg:a on seg/col/1", "validation of msg:a held", "verdict given: accept",
			"deliver msg:a on seg/col/1", "admit idontwant:[have4:G1{0}]", "written idontwant:[have4:G1{0}]"},
			Why: abortForgotten},
		ftDiff{At: 6, With: []string{"after B's copy: chunk 0 held true, seen true, delivered true"}, Why: abortForgotten},
		ftDiff{At: 7, With: []string{"after B's copy: accepted 1, dup-unacked 0, dup-acked 0"}, Why: abortForgotten})
}

// abortForgotten is why B's copy of a chunk from an aborted local batch is validated: the host
// forgets the ids the batch's local validation marked, as it forgets a throttled id. The recorded
// binding kept them in its seen cache, and dropped the network's copies as duplicates for as long as
// it kept them, without asking for the chunks.
const abortForgotten = "the host forgets an aborted batch's ids"
