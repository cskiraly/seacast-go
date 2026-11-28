package seacast

import (
	"fmt"
	"strings"
	"testing"
)

// The host's chunk path, replayed from the recorded binding's traces: a host that runs its own seen
// cache, validation and delivery, as gossipsub's router does, and gives the node its word at each
// step (Admit, Duplicate, Validated, PreDeliver, Delivered).

// ftPipe is the recorded binding's pipeline for one topic. Its seen cache marks an id before
// validation, as stock gossipsub does. Its validator holds each message until the scene gives a
// verdict, and holds at most limit at a time (0: no limit); a message beyond it is throttled.
type ftPipe struct {
	r     *ftRig
	topic Topic
	limit int
	seen  map[string]bool
	held  []ftHeld
	// counts are the node's rules applied, by the recorded binding's counter names.
	counts map[string]int
}

type ftHeld struct {
	a Attempt[string]
	c Chunk
}

func newFTPipe(r *ftRig, limit int) *ftPipe {
	p := &ftPipe{r: r, topic: "seg/col/0", limit: limit, seen: map[string]bool{}, counts: map[string]int{}}
	names := map[nodeRule]string{nrDelivered: "accepted", nrRejected: "rejected", nrIgnored: "ignored",
		nrExpiredDropped: "expired-dropped", nrDupUnacked: "dup-unacked", nrDupAcked: "dup-acked"}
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
			r.n.Validated(r.now, a, ObservedThrottled)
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
	r.n.Validated(r.now, h.a, v)
	switch v {
	case ObservedAccept:
		if !r.n.PreDeliver(r.now, h.a, h.c) {
			r.rec.line("reject (validation ignored) %s", p.msg(h.c))
			break
		}
		r.rec.line("deliver %s", p.msg(h.c))
		r.n.Delivered(r.now, h.a, h.c)
	case ObservedReject:
		r.rec.line("reject (validation failed) %s", p.msg(h.c))
	}
	p.flush()
}

// rejected says whether the node marked id rejected: seen, and no chunk stored under it.
func (r *ftRig) rejected(id string) bool {
	stored, ok := r.n.ids[id]
	return ok && !stored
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
// and chunk 1 comes meanwhile: it is throttled, and its id stays in the host's seen cache. After
// chunk 0's accept, chunk 1 comes again: a duplicate, not acknowledged, and S never holds it.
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
	r.rec.line("S holds chunk 0 %v, chunk 1 %v", r.n.mine.Held(g, 0), r.n.mine.Held(g, 1))
	p.note("after", "accepted", "ignored", "dup-unacked", "dup-acked")
	ftCheck(t, "validate-throttled", r.rec)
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
