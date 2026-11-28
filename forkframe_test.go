package seacast

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// The frame's stages against the recorded binding: its IHAVE handling over the stages (one count
// of the frame, each protocol offer recorded, its stock offers its own, one draw, one selection),
// its IWANT handling through the host's message cache, wire topics and peer filter, and a reply of
// the host's alone.

// ftAuth is the recorded binding's authorities over the rig's host: its message cache (cached),
// a chunk's wire topic (the topic it was stored under, its Ref, else its group's placement) and
// its peer filter (filter; every answer allowed when unset).
type ftAuth struct {
	*nodeRig
	cached    map[string]Chunk
	placement map[GroupID]Topic
	filter    func(end End, t Topic) bool
}

func (a *ftAuth) GetForPeer(_ End, id string) (Chunk, int, bool) {
	c, ok := a.cached[id]
	return c, 1, ok
}

func (a *ftAuth) WireTopic(c Chunk) Topic {
	if t, ok := c.Ref.(Topic); ok {
		return t
	}
	return a.placement[c.Group]
}

func (a *ftAuth) AllowServe(end End, t Topic) bool { return a.filter == nil || a.filter(end, t) }

// newFTRigAuth is newFTRig whose host has the binding's authorities, and S's IHAVE limits at
// MaxIHaveLength asks.
func newFTRigAuth(t *testing.T, maxIHaveLength int) (*ftRig, *ftAuth) {
	rec := newFTRec()
	rec.detail = true
	q := newFTQueue(rec, 64)
	var auth *ftAuth
	cfg := Config{AskOnOffer: true, IHaveLimits: true, MaxIHaveMessages: 10, MaxIHaveLength: maxIHaveLength, Heartbeat: time.Second,
		Window: 200 * time.Millisecond}
	host := func(r *nodeRig) Host {
		auth = &ftAuth{nodeRig: r, cached: map[string]Chunk{}, placement: map[GroupID]Topic{}}
		return auth
	}
	r := &ftRig{nodeRig: newNodeRigWith(t, cfg, host, func() Queue { return q }, "B"), t: t, rec: rec, q: q,
		peer: "B", got: map[chunkKey]bool{}}
	r.n.w.hooks.discarded = func(_ End, e Entry) { rec.line("drop %s", rec.entry(e)) }
	return r, auth
}

// counts notes the IHAVE limits' counts for the peer: offer-bearing frames and asks this heartbeat.
func (r *ftRig) counts(when string) {
	frames, asked := r.n.ihave.Counts(r.peer)
	r.rec.line("%s: frames %d, asks %d", when, frames, asked)
}

type intnFunc func(k int) int

func (f intnFunc) Intn(k int) int { return f(k) }

// ihaveRPC is the recorded binding's IHAVE handling of one RPC from the peer, over the frame's
// stages: the frame counted once, each protocol offer recorded and each stock offer kept in the
// RPC's order, one draw over all of them, then the stock within the allowance asked where stockOK
// lets it and the rest held back, then the node's selection of its chunks. It returns the stock
// ids held back.
func (r *ftRig) ihaveRPC(offers []Offer, stockOK func(id string) bool) (stockHeld []string) {
	fr := r.n.Begin(r.now, r.n.ends[r.peer])
	b := fr.OfferLimits(true)
	var all []OfferCandidate
	for _, o := range offers {
		if o.Bitmap == nil {
			all = append(all, OfferCandidate{WireID: o.WireID, Topic: o.Topic, Stock: true})
			continue
		}
		all = append(all, fr.RecordOffer(o)...)
	}
	drawOrder(all, intnFunc(r.n.draws.OfferDraw))
	var stock, chunks, selected []OfferCandidate
	for _, c := range all {
		if c.Stock {
			stock = append(stock, c)
		} else {
			chunks = append(chunks, c)
		}
	}
	for k, s := range stock {
		switch {
		case b.Over || k >= b.Remaining:
			stockHeld = append(stockHeld, s.WireID)
		case stockOK(s.WireID):
			selected = append(selected, s)
		}
	}
	fr.SelectOffers(selected, chunks)
	fr.End(HostParts{})
	return stockHeld
}

// TestForkTraceFrameTwoHaves: one frame offers chunks 0 and 1 of a group with one ask left: one is
// asked, the other held back. Roles name them in the order the draw put them.
func TestForkTraceFrameTwoHaves(t *testing.T) {
	r, _ := newFTRigAuth(t, 1)
	r.rec.askRoles = true
	g := rigGroup(1)
	r.ihaveRPC([]Offer{{Topic: "seg/col/0", Bitmap: &Have{Group: g, Bits: bitsOf(0, 1), Offer: true}}}, nil)
	r.counts("after")
	var held []string
	for i := uint32(0); i < 2; i++ {
		if r.n.heldBack.Holds(g, i) {
			held = append(held, r.rec.roleOf(chunkKey{g, i}))
		}
	}
	r.rec.line("held back [%s]", strings.Join(held, " "))
	r.run()
	ftCheck(t, "frame-two-haves", r.rec)
}

// TestForkTraceFrameMixedOffers: one frame offers a stock message and chunk 0 of a group, with one
// ask left. The stock message is charged first: allowed, it takes the ask and the chunk is held
// back; refused by the host's own rule, the chunk takes the ask.
func TestForkTraceFrameMixedOffers(t *testing.T) {
	for _, refused := range []bool{false, true} {
		name := "frame-mixed-stock-allowed"
		if refused {
			name = "frame-mixed-stock-refused"
		}
		t.Run(name, func(t *testing.T) {
			r, _ := newFTRigAuth(t, 1)
			g := rigGroup(1)
			const stockID = "stock-message"
			r.counts("before")
			if refused {
				r.rec.line("the stock message asked of another peer just now")
			}
			stockHeld := r.ihaveRPC([]Offer{
				{Topic: "stock", WireID: stockID},
				{Topic: "seg/col/0", Bitmap: &Have{Group: g, Bits: bitsOf(0), Offer: true}},
			}, func(string) bool { return !refused })
			r.rec.line("held back: chunk 0 %v, the stock message %v", r.n.heldBack.Holds(g, 0),
				strings.Contains(strings.Join(stockHeld, " "), stockID))
			r.counts("after")
			r.run()
			ftCheck(t, name, r.rec)
		})
	}
}

// TestForkTraceFrameNoEligible: a frame whose only offer S holds has no candidate, and still counts
// against the offer-bearing frames.
func TestForkTraceFrameNoEligible(t *testing.T) {
	r, _ := newFTRigAuth(t, 1)
	g := rigGroup(1)
	r.n.hold(rigChunk(g, 0))
	r.counts("before")
	r.ihaveRPC([]Offer{{Topic: "seg/col/0", Bitmap: &Have{Group: g, Bits: bitsOf(0), Offer: true}}}, nil)
	r.counts("after")
	r.run()
	ftCheck(t, "frame-no-eligible", r.rec)
}

// TestForkTraceFrameStoreWireTopic: an ask by id that the message cache misses is answered from the
// store, and the peer filter sees the topic the chunk was stored under, not its group's placement.
// The scene's own lookup records the miss, as the recorded binding's scene does; the node's lookup,
// by the ask's id, is checked beside the trace.
func TestForkTraceFrameStoreWireTopic(t *testing.T) {
	r, auth := newFTRigAuth(t, 1)
	r.rec.topic = auth.WireTopic
	g := rigGroup(1)
	auth.placement[g] = "seg/col/0"
	c := rigChunk(g, 0)
	c.Ref = Topic("seg/col/1")
	r.n.keep(c)
	id := r.ChunkID(c)
	_, _, inCache := auth.GetForPeer(r.n.ends["B"], id)
	r.rec.line("in S's message cache %v; the group's placement %s", inCache, auth.placement[g])
	var looked []string // the node's own lookups
	r.n.cache = cacheFunc(func(end End, id string) (Chunk, int, bool) {
		looked = append(looked, id)
		return auth.GetForPeer(end, id)
	})
	fromStore := 0
	r.n.hooks.rule = func(nr nodeRule) {
		if nr == nrServeStore {
			fromStore++
		}
	}
	auth.filter = func(end End, t Topic) bool {
		if p, _ := r.n.Peer(end); p == "B" {
			r.rec.line("peer filter asked about %s", t)
		}
		return true
	}
	r.rec.line("recv iwant:[%s/0]", r.rec.gname(g))
	fr := r.n.Begin(r.now, r.n.ends["B"])
	fr.Asks([]WireAsk{{WireID: id, Cell: Projection{Group: g, Index: 0}}})
	fr.End(HostParts{})
	auth.filter = nil
	r.rec.line("served from the store (counter) %d", fromStore)
	if len(looked) != 1 || looked[0] != id {
		t.Fatalf("the node's cache lookups %q, want one, by the ask's id", looked)
	}
	r.run()
	ftCheck(t, "frame-store-wire-topic", r.rec)
}

// TestForkTraceFrameGraftRefused: the host refuses a GRAFT on its mesh with a PRUNE, which goes in
// the frame's reply alone: nothing of the node's goes with it.
func TestForkTraceFrameGraftRefused(t *testing.T) {
	r, _ := newFTRigAuth(t, 1)
	mesh := map[string]bool{}
	backoff := true // the host's backoff for B on the topic
	fr := r.n.Begin(r.now, r.n.ends["B"])
	var extra HostParts
	if backoff {
		extra.Controls = append(extra.Controls, ftCtl("prune:1"))
	} else {
		mesh["B"] = true
	}
	fr.End(extra)
	r.rec.line("after: B in S's mesh %v", mesh["B"])
	r.run()
	ftCheck(t, "frame-graft-refused", r.rec)
}

// TestFrameStages: the stages' own rules, beside the traces. A frame from an end with no peer does
// nothing; a stage after End panics; the host's request policy refuses an ask before MayAsk records
// it; an answer from the message cache past its retransmission limit is not given; a chunk asked
// twice in one frame is answered once and counted twice.
func TestFrameStages(t *testing.T) {
	t.Run("no-peer", func(t *testing.T) {
		r, _ := newFTRigAuth(t, 4)
		fr := r.n.Begin(r.now, End{kind: ExchangeLink, number: 99, generation: 1})
		if b := fr.OfferLimits(true); !b.Over {
			t.Fatalf("budget %+v for no peer", b)
		}
		if c := fr.RecordOffer(Offer{Bitmap: &Have{Group: rigGroup(1), Bits: bitsOf(0), Offer: true}}); c != nil {
			t.Fatalf("candidates %v for no peer", c)
		}
		fr.End(HostParts{Controls: []any{ftCtl("prune:1")}})
		if len(r.rec.lines) != 0 {
			t.Fatalf("lines %q for no peer", r.rec.lines)
		}
	})
	t.Run("after-end", func(t *testing.T) {
		r, _ := newFTRigAuth(t, 4)
		fr := r.n.Begin(r.now, r.n.ends["B"])
		fr.End(HostParts{})
		defer func() {
			if recover() == nil {
				t.Fatal("a stage after End did not panic")
			}
		}()
		fr.OfferLimits(true)
	})
	t.Run("pull-policy", func(t *testing.T) {
		r, _ := newFTRigAuth(t, 4)
		var refused []OfferCandidate
		r.n.pullPolicy = pullFunc(func(_ End, c OfferCandidate) bool {
			if c.Cell.Index == 1 {
				refused = append(refused, c)
				return false
			}
			return true
		})
		g := rigGroup(1)
		fr := r.n.Begin(r.now, r.n.ends["B"])
		fr.OfferLimits(true)
		cands := fr.RecordOffer(Offer{Topic: "seg/col/0", Bitmap: &Have{Group: g, Bits: bitsOf(0, 1), Offer: true}})
		asks := fr.SelectOffers(nil, cands)
		fr.End(HostParts{})
		if len(asks) != 1 || asks[0].Ask.Cell.Index != 0 || len(refused) != 1 || refused[0].Topic != "seg/col/0" {
			t.Fatalf("asks %+v, refused %+v", asks, refused)
		}
		if _, ok := r.n.asks.Tried(g, 1, "B"); ok {
			t.Fatal("the refused candidate was recorded as asked")
		}
		if _, asked := r.n.ihave.Counts("B"); asked != 1 {
			t.Fatalf("asks counted %d, want 1", asked)
		}
	})
	t.Run("retransmissions", func(t *testing.T) {
		r, auth := newFTRigAuth(t, 4)
		r.n.cfg.Retransmissions = 1
		g := rigGroup(1)
		c := rigChunk(g, 0)
		r.n.keep(c)
		id := r.ChunkID(c)
		auth.cached[id] = c
		count := 0
		r.n.cache = cacheFunc(func(_ End, id string) (Chunk, int, bool) {
			count++
			c, ok := auth.cached[id]
			return c, count, ok
		})
		for k := 0; k < 2; k++ {
			fr := r.n.Begin(r.now, r.n.ends["B"])
			fr.Asks([]WireAsk{{WireID: id, Cell: Projection{Group: g, Index: 0}}})
			fr.End(HostParts{})
		}
		if got := fmt.Sprint(r.rec.lines); got != "[admit msg:a]" {
			t.Fatalf("lines %s, want one answer", got)
		}
	})
	t.Run("asked-twice", func(t *testing.T) {
		r, _ := newFTRigAuth(t, 4)
		g := rigGroup(1)
		c := rigChunk(g, 0)
		r.n.keep(c)
		ask := WireAsk{WireID: r.ChunkID(c), Cell: Projection{Group: g, Index: 0}}
		fr := r.n.Begin(r.now, r.n.ends["B"])
		fr.Asks([]WireAsk{ask, ask})
		fr.End(HostParts{})
		if got := fmt.Sprint(r.rec.lines); got != "[admit msg:a]" {
			t.Fatalf("lines %s, want one answer", got)
		}
		if n := r.n.served.Of(g, "B"); n != 2 {
			t.Fatalf("served %d, want 2", n)
		}
	})
	t.Run("cache-only", func(t *testing.T) {
		r, auth := newFTRigAuth(t, 4)
		g := rigGroup(1)
		c := rigChunk(g, 0)
		id := r.ChunkID(c)
		auth.cached[id] = c // the host's cache has the copy, the store has not
		fr := r.n.Begin(r.now, r.n.ends["B"])
		fr.Asks([]WireAsk{{WireID: id, Cell: Projection{Group: g, Index: 0}}})
		fr.End(HostParts{})
		if got := fmt.Sprint(r.rec.lines); got != "[admit msg:a]" {
			t.Fatalf("lines %s, want the cache's answer", got)
		}
	})
	t.Run("two-ids-one-cell", func(t *testing.T) {
		for _, held := range []bool{true, false} {
			r, auth := newFTRigAuth(t, 4)
			g := rigGroup(1)
			c := rigChunk(g, 0)
			if held {
				r.n.keep(c)
			}
			other := c
			other.Ref = Topic("seg/col/1") // the cell's copy on another topic, under an id of its own
			auth.cached["id-a"], auth.cached["id-b"] = c, other
			fr := r.n.Begin(r.now, r.n.ends["B"])
			fr.Asks([]WireAsk{{WireID: "id-a", Cell: Projection{Group: g, Index: 0}},
				{WireID: "id-b", Cell: Projection{Group: g, Index: 0}}})
			fr.End(HostParts{})
			want := "[admit msg:a admit msg:a]" // not held: each id's copy from the cache, one chunk an entry
			if held {
				want = "[admit msg:a]" // held: both resolve to the held chunk's id (seacast-lite.md §4.5)
			}
			if got := fmt.Sprint(r.rec.lines); got != want {
				t.Fatalf("held %v: lines %s, want %s", held, got, want)
			}
		}
	})
	t.Run("index-and-other-id", func(t *testing.T) {
		r, auth := newFTRigAuth(t, 4)
		g := rigGroup(1)
		c := rigChunk(g, 0)
		r.n.keep(c)
		auth.cached[r.ChunkID(c)] = c
		fr := r.n.Begin(r.now, r.n.ends["B"])
		fr.Asks([]WireAsk{{ByIndex: true, Cell: Projection{Group: g, Index: 0}},
			{WireID: "uncached", Cell: Projection{Group: g, Index: 0}}}) // another id of the index, as a forged offer taught
		fr.End(HostParts{})
		if got := fmt.Sprint(r.rec.lines); got != "[admit msg:a]" {
			t.Fatalf("lines %s, want one answer for the index asked by itself and by another id", got)
		}
	})
	t.Run("index-and-id-one-message", func(t *testing.T) {
		r, auth := newFTRigAuth(t, 4)
		g := rigGroup(1)
		c := rigChunk(g, 0)
		r.n.keep(c)
		id := r.ChunkID(c)
		auth.cached[id] = c
		fr := r.n.Begin(r.now, r.n.ends["B"])
		fr.Asks([]WireAsk{{ByIndex: true, Cell: Projection{Group: g, Index: 0}},
			{WireID: id, Cell: Projection{Group: g, Index: 0}}})
		fr.End(HostParts{})
		if got := fmt.Sprint(r.rec.lines); got != "[admit msg:a]" { // the fork's answers keyed by the id resolved
			t.Fatalf("lines %s, want one answer for the message asked by its index and by its id", got)
		}
	})
}

type pullFunc func(End, OfferCandidate) bool

func (f pullFunc) AllowPull(end End, c OfferCandidate) bool { return f(end, c) }

type cacheFunc func(End, string) (Chunk, int, bool)

func (f cacheFunc) GetForPeer(end End, id string) (Chunk, int, bool) { return f(end, id) }
